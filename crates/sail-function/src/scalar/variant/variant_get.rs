// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/datafusion-contrib/datafusion-variant/blob/51e0d4be62d7675e9b7b56ed1c0b0a10ae4a28d7/src/variant_get.rs

use std::io::Write;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, ArrayRef, Date32Builder, StringBuilder, Time32MillisecondBuilder, Time32SecondBuilder,
    Time64MicrosecondBuilder, Time64NanosecondBuilder, TimestampMicrosecondBuilder,
    TimestampMillisecondBuilder, TimestampNanosecondBuilder, TimestampSecondBuilder,
    new_empty_array, new_null_array,
};
use arrow_schema::{ArrowError, DataType, Field, FieldRef};
use chrono::{Datelike, Timelike};
use chumsky::prelude::*;
use datafusion::arrow::datatypes::TimeUnit;
use datafusion_common::{Result, ScalarValue, arrow_datafusion_err, exec_datafusion_err, exec_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use parquet_variant::{Variant, VariantPath, VariantPathElement};
use parquet_variant_compute::{GetOptions, VariantArray, VariantType, variant_get};
use parquet_variant_json::VariantToJson;
use sail_common::datetime::format_iso::{
    format_iso_date32, format_iso_time64_nanos, format_iso_timestamp, write_iso_civil_datetime,
};
use sail_common::datetime::parse::{parse_date_string, parse_time_nanoseconds};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::display::{spark_f32_to_string, spark_f64_to_string};
use sail_common_datafusion::variant::{VARIANT_VALUE_FIELD_NAME, variant_metadata_field};

use crate::error::{generic_exec_err, invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::time::{time_data_type_for_precision, time_precision_for_data_type};
use crate::scalar::datetime::timestamp::parse_unformatted_string_to_unit;
use crate::scalar::datetime::utils::exec::{
    evaluate_special_date, local_date_for_utc_micros, scalar_string_value,
};
use crate::scalar::variant::utils::helper::try_field_as_variant_array;

const CE_1970_DAYS: i32 = 719_163;
const UPPER_EXCLUSIVE_F64: f64 = 9_223_372_036_854_775_808.0_f64;

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}

fn type_hint_from_scalar(
    field_name: &str,
    scalar: &ScalarValue,
    timestamp_ntz: bool,
) -> Result<FieldRef> {
    let Some(type_name) = scalar_string_value(scalar)? else {
        return Err(generic_exec_err(
            field_name,
            &format!(
                "type must be a non-null string literal, got {}",
                scalar.data_type()
            ),
        ));
    };
    let dt = spark_type_to_arrow(type_name, timestamp_ntz)?;
    Ok(Arc::new(Field::new(field_name, dt, true)))
}

fn build_get_options<'a>(path: VariantPath<'a>, as_type: &Option<FieldRef>) -> GetOptions<'a> {
    match as_type {
        Some(field) => GetOptions::new_with_path(path).with_as_type(Some(field.clone())),
        None => GetOptions::new_with_path(path),
    }
}

fn variant_output_field(name: &str) -> FieldRef {
    let variant_struct = DataType::Struct(
        vec![
            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, true),
            variant_metadata_field(DataType::Binary, false),
        ]
        .into(),
    );
    Arc::new(Field::new(name, variant_struct, true).with_extension_type(VariantType))
}

fn return_field_for_variant_get(
    name: &str,
    args: &ReturnFieldArgs,
    timestamp_ntz: bool,
) -> Result<FieldRef> {
    if let Some(path_opt) = args.scalar_arguments.get(1)
        && let Some(sv) = path_opt.as_ref()
        && scalar_string_value(sv)?.is_none()
    {
        return Err(generic_exec_err(name, "path must be a non-null string"));
    }

    if args.scalar_arguments.len() >= 3 {
        if let Some(type_sv) = args.scalar_arguments.get(2).and_then(|opt| opt.as_ref()) {
            return type_hint_from_scalar(name, type_sv, timestamp_ntz);
        }
        return Err(generic_exec_err(
            name,
            "type must be a non-null constant string",
        ));
    }

    Ok(variant_output_field(name))
}

fn format_variant_offset(offset_secs: i32) -> String {
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let mag = offset_secs.unsigned_abs();
    let hh = mag / 3_600;
    let mm = (mag % 3_600) / 60;
    let ss = mag % 60;
    if ss == 0 {
        format!("{sign}{hh:02}:{mm:02}")
    } else {
        format!("{sign}{hh:02}:{mm:02}:{ss:02}")
    }
}

fn write_variant_timestamp_json(
    ticks: i64,
    unit: TimeUnit,
    timezone: &SparkTimeZone,
    out: &mut Vec<u8>,
) -> Result<()> {
    let (civil, offset_secs) = timezone
        .utc_to_local_civil_and_offset(ticks, unit)
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    let mut formatted = String::with_capacity(35);
    write_iso_civil_datetime(&mut formatted, &civil, ' ')
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    formatted.push_str(&format_variant_offset(offset_secs));
    write!(out, r#""{formatted}""#).map_err(|e| exec_datafusion_err!("{e}"))
}

// [CREDIT]: https://github.com/apache/spark/blob/32f7299601108917fb01920a54e084595b7b3bf8/common/variant/src/main/java/org/apache/spark/types/variant/Variant.java#L266-L346
pub(super) fn write_variant_json(
    value: Variant,
    timezone: &SparkTimeZone,
    out: &mut Vec<u8>,
) -> Result<()> {
    match value {
        Variant::Object(object) => {
            out.push(b'{');
            for (i, field) in object.iter_try().enumerate() {
                let (key, child) = field?;
                if i > 0 {
                    out.push(b',');
                }
                Variant::String(key).to_json(out)?;
                out.push(b':');
                write_variant_json(child, timezone, out)?;
            }
            out.push(b'}');
        }
        Variant::List(list) => {
            out.push(b'[');
            for (i, child) in list.iter_try().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_variant_json(child?, timezone, out)?;
            }
            out.push(b']');
        }
        Variant::Date(d) => {
            let days = d.num_days_from_ce() - CE_1970_DAYS;
            let s = format_iso_date32(days).map_err(|e| exec_datafusion_err!("{e}"))?;
            write!(out, r#""{s}""#)?;
        }
        Variant::TimestampMicros(ts) => {
            write_variant_timestamp_json(
                ts.timestamp_micros(),
                TimeUnit::Microsecond,
                timezone,
                out,
            )?;
        }
        Variant::TimestampNanos(ts) => {
            if let Some(ns) = ts.timestamp_nanos_opt() {
                write_variant_timestamp_json(ns, TimeUnit::Nanosecond, timezone, out)?;
            } else {
                write_variant_timestamp_json(
                    ts.timestamp_micros(),
                    TimeUnit::Microsecond,
                    timezone,
                    out,
                )?;
            }
        }
        Variant::TimestampNtzMicros(ts) => {
            let s =
                format_iso_timestamp(ts.and_utc().timestamp_micros(), TimeUnit::Microsecond, None)
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
            write!(out, r#""{s}""#)?;
        }
        Variant::TimestampNtzNanos(ts) => {
            let s = if let Some(ns) = ts.and_utc().timestamp_nanos_opt() {
                format_iso_timestamp(ns, TimeUnit::Nanosecond, None)
            } else {
                format_iso_timestamp(ts.and_utc().timestamp_micros(), TimeUnit::Microsecond, None)
            }
            .map_err(|e| exec_datafusion_err!("{e}"))?;
            write!(out, r#""{s}""#)?;
        }
        Variant::Double(v) => write_json_float(out, spark_f64_to_string(v), v.is_finite())?,
        Variant::Float(v) => write_json_float(out, spark_f32_to_string(v), v.is_finite())?,
        v => v.to_json(out)?,
    }
    Ok(())
}

fn write_json_float(out: &mut Vec<u8>, value: String, finite: bool) -> Result<()> {
    if finite {
        out.extend_from_slice(value.as_bytes());
    } else {
        Variant::String(&value).to_json(out)?;
    }
    Ok(())
}

fn variant_strings(
    values: &VariantArray,
    timezone: &SparkTimeZone,
    safe: bool,
) -> Result<ArrayRef> {
    let mut strings = StringBuilder::new();
    let mut json = Vec::new();
    for value in values.iter() {
        match value.unwrap_or(Variant::Null) {
            Variant::Null => strings.append_null(),
            Variant::String(v) => strings.append_value(v),
            Variant::ShortString(v) => strings.append_value(v.as_str()),
            Variant::Binary(v) => match std::str::from_utf8(v) {
                Ok(s) => strings.append_value(s),
                Err(_) if safe => strings.append_null(),
                Err(e) => return Err(ArrowError::from(e).into()),
            },
            Variant::BooleanTrue => strings.append_value("true"),
            Variant::BooleanFalse => strings.append_value("false"),
            Variant::Int8(v) => strings.append_value(v.to_string()),
            Variant::Int16(v) => strings.append_value(v.to_string()),
            Variant::Int32(v) => strings.append_value(v.to_string()),
            Variant::Int64(v) => strings.append_value(v.to_string()),
            Variant::Decimal4(v) => strings.append_value(v.to_string()),
            Variant::Decimal8(v) => strings.append_value(v.to_string()),
            Variant::Decimal16(v) => strings.append_value(v.to_string()),
            Variant::Float(v) => strings.append_value(spark_f32_to_string(v)),
            Variant::Double(v) => strings.append_value(spark_f64_to_string(v)),
            Variant::Uuid(v) => strings.append_value(v.to_string()),
            Variant::Date(v) => {
                let days = v.num_days_from_ce() - CE_1970_DAYS;
                strings.append_value(
                    format_iso_date32(days).map_err(|e| exec_datafusion_err!("{e}"))?,
                );
            }
            Variant::Time(v) => {
                let nanos = i64::from(v.num_seconds_from_midnight()) * 1_000_000_000
                    + i64::from(v.nanosecond());
                strings.append_value(
                    format_iso_time64_nanos(nanos).map_err(|e| exec_datafusion_err!("{e}"))?,
                );
            }
            Variant::TimestampMicros(v) => {
                strings.append_value(
                    format_iso_timestamp(
                        v.timestamp_micros(),
                        TimeUnit::Microsecond,
                        Some(timezone),
                    )
                    .map_err(|e| exec_datafusion_err!("{e}"))?,
                );
            }
            Variant::TimestampNanos(v) => {
                let s = if let Some(ns) = v.timestamp_nanos_opt() {
                    format_iso_timestamp(ns, TimeUnit::Nanosecond, Some(timezone))
                } else {
                    format_iso_timestamp(
                        v.timestamp_micros(),
                        TimeUnit::Microsecond,
                        Some(timezone),
                    )
                }
                .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(s);
            }
            Variant::TimestampNtzMicros(v) => {
                strings.append_value(
                    format_iso_timestamp(
                        v.and_utc().timestamp_micros(),
                        TimeUnit::Microsecond,
                        None,
                    )
                    .map_err(|e| exec_datafusion_err!("{e}"))?,
                );
            }
            Variant::TimestampNtzNanos(v) => {
                let s = if let Some(ns) = v.and_utc().timestamp_nanos_opt() {
                    format_iso_timestamp(ns, TimeUnit::Nanosecond, None)
                } else {
                    format_iso_timestamp(
                        v.and_utc().timestamp_micros(),
                        TimeUnit::Microsecond,
                        None,
                    )
                }
                .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(s);
            }
            v @ (Variant::Object(_) | Variant::List(_)) => {
                json.clear();
                write_variant_json(v, timezone, &mut json)?;
                strings.append_value(std::str::from_utf8(&json).map_err(ArrowError::from)?);
            }
        }
    }
    Ok(Arc::new(strings.finish()))
}

fn invalid_variant_cast_err(target: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!("[INVALID_VARIANT_CAST] The variant value cannot be cast to \"{target}\".")
}

fn decimal_to_timestamp_ticks_checked(unscaled: i128, scale: u8, unit: TimeUnit) -> Option<i64> {
    let target_decimals = match unit {
        TimeUnit::Second => 0_i32,
        TimeUnit::Millisecond => 3_i32,
        TimeUnit::Microsecond => 6_i32,
        TimeUnit::Nanosecond => 9_i32,
    };
    let shift = target_decimals - i32::from(scale);
    if shift >= 0 {
        let factor = 10_i128.checked_pow(shift.unsigned_abs())?;
        let prod = unscaled.checked_mul(factor)?;
        i64::try_from(prod).ok()
    } else {
        let Some(divisor) = 10_i128.checked_pow(shift.unsigned_abs()) else {
            return Some(0);
        };
        i64::try_from(unscaled / divisor).ok()
    }
}

fn float_to_timestamp_ticks_checked(seconds: f64, unit: TimeUnit) -> Option<i64> {
    if !seconds.is_finite() {
        return None;
    }
    let scale = match unit {
        TimeUnit::Second => 1.0,
        TimeUnit::Millisecond => 1_000.0,
        TimeUnit::Microsecond => 1_000_000.0,
        TimeUnit::Nanosecond => 1_000_000_000.0,
    };
    let ticks = seconds * scale;
    if ticks >= (i64::MIN as f64) && ticks < UPPER_EXCLUSIVE_F64 {
        Some(ticks as i64)
    } else {
        None
    }
}

fn scale_micros_and_sub_nanos_to_unit(
    micros: i64,
    sub_micro_nanos: u32,
    unit: TimeUnit,
) -> Option<i64> {
    match unit {
        TimeUnit::Second => Some(micros.div_euclid(1_000_000)),
        TimeUnit::Millisecond => Some(micros.div_euclid(1_000)),
        TimeUnit::Microsecond => Some(micros),
        TimeUnit::Nanosecond => micros
            .checked_mul(1_000)?
            .checked_add(i64::from(sub_micro_nanos)),
    }
}

enum AnyTimestampBuilder {
    Second(TimestampSecondBuilder),
    Millisecond(TimestampMillisecondBuilder),
    Microsecond(TimestampMicrosecondBuilder),
    Nanosecond(TimestampNanosecondBuilder),
}

impl AnyTimestampBuilder {
    fn with_capacity(unit: TimeUnit, capacity: usize) -> Self {
        match unit {
            TimeUnit::Second => Self::Second(TimestampSecondBuilder::with_capacity(capacity)),
            TimeUnit::Millisecond => {
                Self::Millisecond(TimestampMillisecondBuilder::with_capacity(capacity))
            }
            TimeUnit::Microsecond => {
                Self::Microsecond(TimestampMicrosecondBuilder::with_capacity(capacity))
            }
            TimeUnit::Nanosecond => {
                Self::Nanosecond(TimestampNanosecondBuilder::with_capacity(capacity))
            }
        }
    }

    fn append_value(&mut self, value: i64) {
        match self {
            Self::Second(b) => b.append_value(value),
            Self::Millisecond(b) => b.append_value(value),
            Self::Microsecond(b) => b.append_value(value),
            Self::Nanosecond(b) => b.append_value(value),
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::Second(b) => b.append_null(),
            Self::Millisecond(b) => b.append_null(),
            Self::Microsecond(b) => b.append_null(),
            Self::Nanosecond(b) => b.append_null(),
        }
    }

    fn finish(self, tz: Option<Arc<str>>) -> ArrayRef {
        match self {
            Self::Second(mut b) => Arc::new(b.finish().with_timezone_opt(tz)),
            Self::Millisecond(mut b) => Arc::new(b.finish().with_timezone_opt(tz)),
            Self::Microsecond(mut b) => Arc::new(b.finish().with_timezone_opt(tz)),
            Self::Nanosecond(mut b) => Arc::new(b.finish().with_timezone_opt(tz)),
        }
    }
}

fn variant_dates(values: &VariantArray, spark_tz: &SparkTimeZone, safe: bool) -> Result<ArrayRef> {
    let mut b = Date32Builder::with_capacity(values.len());
    let now_us = system_now_utc_micros();
    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            b.append_null();
            continue;
        }
        let parsed: Option<i32> = match v {
            Variant::Date(d) => Some(d.num_days_from_ce() - CE_1970_DAYS),
            Variant::TimestampMicros(dt) | Variant::TimestampNanos(dt) => {
                spark_tz.utc_ticks_to_days(dt.timestamp_micros(), TimeUnit::Microsecond)
            }
            Variant::TimestampNtzMicros(dt) | Variant::TimestampNtzNanos(dt) => {
                i32::try_from(dt.and_utc().timestamp_micros().div_euclid(86_400_000_000)).ok()
            }
            Variant::String(s) => {
                evaluate_special_date(s, spark_tz, now_us).or_else(|| parse_date_string(s))
            }
            Variant::ShortString(s) => evaluate_special_date(s.as_str(), spark_tz, now_us)
                .or_else(|| parse_date_string(s.as_str())),
            _ => None,
        };
        match parsed {
            Some(d) => b.append_value(d),
            None if safe => b.append_null(),
            None => return Err(invalid_variant_cast_err("DATE")),
        }
    }
    Ok(Arc::new(b.finish()))
}

fn variant_timestamps(
    values: &VariantArray,
    spark_tz: &SparkTimeZone,
    unit: TimeUnit,
    is_ltz: bool,
    safe: bool,
) -> Result<ArrayRef> {
    let mut b = AnyTimestampBuilder::with_capacity(unit, values.len());
    let now_us = system_now_utc_micros();
    let cur_days = local_date_for_utc_micros(now_us, spark_tz);
    let target_label = if is_ltz { "TIMESTAMP" } else { "TIMESTAMP_NTZ" };
    let ticks_per_sec: i64 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };

    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            b.append_null();
            continue;
        }
        let parsed: Option<i64> = match v {
            Variant::TimestampMicros(dt) => {
                let utc_us = dt.timestamp_micros();
                if is_ltz {
                    scale_micros_and_sub_nanos_to_unit(utc_us, 0, unit)
                } else {
                    spark_tz
                        .utc_to_local_ticks(utc_us, TimeUnit::Microsecond)
                        .and_then(|local_us| scale_micros_and_sub_nanos_to_unit(local_us, 0, unit))
                }
            }
            Variant::TimestampNanos(dt) => {
                let utc_us = dt.timestamp_micros();
                let sub_ns = dt.timestamp_subsec_nanos() % 1_000;
                if is_ltz {
                    if unit == TimeUnit::Nanosecond {
                        dt.timestamp_nanos_opt()
                    } else {
                        scale_micros_and_sub_nanos_to_unit(utc_us, sub_ns, unit)
                    }
                } else {
                    spark_tz
                        .utc_to_local_ticks(utc_us, TimeUnit::Microsecond)
                        .and_then(|local_us| {
                            scale_micros_and_sub_nanos_to_unit(local_us, sub_ns, unit)
                        })
                }
            }
            Variant::TimestampNtzMicros(dt) => {
                let ntz_us = dt.and_utc().timestamp_micros();
                if is_ltz {
                    spark_tz
                        .local_to_utc_micros(ntz_us)
                        .and_then(|utc_us| scale_micros_and_sub_nanos_to_unit(utc_us, 0, unit))
                } else {
                    scale_micros_and_sub_nanos_to_unit(ntz_us, 0, unit)
                }
            }
            Variant::TimestampNtzNanos(dt) => {
                let utc_view = dt.and_utc();
                let ntz_us = utc_view.timestamp_micros();
                let sub_ns = utc_view.timestamp_subsec_nanos() % 1_000;
                if is_ltz {
                    spark_tz
                        .local_to_utc_micros(ntz_us)
                        .and_then(|utc_us| scale_micros_and_sub_nanos_to_unit(utc_us, sub_ns, unit))
                } else if unit == TimeUnit::Nanosecond {
                    utc_view.timestamp_nanos_opt()
                } else {
                    scale_micros_and_sub_nanos_to_unit(ntz_us, sub_ns, unit)
                }
            }
            Variant::Date(d) => {
                let days = d.num_days_from_ce() - CE_1970_DAYS;
                if is_ltz {
                    spark_tz.days_to_utc_ticks(days, unit)
                } else {
                    i64::from(days)
                        .checked_mul(86_400)
                        .and_then(|secs| secs.checked_mul(ticks_per_sec))
                }
            }
            Variant::Time(t) => {
                let tod_us = i64::from(t.num_seconds_from_midnight()) * 1_000_000
                    + i64::from(t.nanosecond() / 1_000);
                let sub_ns = t.nanosecond() % 1_000;
                let local_i128 = i128::from(cur_days) * 86_400_000_000 + i128::from(tod_us);
                if is_ltz {
                    spark_tz
                        .local_to_utc_micros_i128(local_i128)
                        .and_then(|utc_us| scale_micros_and_sub_nanos_to_unit(utc_us, sub_ns, unit))
                } else {
                    match unit {
                        TimeUnit::Second => i64::try_from(local_i128.div_euclid(1_000_000)).ok(),
                        TimeUnit::Millisecond => i64::try_from(local_i128.div_euclid(1_000)).ok(),
                        TimeUnit::Microsecond => i64::try_from(local_i128).ok(),
                        TimeUnit::Nanosecond => {
                            i64::try_from(local_i128 * 1_000 + i128::from(sub_ns)).ok()
                        }
                    }
                }
            }
            Variant::String(s) => parse_unformatted_string_to_unit(
                s,
                is_ltz,
                spark_tz,
                unit,
                Some(cur_days),
                now_us,
                true,
            )
            .ok(),
            Variant::ShortString(s) => parse_unformatted_string_to_unit(
                s.as_str(),
                is_ltz,
                spark_tz,
                unit,
                Some(cur_days),
                now_us,
                true,
            )
            .ok(),
            Variant::Int8(n) if is_ltz => i64::from(n).checked_mul(ticks_per_sec),
            Variant::Int16(n) if is_ltz => i64::from(n).checked_mul(ticks_per_sec),
            Variant::Int32(n) if is_ltz => i64::from(n).checked_mul(ticks_per_sec),
            Variant::Int64(n) if is_ltz => n.checked_mul(ticks_per_sec),
            Variant::Decimal4(d) if is_ltz => {
                decimal_to_timestamp_ticks_checked(i128::from(d.integer()), d.scale(), unit)
            }
            Variant::Decimal8(d) if is_ltz => {
                decimal_to_timestamp_ticks_checked(i128::from(d.integer()), d.scale(), unit)
            }
            Variant::Decimal16(d) if is_ltz => {
                decimal_to_timestamp_ticks_checked(d.integer(), d.scale(), unit)
            }
            Variant::Float(f) if is_ltz => float_to_timestamp_ticks_checked(f64::from(f), unit),
            Variant::Double(f) if is_ltz => float_to_timestamp_ticks_checked(f, unit),
            _ => None,
        };
        match parsed {
            Some(ticks) => b.append_value(ticks),
            None if safe => b.append_null(),
            None => return Err(invalid_variant_cast_err(target_label)),
        }
    }
    let tz: Option<Arc<str>> = is_ltz.then(|| Arc::from("UTC"));
    Ok(b.finish(tz))
}

fn truncate_nanos_to_precision(nanos: i64, precision: u8) -> i64 {
    let p = precision.min(9);
    if p == 9 {
        nanos
    } else {
        let factor = 10_i64.pow(9 - u32::from(p));
        nanos.div_euclid(factor) * factor
    }
}

fn variant_times(
    values: &VariantArray,
    spark_tz: &SparkTimeZone,
    precision: u8,
    safe: bool,
) -> Result<ArrayRef> {
    let mut nanos_vec = Vec::with_capacity(values.len());
    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            nanos_vec.push(None);
            continue;
        }
        let parsed: Option<i64> = match v {
            Variant::Time(t) => Some(
                i64::from(t.num_seconds_from_midnight()) * 1_000_000_000
                    + i64::from(t.nanosecond()),
            ),
            Variant::TimestampMicros(dt) => {
                let us = dt.timestamp_micros();
                let off = spark_tz.offset_secs_at_utc_ticks(us, TimeUnit::Microsecond);
                let local_us = i128::from(us) + i128::from(off) * 1_000_000;
                Some(((local_us.rem_euclid(86_400_000_000)) * 1_000) as i64)
            }
            Variant::TimestampNanos(dt) => {
                if let Some(ns) = dt.timestamp_nanos_opt() {
                    let off = spark_tz.offset_secs_at_utc_ticks(ns, TimeUnit::Nanosecond);
                    let local_ns = i128::from(ns) + i128::from(off) * 1_000_000_000;
                    Some((local_ns.rem_euclid(86_400_000_000_000)) as i64)
                } else {
                    let us = dt.timestamp_micros();
                    let off = spark_tz.offset_secs_at_utc_ticks(us, TimeUnit::Microsecond);
                    let local_us = i128::from(us) + i128::from(off) * 1_000_000;
                    Some(((local_us.rem_euclid(86_400_000_000)) * 1_000) as i64)
                }
            }
            Variant::TimestampNtzMicros(dt) => {
                let us = dt.and_utc().timestamp_micros();
                Some(us.rem_euclid(86_400_000_000) * 1_000)
            }
            Variant::TimestampNtzNanos(dt) => {
                if let Some(ns) = dt.and_utc().timestamp_nanos_opt() {
                    Some(ns.rem_euclid(86_400_000_000_000))
                } else {
                    let us = dt.and_utc().timestamp_micros();
                    Some(us.rem_euclid(86_400_000_000) * 1_000)
                }
            }
            Variant::String(s) => parse_time_nanoseconds(s),
            Variant::ShortString(s) => parse_time_nanoseconds(s.as_str()),
            _ => None,
        };
        match parsed {
            Some(ns) => nanos_vec.push(Some(truncate_nanos_to_precision(ns, precision))),
            None if safe => nanos_vec.push(None),
            None => return Err(invalid_variant_cast_err(&format!("TIME({precision})"))),
        }
    }

    Ok(match precision {
        0 => {
            let mut b = Time32SecondBuilder::with_capacity(nanos_vec.len());
            for v in nanos_vec {
                b.append_option(v.map(|ns| (ns.div_euclid(1_000_000_000)) as i32));
            }
            Arc::new(b.finish())
        }
        1..=3 => {
            let mut b = Time32MillisecondBuilder::with_capacity(nanos_vec.len());
            for v in nanos_vec {
                b.append_option(v.map(|ns| (ns.div_euclid(1_000_000)) as i32));
            }
            Arc::new(b.finish())
        }
        4..=6 => {
            let mut b = Time64MicrosecondBuilder::with_capacity(nanos_vec.len());
            for v in nanos_vec {
                b.append_option(v.map(|ns| ns.div_euclid(1_000)));
            }
            Arc::new(b.finish())
        }
        _ => {
            let mut b = Time64NanosecondBuilder::with_capacity(nanos_vec.len());
            for v in nanos_vec {
                b.append_option(v);
            }
            Arc::new(b.finish())
        }
    })
}

fn unwrap_encoded_field(field: &Field) -> Field {
    let mut metadata = field.metadata().clone();
    let mut dt = field.data_type();
    loop {
        match dt {
            DataType::Dictionary(_, values) => dt = values.as_ref(),
            DataType::RunEndEncoded(_, values) => {
                for (k, v) in values.metadata() {
                    if !metadata.contains_key(k) {
                        metadata.insert(k.clone(), v.clone());
                    }
                }
                dt = values.data_type();
            }
            _ => break,
        }
    }
    Field::new(field.name(), dt.clone(), field.is_nullable()).with_metadata(metadata)
}

fn invoke_variant_get(
    args: ScalarFunctionArgs,
    name: &str,
    safe: bool,
    timezone: &str,
    timestamp_ntz: bool,
) -> Result<ColumnarValue> {
    let variant_field = args
        .arg_fields
        .first()
        .ok_or_else(|| exec_datafusion_err!("expected argument field type"))?;

    let unwrapped_variant_field = unwrap_encoded_field(variant_field.as_ref());
    try_field_as_variant_array(&unwrapped_variant_field)?;

    let path_str = match args.args.get(1) {
        Some(ColumnarValue::Scalar(scalar)) => match scalar_string_value(scalar)? {
            Some(s) => s.to_owned(),
            None => return Err(generic_exec_err(name, "path must be a non-null string")),
        },
        _ => return Err(generic_exec_err(name, "path must be a constant string")),
    };

    let type_str = if args.args.len() >= 3 {
        match args.args.get(2) {
            Some(ColumnarValue::Scalar(scalar)) => match scalar_string_value(scalar)? {
                Some(s) => Some(s.to_owned()),
                None => return Err(generic_exec_err(name, "type must be a non-null string")),
            },
            _ => return Err(generic_exec_err(name, "type must be a constant string")),
        }
    } else {
        None
    };

    let variant_path = spark_path_to_variant_path(&path_str, name)?;
    let final_type = type_str
        .as_deref()
        .map(|s| spark_type_to_arrow(s, timestamp_ntz))
        .transpose()?;

    let Some(first_arg) = args.args.first() else {
        return exec_err!("{name}: missing variant argument");
    };
    let is_scalar_input = matches!(first_arg, ColumnarValue::Scalar(_));
    let variant_arr = match first_arg {
        ColumnarValue::Array(arr) => unpack_if_encoded(arr)?,
        ColumnarValue::Scalar(s) => unpack_if_encoded(&s.to_array_of_size(1)?)?,
    };
    if variant_arr.is_empty() {
        return Ok(ColumnarValue::Array(new_empty_array(
            args.return_field.data_type(),
        )));
    }
    if variant_arr.data_type().is_null() || variant_arr.logical_null_count() == variant_arr.len() {
        let out_dt = args.return_field.data_type();
        return if is_scalar_input {
            Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(out_dt)?))
        } else {
            Ok(ColumnarValue::Array(new_null_array(
                out_dt,
                variant_arr.len(),
            )))
        };
    }

    let extract_subvariant = || -> Result<VariantArray> {
        let out_field = variant_output_field(name);
        let values = variant_get(
            &variant_arr,
            build_get_options(variant_path.clone(), &Some(out_field)),
        )?;
        Ok(VariantArray::try_new(values.as_ref())?)
    };

    let result = match &final_type {
        Some(DataType::Utf8) => {
            let spark_tz =
                SparkTimeZone::parse(timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
            let values = extract_subvariant()?;
            variant_strings(&values, &spark_tz, safe)?
        }
        Some(DataType::Date32) => {
            let spark_tz =
                SparkTimeZone::parse(timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
            let values = extract_subvariant()?;
            variant_dates(&values, &spark_tz, safe)?
        }
        Some(DataType::Timestamp(unit, tz_opt)) => {
            let spark_tz =
                SparkTimeZone::parse(timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
            let values = extract_subvariant()?;
            variant_timestamps(&values, &spark_tz, *unit, tz_opt.is_some(), safe)?
        }
        Some(dt @ (DataType::Time32(_) | DataType::Time64(_))) => {
            let spark_tz =
                SparkTimeZone::parse(timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
            let precision = parse_requested_time_precision(type_str.as_deref(), dt);
            let values = extract_subvariant()?;
            variant_times(&values, &spark_tz, precision, safe)?
        }
        _ => {
            let (extract_field, needs_post_cast) = match &final_type {
                Some(DataType::Decimal128(_, _)) => (
                    Some(Arc::new(Field::new(name, DataType::Float64, true))),
                    true,
                ),
                Some(dt) => (Some(Arc::new(Field::new(name, dt.clone(), true))), false),
                None => (None, false),
            };
            let mut options = build_get_options(variant_path.clone(), &extract_field);
            if safe {
                options = options.with_cast_options(datafusion::arrow::compute::CastOptions {
                    safe: true,
                    ..Default::default()
                });
            }
            let extracted = variant_get(&variant_arr, options).map_err(|e| {
                datafusion_common::DataFusionError::Execution(format!("{name}: {e}"))
            })?;

            let extracted = if !needs_post_cast
                && extracted.null_count() == extracted.len()
                && !extracted.is_empty()
            {
                if let Some(ref dt) = final_type
                    && dt.is_integer()
                {
                    let bool_field = Some(Arc::new(Field::new(name, DataType::Boolean, true)));
                    let bool_options = build_get_options(variant_path.clone(), &bool_field);
                    let bool_result = variant_get(&variant_arr, bool_options).map_err(|e| {
                        datafusion_common::DataFusionError::Execution(format!("{name}: {e}"))
                    })?;
                    if bool_result.null_count() < bool_result.len() {
                        if safe {
                            datafusion::arrow::compute::cast_with_options(
                                &bool_result,
                                dt,
                                &datafusion::arrow::compute::CastOptions {
                                    safe: true,
                                    ..Default::default()
                                },
                            )?
                        } else {
                            datafusion::arrow::compute::cast(&bool_result, dt)?
                        }
                    } else {
                        extracted
                    }
                } else {
                    extracted
                }
            } else {
                extracted
            };

            if needs_post_cast {
                if let Some(ref dt) = final_type {
                    if safe {
                        datafusion::arrow::compute::cast_with_options(
                            &extracted,
                            dt,
                            &datafusion::arrow::compute::CastOptions {
                                safe: true,
                                ..Default::default()
                            },
                        )?
                    } else {
                        datafusion::arrow::compute::cast(&extracted, dt)?
                    }
                } else {
                    extracted
                }
            } else if type_str.is_none() {
                datafusion::arrow::compute::cast(
                    &extracted,
                    &DataType::Struct(
                        vec![
                            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, true),
                            variant_metadata_field(DataType::Binary, false),
                        ]
                        .into(),
                    ),
                )?
            } else {
                extracted
            }
        }
    };

    if is_scalar_input {
        let scalar = ScalarValue::try_from_array(&result, 0)?;
        Ok(ColumnarValue::Scalar(scalar))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

fn parse_requested_time_precision(type_str: Option<&str>, dt: &DataType) -> u8 {
    if let Some(raw) = type_str {
        let trimmed = raw.trim().to_ascii_lowercase();
        if let Some(p_str) = trimmed
            .strip_prefix("time(")
            .and_then(|s| s.strip_suffix(')'))
            && let Ok(p) = p_str.trim().parse::<u8>()
        {
            return p.min(9);
        }
    }
    time_precision_for_data_type(dt).unwrap_or(6)
}

/// Spark-compatible `variant_get(variant, path, type)` / `try_variant_get` function.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct VariantGet {
    signature: Signature,
    safe: bool,
    timezone: Arc<str>,
    timestamp_ntz: bool,
}

impl VariantGet {
    pub fn new(safe: bool, timezone: Arc<str>) -> Self {
        Self {
            // Date and timestamp targets evaluate special keywords and time-only strings against query time.
            signature: Signature::user_defined(Volatility::Stable),
            safe,
            timezone,
            timestamp_ntz: false,
        }
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn timezone(&self) -> &str {
        &self.timezone
    }

    pub fn safe(&self) -> bool {
        self.safe
    }

    pub fn timestamp_ntz(&self) -> bool {
        self.timestamp_ntz
    }
}

impl ScalarUDFImpl for VariantGet {
    fn name(&self) -> &str {
        if self.safe {
            "try_variant_get"
        } else {
            "variant_get"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        datafusion_common::internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        return_field_for_variant_get(self.name(), &args, self.timestamp_ntz)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 && arg_types.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 3),
                arg_types.len(),
            ));
        }
        let Some(arg0) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(self.name(), (2, 3), 0));
        };
        let Some(arg1) = arg_types.get(1) else {
            return Err(invalid_arg_count_exec_err(self.name(), (2, 3), 1));
        };
        let mut result = vec![arg0.clone()];
        result.push(match unwrap_dictionary_and_ree(arg1) {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
            DataType::Null => DataType::Utf8,
            _ => {
                return Err(unsupported_data_type_exec_err(self.name(), "string", arg1));
            }
        });
        if let Some(arg2) = arg_types.get(2) {
            result.push(match unwrap_dictionary_and_ree(arg2) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
                DataType::Null => DataType::Utf8,
                _ => {
                    return Err(unsupported_data_type_exec_err(self.name(), "string", arg2));
                }
            });
        }
        Ok(result)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_variant_get(
            args,
            self.name(),
            self.safe,
            &self.timezone,
            self.timestamp_ntz,
        )
    }
}

fn spark_type_to_arrow(raw: &str, timestamp_ntz: bool) -> Result<DataType> {
    let lower = raw.to_lowercase();
    let trimmed = lower.trim();

    if let Some(params) = trimmed
        .strip_prefix("decimal(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let parts: Vec<&str> = params.split(',').map(|s| s.trim()).collect();
        return match parts.as_slice() {
            [p, s] => {
                let precision = p.parse::<u8>().map_err(|_| {
                    generic_exec_err(
                        "spark_type_to_arrow",
                        &format!("invalid decimal precision: '{p}'"),
                    )
                })?;
                let scale = s.parse::<i8>().map_err(|_| {
                    generic_exec_err(
                        "spark_type_to_arrow",
                        &format!("invalid decimal scale: '{s}'"),
                    )
                })?;
                Ok(DataType::Decimal128(precision, scale))
            }
            _ => Err(generic_exec_err(
                "spark_type_to_arrow",
                &format!("invalid decimal type: '{raw}'. Expected: decimal(precision, scale)"),
            )),
        };
    }

    if let Some(p_str) = trimmed
        .strip_prefix("time(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let precision = p_str.trim().parse::<u8>().map_err(|_| {
            generic_exec_err(
                "spark_type_to_arrow",
                &format!("invalid time precision: '{p_str}'"),
            )
        })?;
        if precision > 9 {
            return Err(generic_exec_err(
                "spark_type_to_arrow",
                &format!("invalid time precision: '{precision}' (must be 0..=9)"),
            ));
        }
        return Ok(time_data_type_for_precision(precision));
    }

    match trimmed {
        "boolean" => return Ok(DataType::Boolean),
        "byte" | "tinyint" => return Ok(DataType::Int8),
        "short" | "smallint" => return Ok(DataType::Int16),
        "int" | "integer" => return Ok(DataType::Int32),
        "long" | "bigint" => return Ok(DataType::Int64),
        "float" => return Ok(DataType::Float32),
        "double" => return Ok(DataType::Float64),
        "decimal" => return Ok(DataType::Decimal128(10, 0)),
        "string" => return Ok(DataType::Utf8),
        "binary" => return Ok(DataType::Binary),
        "date" => return Ok(DataType::Date32),
        "time" => return Ok(DataType::Time64(TimeUnit::Microsecond)),
        "timestamp" => {
            let tz = (!timestamp_ntz).then(|| Arc::from("UTC"));
            return Ok(DataType::Timestamp(TimeUnit::Microsecond, tz));
        }
        "timestamp_ltz" => {
            return Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("UTC")),
            ));
        }
        "timestamp_ntz" => {
            return Ok(DataType::Timestamp(TimeUnit::Microsecond, None));
        }
        _ => {}
    }

    match raw.trim().parse::<DataType>() {
        Ok(DataType::Timestamp(unit, Some(_))) => {
            Ok(DataType::Timestamp(unit, Some(Arc::from("UTC"))))
        }
        Ok(data_type) => Ok(data_type),
        Err(ArrowError::ParseError(e)) => Err(exec_datafusion_err!("{e}")),
        Err(e) => Err(arrow_datafusion_err!(e)),
    }
}

fn spark_path_to_variant_path(path: &str, name: &str) -> Result<VariantPath<'static>> {
    spark_variant_path_parser()
        .parse(path)
        .into_result()
        .map_err(|errors| {
            let details = errors
                .into_iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ");

            generic_exec_err(
                name,
                &format!("'{path}' is not a valid variant extraction path: {details}"),
            )
        })
}

fn quoted_field_name<'src>(
    quote: char,
) -> impl Parser<'src, &'src str, String, extra::Err<Rich<'src, char>>> + Copy {
    let escaped_char = just('\\').ignore_then(any());
    let regular_char = none_of([quote, '\\']);

    just(quote)
        .ignore_then(escaped_char.or(regular_char).repeated().collect::<String>())
        .then_ignore(just(quote))
}

fn spark_variant_path_parser<'src>()
-> impl Parser<'src, &'src str, VariantPath<'static>, extra::Err<Rich<'src, char>>> {
    let ident_field_name = text::ident().map(|s: &str| VariantPathElement::field(s.to_string()));

    let single_quoted_field_name = quoted_field_name('\'').map(VariantPathElement::field);
    let double_quoted_field_name = quoted_field_name('"').map(VariantPathElement::field);
    let backtick_quoted_field_name = quoted_field_name('`').map(VariantPathElement::field);

    let field = just('.').ignore_then(choice((
        ident_field_name,
        single_quoted_field_name,
        double_quoted_field_name,
        backtick_quoted_field_name,
    )));

    let bracket_field = just('[')
        .ignore_then(choice((
            single_quoted_field_name,
            double_quoted_field_name,
            backtick_quoted_field_name,
        )))
        .then_ignore(just(']'));

    let index = just('[')
        .ignore_then(text::int(10).try_map(|s: &str, span| {
            s.parse::<usize>()
                .map(VariantPathElement::index)
                .map_err(|e| Rich::custom(span, format!("invalid array index: {e}")))
        }))
        .then_ignore(just(']'));

    just('$')
        .ignore_then(
            choice((field, index, bracket_field))
                .repeated()
                .collect::<Vec<_>>(),
        )
        .then_ignore(end())
        .map(|segments| segments.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn variant_path(elements: Vec<VariantPathElement<'static>>) -> VariantPath<'static> {
        elements.into_iter().collect()
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_valid_paths() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$", "variant_get")?,
            variant_path(vec![])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a".to_string())])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a[0]", "variant_get")?,
            variant_path(vec![
                VariantPathElement::field("a".to_string()),
                VariantPathElement::index(0),
            ])
        );
        assert_eq!(
            spark_path_to_variant_path("$[0]", "variant_get")?,
            variant_path(vec![VariantPathElement::index(0)])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a.b.c", "variant_get")?,
            variant_path(vec![
                VariantPathElement::field("a".to_string()),
                VariantPathElement::field("b".to_string()),
                VariantPathElement::field("c".to_string()),
            ])
        );
        assert_eq!(
            spark_path_to_variant_path("$.a[0].b", "variant_get")?,
            variant_path(vec![
                VariantPathElement::field("a".to_string()),
                VariantPathElement::index(0),
                VariantPathElement::field("b".to_string()),
            ])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_quoted_field_names() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$.`a-b`", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a-b".to_string())])
        );
        assert_eq!(
            spark_path_to_variant_path("$['a-b']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a-b".to_string())])
        );
        assert_eq!(
            spark_path_to_variant_path("$[\"a-b\"]", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a-b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_keeps_quoted_dot_as_single_field() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$['a.b']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a.b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_keeps_quoted_brackets_as_single_field() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$['a[0]']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a[0]".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_rejects_invalid_paths() -> Result<()> {
        assert!(spark_path_to_variant_path("$a[0]", "variant_get").is_err());
        assert!(spark_path_to_variant_path("$.", "variant_get").is_err());
        assert!(spark_path_to_variant_path("a[0]", "variant_get").is_err());
        assert!(spark_path_to_variant_path("$.a[]", "variant_get").is_err());
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_double_quote() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$[\"a\\\"b\"]", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a\"b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_single_quote() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$['a\\'b']", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a'b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_backtick() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$.`a\\`b`", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a`b".to_string())])
        );
        Ok(())
    }

    #[test]
    fn test_spark_variant_path_parser_accepts_escaped_backslash() -> Result<()> {
        assert_eq!(
            spark_path_to_variant_path("$[\"a\\\\b\"]", "variant_get")?,
            variant_path(vec![VariantPathElement::field("a\\b".to_string())])
        );
        Ok(())
    }
}
