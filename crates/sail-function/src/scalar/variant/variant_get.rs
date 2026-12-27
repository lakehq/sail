// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/datafusion-contrib/datafusion-variant/blob/51e0d4be62d7675e9b7b56ed1c0b0a10ae4a28d7/src/variant_get.rs

use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Date32Builder, Date64Builder, NullBufferBuilder, StringBuilder,
};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{Date32Type, TimeUnit};
use arrow_schema::{ArrowError, DataType, Field, FieldRef};
use chrono::Timelike;
use chumsky::prelude::*;
use datafusion_common::{Result, ScalarValue, arrow_datafusion_err, exec_datafusion_err, exec_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use parquet_variant::{Variant, VariantPath, VariantPathElement};
use parquet_variant_compute::{GetOptions, VariantArray, VariantType, variant_get};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_MILLI, MICROS_PER_SECOND, MILLIS_PER_DAY, NANOS_PER_MICRO,
    NANOS_PER_SECOND, civil_from_days, ticks_per_day, ticks_per_second, write_iso_date,
    write_iso_time, write_iso_timestamp_with_span,
};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseOptions, parse_date_string,
    parse_iso_timestamp_ticks_with_cache, parse_time_nanoseconds,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common::spec;
use sail_common_datafusion::data_type::{
    DataTypeResolver, unwrap_dictionary_and_ree, unwrap_encoded_field,
};
use sail_common_datafusion::display::{write_spark_f32, write_spark_f64};
use sail_common_datafusion::metadata::{
    field_time_precision, field_with_time_precision, time_data_type_for_precision,
};
use sail_common_datafusion::session::time_zone::effective_query_start_utc_micros;
use sail_common_datafusion::variant::{
    VARIANT_VALUE_FIELD_NAME, variant_metadata_field, write_spark_variant_json_cached,
};

use crate::error::{generic_exec_err, invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    finish_timestamp_array, scalar_str_ref, unpack_array_if_encoded,
};
use crate::scalar::utils::structured::{
    PinnedTimeZone, TimeArrayBuilder, short_circuit_first_arg_empty_or_null,
};
use crate::scalar::variant::utils::helper::try_field_as_variant_array;

const UPPER_EXCLUSIVE_F64: f64 = 9_223_372_036_854_775_808.0_f64;

fn type_hint_from_scalar(
    field_name: &str,
    scalar: &ScalarValue,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<FieldRef> {
    let Some(type_name) = scalar_str_ref(scalar)? else {
        return Err(generic_exec_err(
            field_name,
            &format!(
                "type must be a non-null string literal, got {}",
                scalar.data_type()
            ),
        ));
    };
    let (dt, time_precision) = spark_type_to_arrow(type_name, session_timezone, timestamp_ntz)?;
    let field = Field::new(field_name, dt, true);
    let field = match time_precision {
        Some(precision) => field_with_time_precision(field, precision),
        None => field,
    };
    Ok(Arc::new(field))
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
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<FieldRef> {
    if let Some(path_opt) = args.scalar_arguments.get(1)
        && let Some(sv) = path_opt.as_ref()
        && scalar_str_ref(sv)?.is_none()
    {
        return Err(generic_exec_err(name, "path must be a non-null string"));
    }

    if args.scalar_arguments.len() >= 3 {
        if let Some(type_sv) = args.scalar_arguments.get(2).and_then(|opt| opt.as_ref()) {
            return type_hint_from_scalar(name, type_sv, session_timezone, timestamp_ntz);
        }
        return Err(generic_exec_err(
            name,
            "type must be a non-null constant string",
        ));
    }

    Ok(variant_output_field(name))
}

fn variant_strings(
    values: &VariantArray,
    timezone: &SparkTimeZone,
    safe: bool,
) -> Result<ArrayRef> {
    let mut strings = StringBuilder::with_capacity(values.len(), values.len().saturating_mul(16));
    let mut json = Vec::new();
    let mut fmt_buf = String::with_capacity(32);
    let mut cached_span: Option<UtcSpan> = None;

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
            Variant::Int8(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Int16(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Int32(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Int64(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Decimal4(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Decimal8(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Decimal16(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Float(v) => {
                fmt_buf.clear();
                let _ = write_spark_f32(v, &mut fmt_buf);
                strings.append_value(&fmt_buf);
            }
            Variant::Double(v) => {
                fmt_buf.clear();
                let _ = write_spark_f64(v, &mut fmt_buf);
                strings.append_value(&fmt_buf);
            }
            Variant::Uuid(v) => {
                fmt_buf.clear();
                let _ = write!(fmt_buf, "{v}");
                strings.append_value(&fmt_buf);
            }
            Variant::Date(v) => {
                fmt_buf.clear();
                let (y, m, d) = civil_from_days(i64::from(Date32Type::from_naive_date(v)));
                write_iso_date(&mut fmt_buf, y, m, d)
                    .map_err(|e| exec_datafusion_err!("failed to format date: {e}"))?;
                strings.append_value(&fmt_buf);
            }
            Variant::Time(v) => {
                fmt_buf.clear();
                let nanos = i64::from(v.num_seconds_from_midnight()) * NANOS_PER_SECOND
                    + i64::from(v.nanosecond());
                write_iso_time(&mut fmt_buf, nanos, TimeUnit::Nanosecond)
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(&fmt_buf);
            }
            Variant::TimestampMicros(v) => {
                fmt_buf.clear();
                write_iso_timestamp_with_span(
                    &mut fmt_buf,
                    v.timestamp_micros(),
                    TimeUnit::Microsecond,
                    Some(timezone),
                    &mut cached_span,
                )
                .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(&fmt_buf);
            }
            Variant::TimestampNanos(v) => {
                fmt_buf.clear();
                match v.timestamp_nanos_opt() {
                    Some(ns) => write_iso_timestamp_with_span(
                        &mut fmt_buf,
                        ns,
                        TimeUnit::Nanosecond,
                        Some(timezone),
                        &mut cached_span,
                    ),
                    None => write_iso_timestamp_with_span(
                        &mut fmt_buf,
                        v.timestamp_micros(),
                        TimeUnit::Microsecond,
                        Some(timezone),
                        &mut cached_span,
                    ),
                }
                .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(&fmt_buf);
            }
            Variant::TimestampNtzMicros(v) => {
                fmt_buf.clear();
                let mut no_span = None;
                write_iso_timestamp_with_span(
                    &mut fmt_buf,
                    v.and_utc().timestamp_micros(),
                    TimeUnit::Microsecond,
                    None,
                    &mut no_span,
                )
                .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(&fmt_buf);
            }
            Variant::TimestampNtzNanos(v) => {
                fmt_buf.clear();
                let mut no_span = None;
                match v.and_utc().timestamp_nanos_opt() {
                    Some(ns) => write_iso_timestamp_with_span(
                        &mut fmt_buf,
                        ns,
                        TimeUnit::Nanosecond,
                        None,
                        &mut no_span,
                    ),
                    None => write_iso_timestamp_with_span(
                        &mut fmt_buf,
                        v.and_utc().timestamp_micros(),
                        TimeUnit::Microsecond,
                        None,
                        &mut no_span,
                    ),
                }
                .map_err(|e| exec_datafusion_err!("{e}"))?;
                strings.append_value(&fmt_buf);
            }
            v @ (Variant::Object(_) | Variant::List(_)) => {
                json.clear();
                write_spark_variant_json_cached(v, timezone, &mut cached_span, &mut json)?;
                strings.append_value(std::str::from_utf8(&json).map_err(ArrowError::from)?);
            }
        }
    }
    Ok(Arc::new(strings.finish()))
}

fn invalid_variant_cast_err(target: &str) -> datafusion_common::DataFusionError {
    exec_datafusion_err!("[INVALID_VARIANT_CAST] The variant value cannot be cast to \"{target}\".")
}

fn scale_us_and_sub_ns(micros: i64, sub_ns: u32, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => Some(micros.div_euclid(MICROS_PER_SECOND)),
        TimeUnit::Millisecond => Some(micros.div_euclid(MICROS_PER_MILLI)),
        TimeUnit::Microsecond => Some(micros),
        TimeUnit::Nanosecond => micros
            .checked_mul(NANOS_PER_MICRO)?
            .checked_add(i64::from(sub_ns)),
    }
}

/// Checked decimal-seconds -> timestamp ticks conversion matching Spark `variantExpressions.scala`
/// (`castDecimalToTimestamp` `.longValueExact()`), returning `None` on overflow.
fn decimal_to_timestamp_ticks_checked(unscaled: i128, scale: u8, unit: TimeUnit) -> Option<i64> {
    let target_decimals = match unit {
        TimeUnit::Second => 0_i32,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    };
    let shift = target_decimals - i32::from(scale);
    if shift >= 0 {
        i64::try_from(unscaled.checked_mul(10_i128.checked_pow(shift.unsigned_abs())?)?).ok()
    } else {
        let Some(div) = 10_i128.checked_pow(shift.unsigned_abs()) else {
            return Some(0);
        };
        i64::try_from(unscaled / div).ok()
    }
}

fn float_to_timestamp_ticks(seconds: f64, unit: TimeUnit) -> Option<i64> {
    if !seconds.is_finite() {
        return None;
    }
    let ticks = seconds * (ticks_per_second(unit) as f64);
    (ticks >= (i64::MIN as f64) && ticks < UPPER_EXCLUSIVE_F64).then_some(ticks as i64)
}

fn variant_to_date32(
    v: &Variant<'_, '_>,
    spark_tz: &SparkTimeZone,
    cached_span: &mut Option<UtcSpan>,
) -> Option<i32> {
    match v {
        Variant::Date(d) => Some(Date32Type::from_naive_date(*d)),
        Variant::TimestampMicros(dt) | Variant::TimestampNanos(dt) => spark_tz
            .utc_ticks_to_days_with_span(dt.timestamp_micros(), TimeUnit::Microsecond, cached_span),
        Variant::TimestampNtzMicros(dt) | Variant::TimestampNtzNanos(dt) => {
            i32::try_from(dt.and_utc().timestamp_micros().div_euclid(MICROS_PER_DAY)).ok()
        }
        // Spark `variantExpressions.scala:433` does not evaluate special keywords (`today`/`now`).
        Variant::String(s) => parse_date_string(s),
        Variant::ShortString(s) => parse_date_string(s.as_str()),
        _ => None,
    }
}

fn variant_dates(values: &VariantArray, spark_tz: &SparkTimeZone, safe: bool) -> Result<ArrayRef> {
    let mut b = Date32Builder::with_capacity(values.len());
    let mut cached_span: Option<UtcSpan> = None;
    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            b.append_null();
            continue;
        }
        match variant_to_date32(&v, spark_tz, &mut cached_span) {
            Some(d) => b.append_value(d),
            None if safe => b.append_null(),
            None => return Err(invalid_variant_cast_err("DATE")),
        }
    }
    Ok(Arc::new(b.finish()))
}

fn variant_date64s(
    values: &VariantArray,
    spark_tz: &SparkTimeZone,
    safe: bool,
) -> Result<ArrayRef> {
    let mut b = Date64Builder::with_capacity(values.len());
    let mut cached_span: Option<UtcSpan> = None;
    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            b.append_null();
            continue;
        }
        let parsed = variant_to_date32(&v, spark_tz, &mut cached_span)
            .and_then(|d| i64::from(d).checked_mul(MILLIS_PER_DAY));
        match parsed {
            Some(ms) => b.append_value(ms),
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
    tz_label: Option<Arc<str>>,
    now_us: i64,
    safe: bool,
) -> Result<ArrayRef> {
    let is_ltz = tz_label.is_some();
    let mut out = Vec::with_capacity(values.len());
    let mut nulls = NullBufferBuilder::new(values.len());
    let cur_days = spark_tz
        .current_date_days(now_us)
        .ok_or_else(|| exec_datafusion_err!("current query timestamp overflows date range"))?;
    let target_label = if is_ltz { "TIMESTAMP" } else { "TIMESTAMP_NTZ" };
    let tps = ticks_per_second(unit);
    let mut utc_span: Option<UtcSpan> = None;
    let mut parse_cache = TimestampParseCache::default();
    let parse_opts = TimestampParseOptions {
        allow_tz_for_ntz: true,
        allow_just_time: true,
        just_time_date_days: Some(cur_days),
        now_utc_micros: Some(now_us),
    };

    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            out.push(0);
            nulls.append_null();
            continue;
        }
        let parsed = match v {
            Variant::TimestampMicros(dt) => {
                let us = dt.timestamp_micros();
                if is_ltz {
                    scale_us_and_sub_ns(us, 0, unit)
                } else {
                    let off = spark_tz.offset_secs_at_utc_ticks_with_span(
                        us,
                        TimeUnit::Microsecond,
                        &mut utc_span,
                    );
                    us.checked_add(i64::from(off) * MICROS_PER_SECOND)
                        .and_then(|l| scale_us_and_sub_ns(l, 0, unit))
                }
            }
            Variant::TimestampNanos(dt) => {
                let (us, sub_ns) = (dt.timestamp_micros(), dt.timestamp_subsec_nanos() % 1_000);
                if is_ltz {
                    if unit == TimeUnit::Nanosecond {
                        dt.timestamp_nanos_opt()
                    } else {
                        scale_us_and_sub_ns(us, sub_ns, unit)
                    }
                } else {
                    let off = spark_tz.offset_secs_at_utc_ticks_with_span(
                        us,
                        TimeUnit::Microsecond,
                        &mut utc_span,
                    );
                    us.checked_add(i64::from(off) * MICROS_PER_SECOND)
                        .and_then(|l| scale_us_and_sub_ns(l, sub_ns, unit))
                }
            }
            Variant::TimestampNtzMicros(dt) => {
                let us = dt.and_utc().timestamp_micros();
                if is_ltz {
                    spark_tz
                        .local_to_utc_ticks_with_span(
                            us,
                            TimeUnit::Microsecond,
                            &mut parse_cache.local_span,
                        )
                        .and_then(|u| scale_us_and_sub_ns(u, 0, unit))
                } else {
                    scale_us_and_sub_ns(us, 0, unit)
                }
            }
            Variant::TimestampNtzNanos(dt) => {
                let utc = dt.and_utc();
                let (us, sub_ns) = (utc.timestamp_micros(), utc.timestamp_subsec_nanos() % 1_000);
                if is_ltz {
                    spark_tz
                        .local_to_utc_ticks_with_span(
                            us,
                            TimeUnit::Microsecond,
                            &mut parse_cache.local_span,
                        )
                        .and_then(|u| scale_us_and_sub_ns(u, sub_ns, unit))
                } else if unit == TimeUnit::Nanosecond {
                    utc.timestamp_nanos_opt()
                } else {
                    scale_us_and_sub_ns(us, sub_ns, unit)
                }
            }
            Variant::Date(d) => {
                let days = Date32Type::from_naive_date(d);
                if is_ltz {
                    spark_tz.days_to_utc_ticks_with_span(days, unit, &mut parse_cache.local_span)
                } else {
                    i64::from(days).checked_mul(ticks_per_day(unit))
                }
            }
            Variant::Time(t) => {
                let tod_us = i64::from(t.num_seconds_from_midnight()) * MICROS_PER_SECOND
                    + i64::from(t.nanosecond() / 1_000);
                let sub_ns = t.nanosecond() % 1_000;
                let local = i128::from(cur_days) * i128::from(MICROS_PER_DAY) + i128::from(tod_us);
                if is_ltz {
                    spark_tz
                        .local_to_utc_micros_i128(local)
                        .and_then(|u| scale_us_and_sub_ns(u, sub_ns, unit))
                } else {
                    match unit {
                        TimeUnit::Second => {
                            i64::try_from(local.div_euclid(i128::from(MICROS_PER_SECOND))).ok()
                        }
                        TimeUnit::Millisecond => {
                            i64::try_from(local.div_euclid(i128::from(MICROS_PER_MILLI))).ok()
                        }
                        TimeUnit::Microsecond => i64::try_from(local).ok(),
                        TimeUnit::Nanosecond => {
                            i64::try_from(local * i128::from(NANOS_PER_MICRO) + i128::from(sub_ns))
                                .ok()
                        }
                    }
                }
            }
            // Spark `variantExpressions.scala:433` does not evaluate special keywords (`today`/`now`).
            Variant::String(s) => parse_iso_timestamp_ticks_with_cache(
                s,
                unit,
                is_ltz,
                spark_tz,
                parse_opts,
                &mut parse_cache,
            )
            .ok(),
            Variant::ShortString(s) => parse_iso_timestamp_ticks_with_cache(
                s.as_str(),
                unit,
                is_ltz,
                spark_tz,
                parse_opts,
                &mut parse_cache,
            )
            .ok(),
            Variant::Int8(n) if is_ltz => i64::from(n).checked_mul(tps),
            Variant::Int16(n) if is_ltz => i64::from(n).checked_mul(tps),
            Variant::Int32(n) if is_ltz => i64::from(n).checked_mul(tps),
            Variant::Int64(n) if is_ltz => n.checked_mul(tps),
            Variant::Decimal4(d) if is_ltz => {
                decimal_to_timestamp_ticks_checked(i128::from(d.integer()), d.scale(), unit)
            }
            Variant::Decimal8(d) if is_ltz => {
                decimal_to_timestamp_ticks_checked(i128::from(d.integer()), d.scale(), unit)
            }
            Variant::Decimal16(d) if is_ltz => {
                decimal_to_timestamp_ticks_checked(d.integer(), d.scale(), unit)
            }
            Variant::Float(f) if is_ltz => float_to_timestamp_ticks(f64::from(f), unit),
            Variant::Double(f) if is_ltz => float_to_timestamp_ticks(f, unit),
            _ => None,
        };
        match parsed {
            Some(ticks) => {
                out.push(ticks);
                nulls.append_non_null();
            }
            None if safe => {
                out.push(0);
                nulls.append_null();
            }
            None => return Err(invalid_variant_cast_err(target_label)),
        }
    }
    Ok(finish_timestamp_array(
        ScalarBuffer::from(out),
        nulls.finish(),
        unit,
        tz_label,
    ))
}

fn variant_times(
    values: &VariantArray,
    spark_tz: &SparkTimeZone,
    return_field: &Field,
    safe: bool,
) -> Result<ArrayRef> {
    let precision = field_time_precision(return_field).unwrap_or(6);
    let mut tb = TimeArrayBuilder::try_from_field(return_field, values.len())?;
    let mut cached_span: Option<UtcSpan> = None;

    for value in values.iter() {
        let v = value.unwrap_or(Variant::Null);
        if matches!(v, Variant::Null) {
            tb.append_null();
            continue;
        }
        let parsed = match v {
            Variant::Time(t) => Some(
                i64::from(t.num_seconds_from_midnight()) * NANOS_PER_SECOND
                    + i64::from(t.nanosecond()),
            ),
            Variant::TimestampMicros(dt) | Variant::TimestampNanos(dt) => {
                let us = dt.timestamp_micros();
                let sub_ns = i64::from(dt.timestamp_subsec_nanos() % 1_000);
                let off = spark_tz.offset_secs_at_utc_ticks_with_span(
                    us,
                    TimeUnit::Microsecond,
                    &mut cached_span,
                );
                let local_us = i128::from(us) + i128::from(off) * i128::from(MICROS_PER_SECOND);
                Some(
                    (local_us.rem_euclid(i128::from(MICROS_PER_DAY)) as i64) * NANOS_PER_MICRO
                        + sub_ns,
                )
            }
            Variant::TimestampNtzMicros(dt) | Variant::TimestampNtzNanos(dt) => {
                let utc = dt.and_utc();
                let us = utc.timestamp_micros();
                let sub_ns = i64::from(utc.timestamp_subsec_nanos() % 1_000);
                Some(us.rem_euclid(MICROS_PER_DAY) * NANOS_PER_MICRO + sub_ns)
            }
            Variant::String(s) => parse_time_nanoseconds(s),
            Variant::ShortString(s) => parse_time_nanoseconds(s.as_str()),
            _ => None,
        };
        match parsed {
            Some(ns) => tb.append_nanos(ns)?,
            None if safe => tb.append_null(),
            None => return Err(invalid_variant_cast_err(&format!("TIME({precision})"))),
        }
    }

    Ok(tb.finish())
}

fn invoke_variant_get(
    args: ScalarFunctionArgs,
    name: &str,
    safe: bool,
    timezone: &PinnedTimeZone,
) -> Result<ColumnarValue> {
    let variant_field = args
        .arg_fields
        .first()
        .ok_or_else(|| exec_datafusion_err!("expected argument field type"))?;
    let unwrapped_variant_field = unwrap_encoded_field(variant_field.as_ref());
    if !unwrapped_variant_field.data_type().is_null() {
        try_field_as_variant_array(&unwrapped_variant_field)?;
    }

    let path_str = match args.args.get(1) {
        Some(ColumnarValue::Scalar(scalar)) => match scalar_str_ref(scalar)? {
            Some(s) => s.to_owned(),
            None => return Err(generic_exec_err(name, "path must be a non-null string")),
        },
        _ => return Err(generic_exec_err(name, "path must be a constant string")),
    };

    let has_type_arg = args.args.len() >= 3;
    if has_type_arg {
        match args.args.get(2) {
            Some(ColumnarValue::Scalar(scalar)) => {
                if scalar_str_ref(scalar)?.is_none() {
                    return Err(generic_exec_err(name, "type must be a non-null string"));
                }
            }
            _ => return Err(generic_exec_err(name, "type must be a constant string")),
        }
    }

    let variant_path = spark_path_to_variant_path(&path_str, name)?;
    let out_dt = args.return_field.data_type();
    if let Some(short) =
        short_circuit_first_arg_empty_or_null(&args.args, out_dt, args.number_rows)?
    {
        return Ok(short);
    }

    let Some(first_arg) = args.args.first() else {
        return exec_err!("{name}: missing variant argument");
    };
    let all_scalars = args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let variant_arr = match first_arg {
        ColumnarValue::Array(arr) => unpack_array_if_encoded(arr)?,
        ColumnarValue::Scalar(s) => {
            unpack_array_if_encoded(&s.to_array_of_size(if all_scalars {
                1
            } else {
                args.number_rows
            })?)?
        }
    };

    // Zero-copy fast path for root path `"$"` (used by every `CAST(variant AS T)`).
    let extract_subvariant = || -> Result<VariantArray> {
        if variant_path.is_empty() {
            return Ok(VariantArray::try_new(variant_arr.as_ref())?);
        }
        let out_field = variant_output_field(name);
        let values = variant_get(
            &variant_arr,
            build_get_options(variant_path.clone(), &Some(out_field)),
        )?;
        Ok(VariantArray::try_new(values.as_ref())?)
    };
    let now_us = effective_query_start_utc_micros(args.config_options.as_ref(), None);

    let result = match has_type_arg.then_some(out_dt) {
        Some(DataType::Utf8) => {
            variant_strings(&extract_subvariant()?, &timezone.resolve()?, safe)?
        }
        Some(DataType::LargeUtf8) => arrow::compute::cast(
            &variant_strings(&extract_subvariant()?, &timezone.resolve()?, safe)?,
            &DataType::LargeUtf8,
        )?,
        Some(DataType::Utf8View) => arrow::compute::cast(
            &variant_strings(&extract_subvariant()?, &timezone.resolve()?, safe)?,
            &DataType::Utf8View,
        )?,
        Some(DataType::Date32) => {
            variant_dates(&extract_subvariant()?, &timezone.resolve()?, safe)?
        }
        Some(DataType::Date64) => {
            variant_date64s(&extract_subvariant()?, &timezone.resolve()?, safe)?
        }
        Some(DataType::Timestamp(unit, tz_opt)) => variant_timestamps(
            &extract_subvariant()?,
            &timezone.resolve()?,
            *unit,
            tz_opt.clone(),
            now_us,
            safe,
        )?,
        Some(DataType::Time32(_) | DataType::Time64(_)) => variant_times(
            &extract_subvariant()?,
            &timezone.resolve()?,
            args.return_field.as_ref(),
            safe,
        )?,
        final_type => {
            let (extract_field, needs_post_cast) = match final_type {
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

            let cast_array = |arr: &ArrayRef, dt: &DataType| -> Result<ArrayRef> {
                if safe {
                    Ok(datafusion::arrow::compute::cast_with_options(
                        arr,
                        dt,
                        &datafusion::arrow::compute::CastOptions {
                            safe: true,
                            ..Default::default()
                        },
                    )?)
                } else {
                    Ok(datafusion::arrow::compute::cast(arr, dt)?)
                }
            };

            let extracted = if !needs_post_cast
                && extracted.null_count() == extracted.len()
                && !extracted.is_empty()
                && let Some(dt) = final_type
                && dt.is_integer()
            {
                let bool_field = Some(Arc::new(Field::new(name, DataType::Boolean, true)));
                let bool_result =
                    variant_get(&variant_arr, build_get_options(variant_path, &bool_field))
                        .map_err(|e| {
                            datafusion_common::DataFusionError::Execution(format!("{name}: {e}"))
                        })?;
                if bool_result.null_count() < bool_result.len() {
                    cast_array(&bool_result, dt)?
                } else {
                    extracted
                }
            } else {
                extracted
            };

            if needs_post_cast {
                match final_type {
                    Some(dt) => cast_array(&extracted, dt)?,
                    None => extracted,
                }
            } else if !has_type_arg {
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

    if all_scalars {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

/// Spark-compatible `variant_get(variant, path, type)` / `try_variant_get` function.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct VariantGet {
    signature: Signature,
    safe: bool,
    timezone: PinnedTimeZone,
    default_timestamp_ntz: bool,
}

impl VariantGet {
    pub fn new(safe: bool, timezone: Arc<str>) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Stable),
            safe,
            timezone: PinnedTimeZone::new(timezone),
            default_timestamp_ntz: false,
        }
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.default_timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn timezone(&self) -> &str {
        self.timezone.as_str()
    }

    pub fn safe(&self) -> bool {
        self.safe
    }

    pub fn default_timestamp_ntz(&self) -> bool {
        self.default_timestamp_ntz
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
        return_field_for_variant_get(
            self.name(),
            &args,
            self.timezone.as_str(),
            self.default_timestamp_ntz,
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let (arg0, arg1, arg2) = match arg_types {
            [a0, a1] => (a0, a1, None),
            [a0, a1, a2] => (a0, a1, Some(a2)),
            _ => {
                return Err(invalid_arg_count_exec_err(
                    self.name(),
                    (2, 3),
                    arg_types.len(),
                ));
            }
        };
        let coerce_str = |dt: &DataType| match unwrap_dictionary_and_ree(dt) {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                Ok(DataType::Utf8)
            }
            _ => Err(unsupported_data_type_exec_err(self.name(), "string", dt)),
        };
        let mut result = vec![arg0.clone(), coerce_str(arg1)?];
        if let Some(a2) = arg2 {
            result.push(coerce_str(a2)?);
        }
        Ok(result)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_variant_get(args, self.name(), self.safe, &self.timezone)
    }
}

fn spark_type_to_arrow(
    raw: &str,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<(DataType, Option<u8>)> {
    let lower = raw.to_lowercase();
    let trimmed = lower.trim();

    if let Some(params) = trimmed.strip_circumfix("decimal(", ')') {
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
                Ok((DataType::Decimal128(precision, scale), None))
            }
            _ => Err(generic_exec_err(
                "spark_type_to_arrow",
                &format!("invalid decimal type: '{raw}'. Expected: decimal(precision, scale)"),
            )),
        };
    }

    if let Some(p_str) = trimmed.strip_circumfix("time(", ')') {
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
        return Ok((time_data_type_for_precision(precision), Some(precision)));
    }

    let resolver = DataTypeResolver {
        session_timezone: Arc::from(session_timezone),
        default_timestamp_ltz: !timestamp_ntz,
        use_large_var_types: false,
    };

    match trimmed {
        "boolean" => return Ok((DataType::Boolean, None)),
        "byte" | "tinyint" => return Ok((DataType::Int8, None)),
        "short" | "smallint" => return Ok((DataType::Int16, None)),
        "int" | "integer" => return Ok((DataType::Int32, None)),
        "long" | "bigint" => return Ok((DataType::Int64, None)),
        "float" => return Ok((DataType::Float32, None)),
        "double" => return Ok((DataType::Float64, None)),
        "decimal" => return Ok((DataType::Decimal128(10, 0), None)),
        "string" => return Ok((DataType::Utf8, None)),
        "binary" => return Ok((DataType::Binary, None)),
        "date" => return Ok((DataType::Date32, None)),
        "time" => return Ok((DataType::Time64(TimeUnit::Microsecond), Some(6))),
        "timestamp" => {
            let dt = resolver
                .resolve_data_type(&spec::DataType::Timestamp {
                    time_unit: spec::TimeUnit::Microsecond,
                    timestamp_type: spec::TimestampType::Configured,
                })
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            return Ok((dt, None));
        }
        "timestamp_ltz" => {
            let dt = resolver
                .resolve_data_type(&spec::DataType::Timestamp {
                    time_unit: spec::TimeUnit::Microsecond,
                    timestamp_type: spec::TimestampType::WithLocalTimeZone,
                })
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            return Ok((dt, None));
        }
        "timestamp_ntz" => return Ok((DataType::Timestamp(TimeUnit::Microsecond, None), None)),
        _ => {}
    }

    match raw.trim().parse::<DataType>() {
        Ok(DataType::Timestamp(unit, Some(_))) => {
            let tz = resolver
                .resolve_timezone(&spec::TimestampType::WithLocalTimeZone)
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            Ok((DataType::Timestamp(unit, tz), None))
        }
        Ok(data_type) => Ok((data_type, None)),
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
