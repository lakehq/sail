// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Int64Array, PrimitiveArray, PrimitiveBuilder,
    new_empty_array, new_null_array,
};
use arrow::compute::CastOptions;
use arrow::compute::kernels::cast::cast_with_options;
use arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    Field, FieldRef, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType,
    TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_ansi_mode;

use crate::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;
use crate::scalar::datetime::utils::exec::{StringColumnAccessor, scalar_string_value};

const MICROS_PER_DAY_I128: i128 = 86_400_000_000;

/// Spark's addition/subtraction of an interval (4-arg `[timestamp, interval, zone, negate]`) or
/// `timestampadd` unit+quantity (5-arg `[timestamp, unit, quantity, zone, negate]`) to/from a
/// `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ` across all 4 Arrow `TimeUnit`s (`Second`, `Millisecond`,
/// `Microsecond`, `Nanosecond`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampAddInterval {
    null_on_error: bool,
    signature: Signature,
}

impl Default for TimestampAddInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl TimestampAddInterval {
    pub fn new() -> Self {
        Self {
            null_on_error: false,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn try_variant() -> Self {
        Self {
            null_on_error: true,
            ..Self::new()
        }
    }

    pub fn null_on_error(&self) -> bool {
        self.null_on_error
    }
}

#[derive(Clone, Copy)]
struct ParsedIntervalStep {
    months: i32,
    days: i64,
    sub_day_nanos: i128,
}

impl ParsedIntervalStep {
    fn negated(self) -> Option<Self> {
        Some(Self {
            months: self.months.checked_neg()?,
            days: self.days.checked_neg()?,
            sub_day_nanos: self.sub_day_nanos.checked_neg()?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimestampAddUnit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl TimestampAddUnit {
    fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let upper = trimmed.to_ascii_uppercase();
        let normalized = upper.strip_prefix("SQL_TSI_").unwrap_or(upper.as_str());
        match normalized {
            "MICROSECOND" | "FRAC_SECOND" => Ok(Self::Microsecond),
            "MILLISECOND" => Ok(Self::Millisecond),
            "SECOND" => Ok(Self::Second),
            "MINUTE" => Ok(Self::Minute),
            "HOUR" => Ok(Self::Hour),
            "DAY" | "DAYOFYEAR" => Ok(Self::Day),
            "WEEK" => Ok(Self::Week),
            "MONTH" => Ok(Self::Month),
            "QUARTER" => Ok(Self::Quarter),
            "YEAR" => Ok(Self::Year),
            _ => exec_err!(
                "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `TIMESTAMPADD` is invalid: expects one of [MICROSECOND, MILLISECOND, SECOND, MINUTE, HOUR, DAY, DAYOFYEAR, WEEK, MONTH, QUARTER, YEAR], but got \"{raw}\"."
            ),
        }
    }

    fn is_physical_elapsed(self) -> bool {
        matches!(
            self,
            Self::Microsecond | Self::Millisecond | Self::Second | Self::Minute | Self::Hour
        )
    }

    fn step_for_quantity(self, quantity: i64, ts_unit: TimeUnit) -> Option<ParsedIntervalStep> {
        let check_i64_micros = matches!(ts_unit, TimeUnit::Microsecond | TimeUnit::Nanosecond);
        match self {
            Self::Microsecond => Some(ParsedIntervalStep {
                months: 0,
                days: 0,
                sub_day_nanos: i128::from(quantity) * 1_000,
            }),
            Self::Millisecond => {
                if check_i64_micros {
                    let us = quantity.checked_mul(1_000)?;
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(us) * 1_000,
                    })
                } else {
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(quantity).checked_mul(1_000_000)?,
                    })
                }
            }
            Self::Second => {
                if check_i64_micros {
                    let us = quantity.checked_mul(1_000_000)?;
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(us) * 1_000,
                    })
                } else {
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(quantity).checked_mul(1_000_000_000)?,
                    })
                }
            }
            Self::Minute => {
                if check_i64_micros {
                    let us = quantity.checked_mul(60_000_000)?;
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(us) * 1_000,
                    })
                } else {
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(quantity).checked_mul(60_000_000_000)?,
                    })
                }
            }
            Self::Hour => {
                if check_i64_micros {
                    let us = quantity.checked_mul(3_600_000_000)?;
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(us) * 1_000,
                    })
                } else {
                    Some(ParsedIntervalStep {
                        months: 0,
                        days: 0,
                        sub_day_nanos: i128::from(quantity).checked_mul(3_600_000_000_000)?,
                    })
                }
            }
            Self::Day => {
                let d = i32::try_from(quantity).ok()?;
                Some(ParsedIntervalStep {
                    months: 0,
                    days: i64::from(d),
                    sub_day_nanos: 0,
                })
            }
            Self::Week => {
                let d = i32::try_from(quantity).ok()?.checked_mul(7)?;
                Some(ParsedIntervalStep {
                    months: 0,
                    days: i64::from(d),
                    sub_day_nanos: 0,
                })
            }
            Self::Month => {
                let m = i32::try_from(quantity).ok()?;
                Some(ParsedIntervalStep {
                    months: m,
                    days: 0,
                    sub_day_nanos: 0,
                })
            }
            Self::Quarter => {
                let m = i32::try_from(quantity).ok()?.checked_mul(3)?;
                Some(ParsedIntervalStep {
                    months: m,
                    days: 0,
                    sub_day_nanos: 0,
                })
            }
            Self::Year => {
                let m = i32::try_from(quantity).ok()?.checked_mul(12)?;
                Some(ParsedIntervalStep {
                    months: m,
                    days: 0,
                    sub_day_nanos: 0,
                })
            }
        }
    }
}

fn int64_arg_forces_nullable(field: &Field) -> bool {
    let dt = field.data_type();
    if field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt) {
        return true;
    }
    let leaf = unwrap_dictionary_and_ree(dt);
    leaf.is_string()
        || matches!(
            leaf,
            DataType::Float16 | DataType::Float32 | DataType::Float64
        )
}

fn extract_int64_arg(
    col: &ColumnarValue,
    ansi_mode: bool,
    number_rows: usize,
) -> Result<Int64Array> {
    let leaf = unwrap_dictionary_and_ree(&col.data_type()).clone();
    if leaf.is_string() {
        let acc = StringColumnAccessor::try_from_columnar(col, number_rows)?;
        let mut builder = PrimitiveBuilder::<Int64Type>::with_capacity(number_rows);
        for i in 0..number_rows {
            let Some(s) = acc.value_at(i) else {
                builder.append_null();
                continue;
            };
            if ansi_mode {
                let trimmed = s.trim_matches(|c: char| c <= ' ' || c == '\x7f');
                if trimmed.is_empty() {
                    return exec_err!(
                        "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"BIGINT\" because it is malformed."
                    );
                }
                match trimmed.parse::<i64>() {
                    Ok(v) => builder.append_value(v),
                    Err(_) => {
                        return exec_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"BIGINT\" because it is malformed."
                        );
                    }
                }
            } else {
                match parse_spark_legacy_string_to_i64(s) {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
        }
        return Ok(builder.finish());
    }

    let array = unpack_if_encoded(&col.to_array(number_rows)?)?;
    match array.data_type() {
        DataType::Null => Ok(Int64Array::new_null(number_rows)),
        DataType::Int64 => Ok(array.as_primitive::<Int64Type>().clone()),
        DataType::Int8 => Ok(array.as_primitive::<Int8Type>().unary(i64::from)),
        DataType::Int16 => Ok(array.as_primitive::<Int16Type>().unary(i64::from)),
        DataType::Int32 => Ok(array.as_primitive::<Int32Type>().unary(i64::from)),
        DataType::UInt8 => Ok(array.as_primitive::<UInt8Type>().unary(i64::from)),
        DataType::UInt16 => Ok(array.as_primitive::<UInt16Type>().unary(i64::from)),
        DataType::UInt32 => Ok(array.as_primitive::<UInt32Type>().unary(i64::from)),
        DataType::UInt64 => {
            let src = array.as_primitive::<UInt64Type>();
            let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(src.len());
            for item in src.iter() {
                let Some(v) = item else {
                    b.append_null();
                    continue;
                };
                match i64::try_from(v) {
                    Ok(val) => b.append_value(val),
                    Err(_) if ansi_mode => {
                        return exec_err!(
                            "[CAST_OVERFLOW] The value {v} of the type \"UINT64\" cannot be cast to \"BIGINT\" due to an overflow."
                        );
                    }
                    Err(_) => b.append_null(),
                }
            }
            Ok(b.finish())
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let convert_f64 = |v: f64| -> Result<Option<i64>> {
                if !v.is_finite() {
                    if ansi_mode {
                        return exec_err!(
                            "[CAST_INVALID_INPUT] The value '{v}' of the type \"DOUBLE\" cannot be cast to \"BIGINT\"."
                        );
                    }
                    return Ok(None);
                }
                let t = v.trunc();
                // -9223372036854775808.0 == -(2^63) is exact in f64; +2^63 == 9223372036854775808.0 overflows i64.
                if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&t) {
                    if ansi_mode {
                        return exec_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] {v} cannot be represented as BIGINT."
                        );
                    }
                    return Ok(None);
                }
                Ok(Some(t as i64))
            };
            let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(number_rows);
            match array.data_type() {
                DataType::Float16 => {
                    for item in array.as_primitive::<Float16Type>().iter() {
                        match item {
                            Some(v) => b.append_option(convert_f64(f64::from(v))?),
                            None => b.append_null(),
                        }
                    }
                }
                DataType::Float32 => {
                    for item in array.as_primitive::<Float32Type>().iter() {
                        match item {
                            Some(v) => b.append_option(convert_f64(f64::from(v))?),
                            None => b.append_null(),
                        }
                    }
                }
                _ => {
                    for item in array.as_primitive::<Float64Type>().iter() {
                        match item {
                            Some(v) => b.append_option(convert_f64(v)?),
                            None => b.append_null(),
                        }
                    }
                }
            }
            Ok(b.finish())
        }
        DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => {
            // Truncate fractional digits toward zero (Spark Decimal -> IntegralType truncation).
            let scale_div = |scale: i8| -> Option<i128> {
                if scale <= 0 {
                    10_i128.checked_pow(u32::from((-scale).unsigned_abs()))
                } else {
                    10_i128.checked_pow(u32::from(scale.unsigned_abs()))
                }
            };
            if matches!(
                array.data_type(),
                DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _)
            ) {
                let scale = match array.data_type() {
                    DataType::Decimal32(_, s)
                    | DataType::Decimal64(_, s)
                    | DataType::Decimal128(_, s) => *s,
                    _ => 0,
                };
                let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(number_rows);
                let factor = scale_div(scale);
                let push_i128 = |b: &mut PrimitiveBuilder<Int64Type>,
                                 raw_opt: Option<i128>|
                 -> Result<()> {
                    let Some(raw) = raw_opt else {
                        b.append_null();
                        return Ok(());
                    };
                    let whole = match factor {
                        Some(f) if scale > 0 => Some(raw / f),
                        Some(f) if scale < 0 => raw.checked_mul(f),
                        Some(_) => Some(raw),
                        None if scale > 0 => Some(0),
                        None => None,
                    };
                    match whole.and_then(|w| i64::try_from(w).ok()) {
                        Some(v) => b.append_value(v),
                        None if ansi_mode => {
                            return exec_err!(
                                "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Decimal value cannot be represented as BIGINT."
                            );
                        }
                        None => b.append_null(),
                    }
                    Ok(())
                };
                match array.data_type() {
                    DataType::Decimal32(_, _) => {
                        for v in array.as_primitive::<Decimal32Type>().iter() {
                            push_i128(&mut b, v.map(i128::from))?;
                        }
                    }
                    DataType::Decimal64(_, _) => {
                        for v in array.as_primitive::<Decimal64Type>().iter() {
                            push_i128(&mut b, v.map(i128::from))?;
                        }
                    }
                    _ => {
                        for v in array.as_primitive::<Decimal128Type>().iter() {
                            push_i128(&mut b, v)?;
                        }
                    }
                }
                Ok(b.finish())
            } else {
                // Decimal256
                let DataType::Decimal256(_, scale) = array.data_type() else {
                    return internal_err!("expected Decimal256");
                };
                let opts = CastOptions {
                    safe: !ansi_mode,
                    format_options: Default::default(),
                };
                if *scale <= 0 {
                    let casted = cast_with_options(&array, &DataType::Int64, &opts).map_err(|e| {
                        exec_datafusion_err!(
                            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Decimal value cannot be represented as BIGINT: {e}"
                        )
                    })?;
                    Ok(casted.as_primitive::<Int64Type>().clone())
                } else {
                    let mut b = PrimitiveBuilder::<Int64Type>::with_capacity(number_rows);
                    let mut pow = arrow::datatypes::i256::ONE;
                    let mut pow_overflow = false;
                    for _ in 0..(*scale as u32) {
                        if let Some(next) = pow.checked_mul(arrow::datatypes::i256::from_i128(10)) {
                            pow = next;
                        } else {
                            pow_overflow = true;
                            break;
                        }
                    }
                    for item in array.as_primitive::<Decimal256Type>().iter() {
                        let Some(raw) = item else {
                            b.append_null();
                            continue;
                        };
                        if pow_overflow {
                            b.append_value(0);
                            continue;
                        }
                        let whole = raw.checked_div(pow);
                        match whole
                            .and_then(|w| w.to_i128())
                            .and_then(|w| i64::try_from(w).ok())
                        {
                            Some(v) => b.append_value(v),
                            None if ansi_mode => {
                                return exec_err!(
                                    "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Decimal value cannot be represented as BIGINT."
                                );
                            }
                            None => b.append_null(),
                        }
                    }
                    Ok(b.finish())
                }
            }
        }
        other => exec_err!("Unsupported BIGINT parameter type: {other}"),
    }
}

fn canonical_output_timestamp_type(dt: &DataType) -> Result<(TimeUnit, Option<Arc<str>>)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Timestamp(unit, Some(_)) => Ok((*unit, Some(Arc::from("UTC")))),
        DataType::Timestamp(unit, None) => Ok((*unit, None)),
        other => exec_err!("`spark_timestamp_add_interval` expects a TIMESTAMP, got {other:?}"),
    }
}

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
}

fn finish_with_tz<T: ArrowPrimitiveType<Native = i64>>(
    arr: PrimitiveArray<T>,
    unit: TimeUnit,
    out_tz: &Option<Arc<str>>,
) -> ArrayRef {
    let (_, values, nulls) = arr.into_parts();
    match unit {
        TimeUnit::Second => Arc::new(
            PrimitiveArray::<TimestampSecondType>::new(values, nulls)
                .with_timezone_opt(out_tz.clone()),
        ),
        TimeUnit::Millisecond => Arc::new(
            PrimitiveArray::<TimestampMillisecondType>::new(values, nulls)
                .with_timezone_opt(out_tz.clone()),
        ),
        TimeUnit::Microsecond => Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::new(values, nulls)
                .with_timezone_opt(out_tz.clone()),
        ),
        TimeUnit::Nanosecond => Arc::new(
            PrimitiveArray::<TimestampNanosecondType>::new(values, nulls)
                .with_timezone_opt(out_tz.clone()),
        ),
    }
}

fn split_duration_nanos(total_nanos: i128, preserve_sub_micro: bool) -> ParsedIntervalStep {
    let total_micros = total_nanos / 1_000;
    let sub_micro_nanos = if preserve_sub_micro {
        total_nanos % 1_000
    } else {
        0
    };
    let days = (total_micros / MICROS_PER_DAY_I128) as i64;
    let rem_micros = total_micros % MICROS_PER_DAY_I128;
    ParsedIntervalStep {
        months: 0,
        days,
        sub_day_nanos: rem_micros * 1_000 + sub_micro_nanos,
    }
}

fn decode_interval_at(
    intervals: &ArrayRef,
    idx: usize,
    preserve_sub_micro: bool,
) -> Result<Option<ParsedIntervalStep>> {
    if intervals.is_null(idx) {
        return Ok(None);
    }
    let step = match intervals.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            let a = intervals
                .as_primitive_opt::<DurationSecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Second)"))?;
            split_duration_nanos(i128::from(a.value(idx)) * 1_000_000_000, preserve_sub_micro)
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            let a = intervals
                .as_primitive_opt::<DurationMillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Millisecond)"))?;
            split_duration_nanos(i128::from(a.value(idx)) * 1_000_000, preserve_sub_micro)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let a = intervals
                .as_primitive_opt::<DurationMicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Microsecond)"))?;
            split_duration_nanos(i128::from(a.value(idx)) * 1_000, preserve_sub_micro)
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            let a = intervals
                .as_primitive_opt::<DurationNanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Nanosecond)"))?;
            split_duration_nanos(i128::from(a.value(idx)), preserve_sub_micro)
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let a = intervals
                .as_primitive_opt::<IntervalYearMonthType>()
                .ok_or_else(|| exec_datafusion_err!("expected Interval(YearMonth)"))?;
            ParsedIntervalStep {
                months: a.value(idx),
                days: 0,
                sub_day_nanos: 0,
            }
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let a = intervals
                .as_primitive_opt::<IntervalDayTimeType>()
                .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime)"))?;
            let v = a.value(idx);
            let total_nanos =
                i128::from(v.days) * 86_400_000_000_000 + i128::from(v.milliseconds) * 1_000_000;
            split_duration_nanos(total_nanos, preserve_sub_micro)
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let a = intervals
                .as_primitive_opt::<IntervalMonthDayNanoType>()
                .ok_or_else(|| exec_datafusion_err!("expected Interval(MonthDayNano)"))?;
            let v = a.value(idx);
            let sub_day_nanos = if preserve_sub_micro {
                i128::from(v.nanoseconds)
            } else {
                // Spark rounds sub-microsecond nanoseconds half away from zero on microsecond timestamps.
                let micros = v.nanoseconds / 1_000 + (v.nanoseconds % 1_000) / 500;
                i128::from(micros) * 1_000
            };
            ParsedIntervalStep {
                months: v.months,
                days: i64::from(v.days),
                sub_day_nanos,
            }
        }
        other => {
            return exec_err!("`spark_timestamp_add_interval` expects an interval, got {other}");
        }
    };
    Ok(Some(step))
}

fn eval_typed_unit<T>(
    ts_col: &ColumnarValue,
    iv_col: &ColumnarValue,
    unit: TimeUnit,
    out_tz: Option<Arc<str>>,
    effective_tz: &SparkTimeZone,
    negate: bool,
    null_on_error: bool,
    number_rows: usize,
) -> Result<ColumnarValue>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let preserve_sub_micro = unit == TimeUnit::Nanosecond;
    let mut cached_span: Option<UtcSpan> = None;
    let mut apply_one = |ticks: i64, raw_step: ParsedIntervalStep| -> Result<Option<i64>> {
        let Some(step) = (if negate {
            raw_step.negated()
        } else {
            Some(raw_step)
        }) else {
            if null_on_error {
                return Ok(None);
            }
            return exec_err!(
                "[DATETIME_OVERFLOW] Overflow negating interval in TIMESTAMP arithmetic"
            );
        };
        match effective_tz.add_interval_ticks_with_span(
            ticks,
            unit,
            step.months,
            step.days,
            step.sub_day_nanos,
            &mut cached_span,
        ) {
            Some(res) => Ok(Some(res)),
            None if null_on_error => Ok(None),
            None => {
                exec_err!("[DATETIME_OVERFLOW] Overflow in TIMESTAMP interval arithmetic")
            }
        }
    };

    match (ts_col, iv_col) {
        (ColumnarValue::Scalar(ts_sv), ColumnarValue::Scalar(iv_sv)) => {
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if ts_sv.is_null() || iv_sv.is_null() {
                return Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?));
            }
            let ts_arr = unpack_if_encoded(&ts_sv.to_array_of_size(1)?)?;
            let iv_arr = unpack_if_encoded(&iv_sv.to_array_of_size(1)?)?;
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(1);
            if ts_prim.is_null(0) {
                b.append_null();
            } else if let Some(step) = decode_interval_at(&iv_arr, 0, preserve_sub_micro)? {
                b.append_option(apply_one(ts_prim.value(0), step)?);
            } else {
                b.append_null();
            }
            let built = finish_with_tz(b.finish(), unit, &out_tz);
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                built.as_ref(),
                0,
            )?))
        }
        (ColumnarValue::Array(ts_raw), ColumnarValue::Scalar(iv_sv)) => {
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if ts_raw.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            if iv_sv.is_null() || ts_raw.null_count() == ts_raw.len() {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_raw.len())));
            }
            let ts_arr = unpack_if_encoded(ts_raw)?;
            let iv_arr = unpack_if_encoded(&iv_sv.to_array_of_size(1)?)?;
            let Some(step) = decode_interval_at(&iv_arr, 0, preserve_sub_micro)? else {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_arr.len())));
            };
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(ts_prim.len());
            for i in 0..ts_prim.len() {
                if ts_prim.is_null(i) {
                    b.append_null();
                } else {
                    b.append_option(apply_one(ts_prim.value(i), step)?);
                }
            }
            Ok(ColumnarValue::Array(finish_with_tz(
                b.finish(),
                unit,
                &out_tz,
            )))
        }
        (ColumnarValue::Scalar(ts_sv), ColumnarValue::Array(iv_raw)) => {
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if iv_raw.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            if ts_sv.is_null() || iv_raw.null_count() == iv_raw.len() {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, iv_raw.len())));
            }
            let ts_arr = unpack_if_encoded(&ts_sv.to_array_of_size(1)?)?;
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            if ts_prim.is_null(0) {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, iv_raw.len())));
            }
            let ticks = ts_prim.value(0);
            let iv_arr = unpack_if_encoded(iv_raw)?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(iv_arr.len());
            for i in 0..iv_arr.len() {
                if let Some(step) = decode_interval_at(&iv_arr, i, preserve_sub_micro)? {
                    b.append_option(apply_one(ticks, step)?);
                } else {
                    b.append_null();
                }
            }
            Ok(ColumnarValue::Array(finish_with_tz(
                b.finish(),
                unit,
                &out_tz,
            )))
        }
        _ => {
            let ts_arr = unpack_if_encoded(&ts_col.to_array(number_rows)?)?;
            let iv_arr = unpack_if_encoded(&iv_col.to_array(number_rows)?)?;
            if ts_arr.len() != iv_arr.len() {
                return exec_err!(
                    "`spark_timestamp_add_interval` array length mismatch: {} vs {}",
                    ts_arr.len(),
                    iv_arr.len()
                );
            }
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if ts_arr.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            if ts_arr.null_count() == ts_arr.len() || iv_arr.null_count() == iv_arr.len() {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_arr.len())));
            }
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(ts_prim.len());
            for i in 0..ts_prim.len() {
                if ts_prim.is_null(i) {
                    b.append_null();
                } else if let Some(step) = decode_interval_at(&iv_arr, i, preserve_sub_micro)? {
                    b.append_option(apply_one(ts_prim.value(i), step)?);
                } else {
                    b.append_null();
                }
            }
            Ok(ColumnarValue::Array(finish_with_tz(
                b.finish(),
                unit,
                &out_tz,
            )))
        }
    }
}

struct TimestampAddEvalCtx<'a> {
    ts_unit: TimeUnit,
    out_tz: Option<Arc<str>>,
    calendar_tz: &'a SparkTimeZone,
    negate: bool,
    null_on_error: bool,
    ansi_mode: bool,
    number_rows: usize,
}

fn eval_timestampadd_typed_unit<T>(
    ts_col: &ColumnarValue,
    unit_col: &ColumnarValue,
    qty_col: &ColumnarValue,
    ctx: &TimestampAddEvalCtx<'_>,
) -> Result<ColumnarValue>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let TimestampAddEvalCtx {
        ts_unit,
        ref out_tz,
        calendar_tz,
        negate,
        null_on_error,
        ansi_mode,
        number_rows,
    } = *ctx;
    let out_dt = DataType::Timestamp(ts_unit, out_tz.clone());
    let all_scalars = matches!(ts_col, ColumnarValue::Scalar(_))
        && matches!(unit_col, ColumnarValue::Scalar(_))
        && matches!(qty_col, ColumnarValue::Scalar(_));

    if !all_scalars && number_rows == 0 {
        return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
    }

    let utc_tz = SparkTimeZone::FixedOffset(0);
    let mut cached_calendar_span: Option<UtcSpan> = None;
    let apply_unit_qty = |ticks: i64,
                          add_unit: TimestampAddUnit,
                          quantity: i64,
                          cached_span: &mut Option<UtcSpan>|
     -> Result<Option<i64>> {
        let Some(raw_step) = add_unit.step_for_quantity(quantity, ts_unit) else {
            if null_on_error {
                return Ok(None);
            }
            return exec_err!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: add {quantity} {add_unit:?} to timestamp; long overflow."
            );
        };
        let Some(step) = (if negate {
            raw_step.negated()
        } else {
            Some(raw_step)
        }) else {
            if null_on_error {
                return Ok(None);
            }
            return exec_err!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: add {quantity} {add_unit:?} to timestamp; long overflow."
            );
        };
        let res = if add_unit.is_physical_elapsed() {
            utc_tz.add_interval_ticks(ticks, ts_unit, step.months, step.days, step.sub_day_nanos)
        } else {
            calendar_tz.add_interval_ticks_with_span(
                ticks,
                ts_unit,
                step.months,
                step.days,
                step.sub_day_nanos,
                cached_span,
            )
        };
        match res {
            Some(res) => Ok(Some(res)),
            None if null_on_error => Ok(None),
            None => exec_err!(
                "[DATETIME_OVERFLOW] Datetime operation overflow: add {quantity} {add_unit:?} to timestamp; long overflow."
            ),
        }
    };

    // Non-allocating `(Array, Scalar, Scalar)` and `(Scalar, Scalar, Scalar)` fast path.
    if let (ColumnarValue::Scalar(unit_sv), ColumnarValue::Scalar(qty_sv)) = (unit_col, qty_col) {
        if unit_sv.is_null() || qty_sv.is_null() {
            return if all_scalars {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&out_dt, number_rows)))
            };
        }
        let qty_arr = extract_int64_arg(qty_col, ansi_mode, 1)?;
        if qty_arr.is_null(0) {
            return if all_scalars {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
            } else {
                Ok(ColumnarValue::Array(new_null_array(&out_dt, number_rows)))
            };
        }
        let qty_val = qty_arr.value(0);
        let unit_str = scalar_string_value(unit_sv)?.ok_or_else(|| {
            exec_datafusion_err!("`TIMESTAMPADD` unit parameter must be a STRING")
        })?;

        match ts_col {
            ColumnarValue::Scalar(ts_sv) => {
                if ts_sv.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?));
                }
                let ts_arr = unpack_if_encoded(&ts_sv.to_array_of_size(1)?)?;
                let ts_prim = ts_arr
                    .as_primitive_opt::<T>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
                if ts_prim.is_null(0) {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?));
                }
                let parsed_unit = TimestampAddUnit::parse(unit_str)?;
                let mut b = PrimitiveBuilder::<T>::with_capacity(1);
                b.append_option(apply_unit_qty(
                    ts_prim.value(0),
                    parsed_unit,
                    qty_val,
                    &mut cached_calendar_span,
                )?);
                let built = finish_with_tz(b.finish(), ts_unit, out_tz);
                return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    built.as_ref(),
                    0,
                )?));
            }
            ColumnarValue::Array(ts_raw) => {
                if ts_raw.null_count() == ts_raw.len() {
                    return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_raw.len())));
                }
                let parsed_unit = TimestampAddUnit::parse(unit_str)?;
                let Some(raw_step) = parsed_unit.step_for_quantity(qty_val, ts_unit) else {
                    if null_on_error {
                        return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_raw.len())));
                    }
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: add {qty_val} {unit_str} to timestamp; long overflow."
                    );
                };
                let Some(step) = (if negate {
                    raw_step.negated()
                } else {
                    Some(raw_step)
                }) else {
                    if null_on_error {
                        return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_raw.len())));
                    }
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow: add {qty_val} {unit_str} to timestamp; long overflow."
                    );
                };
                let is_physical = parsed_unit.is_physical_elapsed();
                let ts_arr = unpack_if_encoded(ts_raw)?;
                let ts_prim = ts_arr
                    .as_primitive_opt::<T>()
                    .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
                let mut b = PrimitiveBuilder::<T>::with_capacity(ts_prim.len());
                for i in 0..ts_prim.len() {
                    if ts_prim.is_null(i) {
                        b.append_null();
                    } else {
                        let added = if is_physical {
                            utc_tz.add_interval_ticks(
                                ts_prim.value(i),
                                ts_unit,
                                step.months,
                                step.days,
                                step.sub_day_nanos,
                            )
                        } else {
                            calendar_tz.add_interval_ticks_with_span(
                                ts_prim.value(i),
                                ts_unit,
                                step.months,
                                step.days,
                                step.sub_day_nanos,
                                &mut cached_calendar_span,
                            )
                        };
                        match added {
                            Some(res) => b.append_value(res),
                            None if null_on_error => b.append_null(),
                            None => {
                                return exec_err!(
                                    "[DATETIME_OVERFLOW] Datetime operation overflow: add {qty_val} {unit_str} to timestamp; long overflow."
                                );
                            }
                        }
                    }
                }
                return Ok(ColumnarValue::Array(finish_with_tz(
                    b.finish(),
                    ts_unit,
                    out_tz,
                )));
            }
        }
    }

    let eval_rows = if all_scalars { 1 } else { number_rows };
    let ts_arr = unpack_if_encoded(&ts_col.to_array(eval_rows)?)?;
    let ts_prim = ts_arr
        .as_primitive_opt::<T>()
        .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
    let unit_acc = StringColumnAccessor::try_from_columnar(unit_col, eval_rows)?;
    let qty_arr = extract_int64_arg(qty_col, ansi_mode, eval_rows)?;

    let cached_unit = if let ColumnarValue::Scalar(sv) = unit_col
        && let Some(s) = scalar_string_value(sv)?
    {
        // Parse lazily only when at least one row is non-null across all 3 inputs.
        Some(s)
    } else {
        None
    };
    let mut parsed_cached_unit: Option<TimestampAddUnit> = None;

    let mut b = PrimitiveBuilder::<T>::with_capacity(eval_rows);
    for i in 0..eval_rows {
        if ts_prim.is_null(i) || qty_arr.is_null(i) {
            b.append_null();
            continue;
        }
        let Some(u_str) = unit_acc.value_at(i) else {
            b.append_null();
            continue;
        };
        let add_unit = if cached_unit.is_some() {
            if let Some(u) = parsed_cached_unit {
                u
            } else {
                let u = TimestampAddUnit::parse(u_str)?;
                parsed_cached_unit = Some(u);
                u
            }
        } else {
            TimestampAddUnit::parse(u_str)?
        };
        b.append_option(apply_unit_qty(
            ts_prim.value(i),
            add_unit,
            qty_arr.value(i),
            &mut cached_calendar_span,
        )?);
    }

    let built = finish_with_tz(b.finish(), ts_unit, out_tz);
    if all_scalars {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            built.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(built))
    }
}

impl ScalarUDFImpl for TimestampAddInterval {
    fn name(&self) -> &str {
        if self.null_on_error {
            "spark_try_timestamp_add_interval"
        } else {
            "spark_timestamp_add_interval"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if !matches!(args.arg_fields.len(), 4 | 5) {
            return exec_err!(
                "`spark_timestamp_add_interval` requires 4 or 5 arguments, got {}",
                args.arg_fields.len()
            );
        }
        let Some(first) = args.arg_fields.first() else {
            return exec_err!("`spark_timestamp_add_interval` requires 4 or 5 arguments, got 0");
        };
        let (unit, out_tz) = canonical_output_timestamp_type(first.data_type())?;
        let qty_forces_nullable = args.arg_fields.len() == 5
            && args
                .arg_fields
                .get(2)
                .is_some_and(|f| int64_arg_forces_nullable(f.as_ref()));
        let nullable = self.null_on_error
            || qty_forces_nullable
            || args.arg_fields.iter().any(|field| {
                field.is_nullable()
                    || field.data_type().is_null()
                    || unpacked_values_nullable(field.data_type())
            });
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(unit, out_tz),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            config_options,
            ..
        } = args;

        let parse_negate_and_tz = |zone: &ColumnarValue,
                                   negate: &ColumnarValue,
                                   is_ltz: bool|
         -> Result<(bool, SparkTimeZone)> {
            let neg = match negate {
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(n))) => *n,
                other => {
                    return exec_err!("invalid flag for `spark_timestamp_add_interval`: {other:?}");
                }
            };
            let tz = if is_ltz {
                let zone_str = match zone {
                    ColumnarValue::Scalar(sv) => scalar_string_value(sv)?.ok_or_else(|| {
                        exec_datafusion_err!("null time zone for `spark_timestamp_add_interval`")
                    })?,
                    other => {
                        return exec_err!(
                            "invalid time zone for `spark_timestamp_add_interval`: {other:?}"
                        );
                    }
                };
                SparkTimeZone::parse(zone_str).map_err(|e| exec_datafusion_err!("{e}"))?
            } else {
                SparkTimeZone::FixedOffset(0)
            };
            Ok((neg, tz))
        };

        match args.as_slice() {
            [timestamp, interval, zone, negate] => {
                let (unit, out_tz) = canonical_output_timestamp_type(&timestamp.data_type())?;
                let (negate, effective_tz) = parse_negate_and_tz(zone, negate, out_tz.is_some())?;
                match unit {
                    TimeUnit::Second => eval_typed_unit::<TimestampSecondType>(
                        timestamp,
                        interval,
                        unit,
                        out_tz,
                        &effective_tz,
                        negate,
                        self.null_on_error,
                        number_rows,
                    ),
                    TimeUnit::Millisecond => eval_typed_unit::<TimestampMillisecondType>(
                        timestamp,
                        interval,
                        unit,
                        out_tz,
                        &effective_tz,
                        negate,
                        self.null_on_error,
                        number_rows,
                    ),
                    TimeUnit::Microsecond => eval_typed_unit::<TimestampMicrosecondType>(
                        timestamp,
                        interval,
                        unit,
                        out_tz,
                        &effective_tz,
                        negate,
                        self.null_on_error,
                        number_rows,
                    ),
                    TimeUnit::Nanosecond => eval_typed_unit::<TimestampNanosecondType>(
                        timestamp,
                        interval,
                        unit,
                        out_tz,
                        &effective_tz,
                        negate,
                        self.null_on_error,
                        number_rows,
                    ),
                }
            }
            [timestamp, add_unit, quantity, zone, negate] => {
                let (unit, out_tz) = canonical_output_timestamp_type(&timestamp.data_type())?;
                let (negate, calendar_tz) = parse_negate_and_tz(zone, negate, out_tz.is_some())?;
                let ansi_mode = session_ansi_mode(&config_options);
                let ctx = TimestampAddEvalCtx {
                    ts_unit: unit,
                    out_tz,
                    calendar_tz: &calendar_tz,
                    negate,
                    null_on_error: self.null_on_error,
                    ansi_mode,
                    number_rows,
                };
                match unit {
                    TimeUnit::Second => eval_timestampadd_typed_unit::<TimestampSecondType>(
                        timestamp, add_unit, quantity, &ctx,
                    ),
                    TimeUnit::Millisecond => {
                        eval_timestampadd_typed_unit::<TimestampMillisecondType>(
                            timestamp, add_unit, quantity, &ctx,
                        )
                    }
                    TimeUnit::Microsecond => {
                        eval_timestampadd_typed_unit::<TimestampMicrosecondType>(
                            timestamp, add_unit, quantity, &ctx,
                        )
                    }
                    TimeUnit::Nanosecond => {
                        eval_timestampadd_typed_unit::<TimestampNanosecondType>(
                            timestamp, add_unit, quantity, &ctx,
                        )
                    }
                }
            }
            other => exec_err!(
                "`spark_timestamp_add_interval` requires 4 or 5 arguments, got {}",
                other.len()
            ),
        }
    }
}
