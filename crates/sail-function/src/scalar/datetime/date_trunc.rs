// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Date32Array, Date64Array, NullBufferBuilder,
    PrimitiveArray, PrimitiveBuilder, TimestampMicrosecondArray, new_null_array,
};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit,
    TimestampNanosecondType,
};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MILLI, MICROS_PER_MINUTE, MICROS_PER_SECOND,
    MILLIS_PER_DAY, NANOS_PER_MICRO, TruncLevel, trunc_date_days,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, finish_timestamp_array, resolve_optional_spark_tz, scalar_str_ref,
    short_circuit_empty_or_null, unpack_array_if_encoded, with_timestamp_array,
    wrap_columnar_output,
};
use crate::scalar::string::utils::memo::StrMemo;

#[inline]
fn parse_trunc_level(raw: &str) -> Option<TruncLevel> {
    if raw.eq_ignore_ascii_case("microsecond") {
        Some(TruncLevel::Microsecond)
    } else if raw.eq_ignore_ascii_case("millisecond") {
        Some(TruncLevel::Millisecond)
    } else if raw.eq_ignore_ascii_case("second") {
        Some(TruncLevel::Second)
    } else if raw.eq_ignore_ascii_case("minute") {
        Some(TruncLevel::Minute)
    } else if raw.eq_ignore_ascii_case("hour") {
        Some(TruncLevel::Hour)
    } else if raw.eq_ignore_ascii_case("day") || raw.eq_ignore_ascii_case("dd") {
        Some(TruncLevel::Day)
    } else if raw.eq_ignore_ascii_case("week") {
        Some(TruncLevel::Week)
    } else if raw.eq_ignore_ascii_case("month")
        || raw.eq_ignore_ascii_case("mon")
        || raw.eq_ignore_ascii_case("mm")
    {
        Some(TruncLevel::Month)
    } else if raw.eq_ignore_ascii_case("quarter") {
        Some(TruncLevel::Quarter)
    } else if raw.eq_ignore_ascii_case("year")
        || raw.eq_ignore_ascii_case("yyyy")
        || raw.eq_ignore_ascii_case("yy")
    {
        Some(TruncLevel::Year)
    } else {
        None
    }
}

#[inline]
fn is_valid_for_date(level: TruncLevel) -> bool {
    matches!(
        level,
        TruncLevel::Week | TruncLevel::Month | TruncLevel::Quarter | TruncLevel::Year
    )
}

fn truncate_timestamp_ticks_with_span(
    ticks: i64,
    unit: TimeUnit,
    level: TruncLevel,
    spark_tz: &SparkTimeZone,
    cached_span: &mut Option<UtcSpan>,
) -> Option<i64> {
    // Sub-minute levels are timezone-independent in Spark (`DateTimeUtils.truncTimestamp`).
    match level {
        TruncLevel::Microsecond => return Some(ticks),
        TruncLevel::Millisecond => {
            return match unit {
                TimeUnit::Microsecond => ticks.checked_sub(ticks.rem_euclid(MICROS_PER_MILLI)),
                _ => Some(ticks),
            };
        }
        TruncLevel::Second => {
            return match unit {
                TimeUnit::Microsecond => ticks.checked_sub(ticks.rem_euclid(MICROS_PER_SECOND)),
                TimeUnit::Millisecond => ticks.checked_sub(ticks.rem_euclid(1_000)),
                _ => Some(ticks),
            };
        }
        _ => {}
    }

    let utc_micros_opt = match unit {
        TimeUnit::Microsecond => Some(ticks),
        TimeUnit::Nanosecond => Some(ticks.div_euclid(NANOS_PER_MICRO)),
        TimeUnit::Millisecond => ticks.checked_mul(MICROS_PER_MILLI),
        TimeUnit::Second => ticks.checked_mul(MICROS_PER_SECOND),
    };
    if let Some(u_us) = utc_micros_opt {
        let orig_off =
            spark_tz.offset_secs_at_utc_ticks_with_span(u_us, TimeUnit::Microsecond, cached_span);
        let offset_us = i64::from(orig_off) * MICROS_PER_SECOND;
        if let Some(local_us) = u_us.checked_add(offset_us) {
            let trunc_local = match level {
                TruncLevel::Minute => local_us.checked_sub(local_us.rem_euclid(MICROS_PER_MINUTE)),
                TruncLevel::Hour => local_us.checked_sub(local_us.rem_euclid(MICROS_PER_HOUR)),
                TruncLevel::Day => local_us.checked_sub(local_us.rem_euclid(MICROS_PER_DAY)),
                TruncLevel::Week | TruncLevel::Month | TruncLevel::Quarter | TruncLevel::Year => {
                    trunc_date_days(local_us.div_euclid(MICROS_PER_DAY), level)
                        .and_then(|d| d.checked_mul(MICROS_PER_DAY))
                }
                _ => None,
            };
            if let Some(t_local) = trunc_local
                && let Some(cand_us) = t_local.checked_sub(offset_us)
                && (spark_tz.fixed_offset_secs().is_some()
                    || cached_span.is_some_and(|s| cand_us >= s.start_utc_micros))
            {
                return match unit {
                    TimeUnit::Second => Some(cand_us.div_euclid(MICROS_PER_SECOND)),
                    TimeUnit::Millisecond => Some(cand_us.div_euclid(MICROS_PER_MILLI)),
                    TimeUnit::Microsecond => Some(cand_us),
                    TimeUnit::Nanosecond => cand_us.checked_mul(NANOS_PER_MICRO),
                };
            }
        }
    }

    // Unified `i128` path for DST-straddling rows, `i64` boundaries, and wide `Second`/`Millisecond`.
    let u_us_i128 = match unit {
        TimeUnit::Second => i128::from(ticks) * i128::from(MICROS_PER_SECOND),
        TimeUnit::Millisecond => i128::from(ticks) * i128::from(MICROS_PER_MILLI),
        TimeUnit::Microsecond => i128::from(ticks),
        TimeUnit::Nanosecond => i128::from(ticks.div_euclid(NANOS_PER_MICRO)),
    };
    let orig_off = spark_tz.offset_secs_at_utc_ticks_with_span(ticks, unit, cached_span);
    let local_us = u_us_i128 + i128::from(orig_off) * i128::from(MICROS_PER_SECOND);
    let (trunc_local, preferred, at_start_of_day) = match level {
        TruncLevel::Minute => (
            local_us - local_us.rem_euclid(i128::from(MICROS_PER_MINUTE)),
            Some(orig_off),
            false,
        ),
        TruncLevel::Hour => (
            local_us - local_us.rem_euclid(i128::from(MICROS_PER_HOUR)),
            Some(orig_off),
            false,
        ),
        TruncLevel::Day => (
            local_us - local_us.rem_euclid(i128::from(MICROS_PER_DAY)),
            Some(orig_off),
            true,
        ),
        TruncLevel::Week | TruncLevel::Month | TruncLevel::Quarter | TruncLevel::Year => {
            let days = i64::try_from(local_us.div_euclid(i128::from(MICROS_PER_DAY))).ok()?;
            (
                i128::from(trunc_date_days(days, level)?) * i128::from(MICROS_PER_DAY),
                None,
                true,
            )
        }
        _ => return None,
    };
    let utc_us = spark_tz.local_to_utc_micros_wide_i128(trunc_local, preferred, at_start_of_day)?;
    match unit {
        TimeUnit::Second => i64::try_from(utc_us.div_euclid(i128::from(MICROS_PER_SECOND))).ok(),
        TimeUnit::Millisecond => {
            i64::try_from(utc_us.div_euclid(i128::from(MICROS_PER_MILLI))).ok()
        }
        TimeUnit::Microsecond => i64::try_from(utc_us).ok(),
        TimeUnit::Nanosecond => utc_us
            .checked_mul(i128::from(NANOS_PER_MICRO))
            .and_then(|ns| i64::try_from(ns).ok()),
    }
}

/// Spark-compatible `date_trunc(part, ts)` and `trunc(date, part)` (with `(part, date)` arg order).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateTrunc {
    timezone: Option<Arc<str>>,
    parsed_timezone: Option<SparkTimeZone>,
    signature: Signature,
}

impl Default for DateTrunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DateTrunc {
    pub fn new() -> Self {
        Self {
            timezone: None,
            parsed_timezone: None,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.parsed_timezone = timezone
            .as_deref()
            .and_then(|s| SparkTimeZone::parse(s).ok());
        self.timezone = timezone;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }
}

/// Maps `Timestamp(Nanosecond, tz)` to `Timestamp(Microsecond, tz)` (matching Spark's
/// `TruncTimestamp` microsecond output and preserving Spark Connect compatibility while
/// retaining wide-year `Second` / `Millisecond` Arrow timestamps).
fn canonical_trunc_data_type(dt: &DataType) -> Option<DataType> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("UTC")),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => {
            Some(DataType::Timestamp(TimeUnit::Microsecond, None))
        }
        DataType::Timestamp(unit, Some(_)) => {
            Some(DataType::Timestamp(*unit, Some(Arc::from("UTC"))))
        }
        DataType::Timestamp(unit, None) => Some(DataType::Timestamp(*unit, None)),
        DataType::Date32 => Some(DataType::Date32),
        DataType::Date64 => Some(DataType::Date64),
        DataType::Null => Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("UTC")),
        )),
        _ => None,
    }
}

/// Downscales `Timestamp(Nanosecond, tz)` to `Timestamp(Microsecond, tz)` via Euclidean floor
/// division (lossless for the `1677..2262` nanosecond domain).
fn downscale_ns_array_if_needed(arr: ArrayRef) -> Result<ArrayRef> {
    if let DataType::Timestamp(TimeUnit::Nanosecond, tz) = arr.data_type() {
        let tz_cloned = tz.clone();
        let ns = arr
            .as_primitive_opt::<TimestampNanosecondType>()
            .ok_or_else(|| exec_datafusion_err!("expected TimestampNanosecondArray"))?;
        let us: TimestampMicrosecondArray = ns
            .unary(|v| v.div_euclid(NANOS_PER_MICRO))
            .with_timezone_opt(tz_cloned);
        Ok(Arc::new(us))
    } else {
        Ok(arr)
    }
}

fn eval_date_dynamic<T: ArrowPrimitiveType>(
    a: &PrimitiveArray<T>,
    part_acc: &StringArgAccessor,
    is_scalar_val: bool,
    trunc_val: impl Fn(T::Native, TruncLevel) -> Result<T::Native>,
) -> Result<ArrayRef> {
    let rows = part_acc.len();
    let mut b = PrimitiveBuilder::<T>::with_capacity(rows);
    let mut part_memo = StrMemo::<Option<TruncLevel>>::new();
    for i in 0..rows {
        let idx = if is_scalar_val { 0 } else { i };
        if idx >= a.len() || a.is_null(idx) {
            b.append_null();
            continue;
        }
        let Some(raw) = part_acc.value_at(i) else {
            b.append_null();
            continue;
        };
        let Some(level) = *part_memo.get_or_try_insert_ref(raw, |s| {
            Ok(parse_trunc_level(s).filter(|&l| is_valid_for_date(l)))
        })?
        else {
            b.append_null();
            continue;
        };
        b.append_value(trunc_val(a.value(idx), level)?);
    }
    Ok(Arc::new(b.finish()))
}

fn eval_timestamp_dynamic_level<T: ArrowTimestampType>(
    arr: &PrimitiveArray<T>,
    part_acc: &StringArgAccessor,
    spark_tz: &SparkTimeZone,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let is_scalar_ts = arr.len() == 1 && part_acc.len() > 1;
    let rows = part_acc.len();
    let mut values = Vec::with_capacity(rows);
    let mut nulls = NullBufferBuilder::new(rows);
    let mut part_memo = StrMemo::<Option<TruncLevel>>::new();
    let mut cached_span = None;
    for i in 0..rows {
        let ts_idx = if is_scalar_ts { 0 } else { i };
        let Some(raw) = (ts_idx < arr.len() && !arr.is_null(ts_idx))
            .then(|| part_acc.value_at(i))
            .flatten()
        else {
            values.push(0);
            nulls.append_null();
            continue;
        };
        let Some(level) = *part_memo.get_or_try_insert_ref(raw, |s| Ok(parse_trunc_level(s)))?
        else {
            values.push(0);
            nulls.append_null();
            continue;
        };
        let v = arr.value(ts_idx);
        let truncated =
            truncate_timestamp_ticks_with_span(v, T::UNIT, level, spark_tz, &mut cached_span)
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                    )
                })?;
        values.push(truncated);
        nulls.append_non_null();
    }
    Ok(finish_timestamp_array(
        ScalarBuffer::from(values),
        nulls.finish(),
        T::UNIT,
        out_tz,
    ))
}

impl ScalarUDFImpl for DateTrunc {
    fn name(&self) -> &str {
        "date_trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [part_dt, val_dt] = arg_types else {
            return plan_err!(
                "date_trunc function requires 2 arguments, got {}",
                arg_types.len()
            );
        };
        let part_coerced = match unwrap_dictionary_and_ree(part_dt) {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => part_dt.clone(),
            _ => {
                return plan_err!(
                    "The granularity argument of date_trunc must be a string, got {part_dt}"
                );
            }
        };
        let val_coerced = match unwrap_dictionary_and_ree(val_dt) {
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
            }
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => val_dt.clone(),
            DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            dt if dt.is_string() => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
            }
            _ => {
                return plan_err!(
                    "The temporal argument of date_trunc must be a date or timestamp, got {val_dt}"
                );
            }
        };
        Ok(vec![part_coerced, val_coerced])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TruncInstant.nullable = true` / `TruncDate.nullable = true`, unconditional.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let out_dt = args
            .arg_fields
            .get(1)
            .and_then(|f| canonical_trunc_data_type(f.data_type()))
            .unwrap_or(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some(Arc::from("UTC")),
            ));
        Ok(Arc::new(Field::new(self.name(), out_dt, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [part_arg, value] = args.args.as_slice() else {
            return exec_err!(
                "date_trunc function requires 2 arguments, got {}",
                args.args.len()
            );
        };
        let Some(out_dt) = canonical_trunc_data_type(&value.data_type()) else {
            return exec_err!("date_trunc unsupported input type: {}", value.data_type());
        };
        if let Some(short) = short_circuit_empty_or_null(&args.args, args.number_rows, &out_dt)? {
            return Ok(short);
        }

        let both_scalar = matches!(
            (part_arg, value),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let is_scalar_val = matches!(value, ColumnarValue::Scalar(_));
        let val_rows = if is_scalar_val { 1 } else { args.number_rows };
        let trunc_d32 = |d: i32, lvl: TruncLevel| {
            trunc_date_days(i64::from(d), lvl)
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] Date32 {d} out of range in trunc")
                })
        };
        let trunc_d64 = |ms: i64, lvl: TruncLevel| {
            trunc_date_days(ms.div_euclid(MILLIS_PER_DAY), lvl)
                .and_then(|d| d.checked_mul(MILLIS_PER_DAY))
                .ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] Date64 {ms} out of range in trunc")
                })
        };

        if let ColumnarValue::Scalar(part_sv) = part_arg {
            let Some(level) = scalar_str_ref(part_sv)?.and_then(parse_trunc_level) else {
                return Ok(if both_scalar {
                    ColumnarValue::Scalar(ScalarValue::try_new_null(&out_dt)?)
                } else {
                    ColumnarValue::Array(new_null_array(&out_dt, args.number_rows))
                });
            };
            let arr =
                downscale_ns_array_if_needed(unpack_array_if_encoded(&value.to_array(val_rows)?)?)?;
            let out_arr: ArrayRef = match arr.data_type() {
                DataType::Null => new_null_array(&out_dt, arr.len()),
                DataType::Date32 if !is_valid_for_date(level) => new_null_array(&out_dt, arr.len()),
                DataType::Date32 => {
                    let a = arr
                        .as_primitive_opt::<Date32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                    let out: Date32Array = a.try_unary(|d| trunc_d32(d, level))?;
                    Arc::new(out)
                }
                DataType::Date64 if !is_valid_for_date(level) => new_null_array(&out_dt, arr.len()),
                DataType::Date64 => {
                    let a = arr
                        .as_primitive_opt::<Date64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                    let out: Date64Array = a.try_unary(|ms| trunc_d64(ms, level))?;
                    Arc::new(out)
                }
                DataType::Timestamp(_, tz_opt) => {
                    let (spark_tz, out_tz): (SparkTimeZone, Option<Arc<str>>) = if tz_opt.is_some()
                    {
                        (
                            resolve_optional_spark_tz(
                                self.parsed_timezone,
                                self.timezone.as_deref(),
                                &args.config_options,
                            )?,
                            Some(Arc::from("UTC")),
                        )
                    } else {
                        (SparkTimeZone::UTC, None)
                    };
                    let span = Cell::new(None::<UtcSpan>);
                    with_timestamp_array!(&arr, |T, typed| {
                        // Fast hoisted path for fixed UTC offset on microsecond timestamps.
                        let out: PrimitiveArray<T> = if T::UNIT == TimeUnit::Microsecond
                            && spark_tz.fixed_offset_secs() == Some(0)
                        {
                            match level {
                                    TruncLevel::Microsecond => typed.clone(),
                                    TruncLevel::Millisecond => typed.try_unary(|v| {
                                        v.checked_sub(v.rem_euclid(MICROS_PER_MILLI)).ok_or_else(|| {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        })
                                    })?,
                                    TruncLevel::Second => typed.try_unary(|v| {
                                        v.checked_sub(v.rem_euclid(MICROS_PER_SECOND)).ok_or_else(|| {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        })
                                    })?,
                                    TruncLevel::Minute => typed.try_unary(|v| {
                                        v.checked_sub(v.rem_euclid(MICROS_PER_MINUTE)).ok_or_else(|| {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        })
                                    })?,
                                    TruncLevel::Hour => typed.try_unary(|v| {
                                        v.checked_sub(v.rem_euclid(MICROS_PER_HOUR)).ok_or_else(|| {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        })
                                    })?,
                                    TruncLevel::Day => typed.try_unary(|v| {
                                        v.checked_sub(v.rem_euclid(MICROS_PER_DAY)).ok_or_else(|| {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        })
                                    })?,
                                    _ => typed.try_unary(|v| {
                                        trunc_date_days(v.div_euclid(MICROS_PER_DAY), level)
                                            .and_then(|d| d.checked_mul(MICROS_PER_DAY))
                                            .ok_or_else(|| {
                                                exec_datafusion_err!(
                                                    "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                                )
                                            })
                                    })?,
                                }
                        } else {
                            typed.try_unary(|v| {
                                    let mut s = span.get();
                                    let res = truncate_timestamp_ticks_with_span(
                                        v,
                                        T::UNIT,
                                        level,
                                        &spark_tz,
                                        &mut s,
                                    )
                                    .ok_or_else(|| {
                                        exec_datafusion_err!(
                                            "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                        )
                                    });
                                    span.set(s);
                                    res
                                })?
                        };
                        Ok(Arc::new(out.with_timezone_opt(out_tz)) as ArrayRef)
                    })?
                }
                other => return exec_err!("date_trunc unsupported input type: {other}"),
            };
            return wrap_columnar_output(out_arr, both_scalar);
        }

        let part_acc = StringArgAccessor::try_from_columnar(part_arg, args.number_rows)?;
        let arr =
            downscale_ns_array_if_needed(unpack_array_if_encoded(&value.to_array(val_rows)?)?)?;
        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(&out_dt, args.number_rows),
            DataType::Date32 => {
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                eval_date_dynamic(a, &part_acc, is_scalar_val, trunc_d32)?
            }
            DataType::Date64 => {
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                eval_date_dynamic(a, &part_acc, is_scalar_val, trunc_d64)?
            }
            DataType::Timestamp(_, tz_opt) => {
                let (spark_tz, out_tz) = if tz_opt.is_some() {
                    (
                        resolve_optional_spark_tz(
                            self.parsed_timezone,
                            self.timezone.as_deref(),
                            &args.config_options,
                        )?,
                        Some(Arc::from("UTC")),
                    )
                } else {
                    (SparkTimeZone::UTC, None)
                };
                with_timestamp_array!(&arr, |T, typed| {
                    eval_timestamp_dynamic_level::<T>(typed, &part_acc, &spark_tz, out_tz)
                })?
            }
            other => return exec_err!("date_trunc unsupported input type: {other}"),
        };
        Ok(ColumnarValue::Array(out_arr))
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let [_, timestamp] = input else {
            return internal_err!("date_trunc expects two arguments");
        };
        let out_dt = canonical_trunc_data_type(&timestamp.data_type())
            .unwrap_or_else(|| timestamp.data_type());
        Interval::make_unbounded(&out_dt)
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        let [granularity, value] = input else {
            return Ok(SortProperties::Unordered);
        };
        if !matches!(granularity.sort_properties, SortProperties::Singleton) {
            return Ok(SortProperties::Unordered);
        }
        let val_dt = value.range.data_type();
        let is_monotone = match unwrap_dictionary_and_ree(&val_dt) {
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => true,
            DataType::Timestamp(_, Some(_)) => self
                .parsed_timezone
                .is_some_and(|tz| tz.fixed_offset_secs().is_some()),
            _ => false,
        };
        Ok(if is_monotone {
            value.sort_properties
        } else {
            SortProperties::Unordered
        })
    }
}
