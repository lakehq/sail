// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Date32Array, Date64Array, NullBufferBuilder,
    PrimitiveArray, PrimitiveBuilder, new_null_array,
};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit,
};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MILLI, MICROS_PER_MINUTE, MICROS_PER_SECOND,
    MILLIS_PER_DAY, MILLIS_PER_SECOND, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND,
    TruncLevel, add_months_civil, civil_from_days, days_from_civil, ticks_per_second,
    trunc_date_days,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::array::encoding::invoke_lifted_columnar;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::utils::common::{
    PinnedTimeZone, StringArgAccessor, finish_timestamp_array, make_timestamp_scalar,
    resolve_pinned_tz, scalar_str_ref, short_circuit_empty_or_null, unpack_array_if_encoded,
    with_timestamp_array,
};
use crate::scalar::string::utils::memo::StrMemo;

const PREIMAGE_SCAN_MARGIN_MICROS: i64 = 36 * MICROS_PER_HOUR;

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

pub(crate) fn is_valid_trunc_unit(raw: &str, val_dt: &DataType) -> bool {
    let Some(level) = parse_trunc_level(raw) else {
        return false;
    };
    match unwrap_dictionary_and_ree(val_dt) {
        DataType::Date32 | DataType::Date64 => is_valid_for_date(level),
        DataType::Timestamp(_, _) | DataType::Null => true,
        _ => false,
    }
}

#[inline]
fn sub_minute_step_ticks(level: TruncLevel, unit: TimeUnit) -> Option<i64> {
    match (level, unit) {
        (TruncLevel::Microsecond, TimeUnit::Nanosecond) => Some(NANOS_PER_MICRO),
        (TruncLevel::Microsecond, _) => Some(1),
        (TruncLevel::Millisecond, TimeUnit::Nanosecond) => Some(NANOS_PER_MILLI),
        (TruncLevel::Millisecond, TimeUnit::Microsecond) => Some(MICROS_PER_MILLI),
        (TruncLevel::Millisecond, _) => Some(1),
        (TruncLevel::Second, TimeUnit::Nanosecond) => Some(NANOS_PER_SECOND),
        (TruncLevel::Second, TimeUnit::Microsecond) => Some(MICROS_PER_SECOND),
        (TruncLevel::Second, TimeUnit::Millisecond) => Some(MILLIS_PER_SECOND),
        (TruncLevel::Second, TimeUnit::Second) => Some(1),
        _ => None,
    }
}

#[inline]
fn utc_micros_i128_to_ticks(utc_us: i128, unit: TimeUnit) -> Option<i64> {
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

#[inline]
fn ticks_to_utc_micros_i128(ticks: i64, unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => i128::from(ticks) * i128::from(MICROS_PER_SECOND),
        TimeUnit::Millisecond => i128::from(ticks) * i128::from(MICROS_PER_MILLI),
        TimeUnit::Microsecond => i128::from(ticks),
        TimeUnit::Nanosecond => i128::from(ticks.div_euclid(NANOS_PER_MICRO)),
    }
}

fn truncate_timestamp_ticks_with_span(
    ticks: i64,
    unit: TimeUnit,
    level: TruncLevel,
    spark_tz: &SparkTimeZone,
    cached_span: &mut Option<UtcSpan>,
) -> Option<i64> {
    // Sub-minute levels are timezone-independent in Spark (`DateTimeUtils.truncTimestamp`).
    if let Some(step) = sub_minute_step_ticks(level, unit) {
        return if step == 1 {
            Some(ticks)
        } else {
            ticks.checked_sub(ticks.rem_euclid(step))
        };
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
    let u_us_i128 = ticks_to_utc_micros_i128(ticks, unit);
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
    utc_micros_i128_to_ticks(utc_us, unit)
}

#[inline]
fn next_trunc_date_days(days: i64, level: TruncLevel) -> Option<i64> {
    match level {
        TruncLevel::Day => days.checked_add(1),
        TruncLevel::Week => days.checked_add(7),
        TruncLevel::Month => {
            let (year, month, _) = civil_from_days(days);
            let (ny, nm, nd) = add_months_civil(year, month, 1, 1)?;
            days_from_civil(ny, nm, nd)
        }
        TruncLevel::Quarter => {
            let (year, month, _) = civil_from_days(days);
            let (ny, nm, nd) = add_months_civil(year, month, 1, 3)?;
            days_from_civil(ny, nm, nd)
        }
        TruncLevel::Year => {
            let (year, _, _) = civil_from_days(days);
            days_from_civil(year.checked_add(1)?, 1, 1)
        }
        _ => None,
    }
}

fn timestamp_preimage_bounds(
    lo: i64,
    unit: TimeUnit,
    level: TruncLevel,
    spark_tz: &SparkTimeZone,
) -> Option<(i64, i64)> {
    if let Some(step) = sub_minute_step_ticks(level, unit) {
        if step > 1 && lo.rem_euclid(step) != 0 {
            return None;
        }
        let hi = lo.checked_add(step)?;
        return (lo < hi).then_some((lo, hi));
    }

    let mut span = None;
    let trunc = |t: i64, sp: &mut Option<UtcSpan>| {
        truncate_timestamp_ticks_with_span(t, unit, level, spark_tz, sp)
    };
    if trunc(lo, &mut span) != Some(lo) {
        return None;
    }

    let hi = match level {
        TruncLevel::Minute | TruncLevel::Hour => {
            let step_secs = if level == TruncLevel::Minute {
                60
            } else {
                3_600
            };
            let fast_cand = ticks_per_second(unit)
                .checked_mul(step_secs)
                .and_then(|step| lo.checked_add(step))
                .filter(|&cand| {
                    cand.checked_sub(1)
                        .is_some_and(|last| trunc(last, &mut span) == Some(lo))
                        && trunc(cand, &mut span) == Some(cand)
                });
            if let Some(cand) = fast_cand {
                cand
            } else {
                let bucket_us = i128::from(step_secs) * i128::from(MICROS_PER_SECOND);
                let orig_off = spark_tz.offset_secs_at_utc_ticks_with_span(lo, unit, &mut span);
                let local_us = ticks_to_utc_micros_i128(lo, unit)
                    + i128::from(orig_off) * i128::from(MICROS_PER_SECOND);
                let next_local = (local_us.div_euclid(bucket_us) + 1).checked_mul(bucket_us)?;
                let utc_us =
                    spark_tz.local_to_utc_micros_wide_i128(next_local, Some(orig_off), false)?;
                utc_micros_i128_to_ticks(utc_us, unit)?
            }
        }
        TruncLevel::Day
        | TruncLevel::Week
        | TruncLevel::Month
        | TruncLevel::Quarter
        | TruncLevel::Year => {
            let orig_off = spark_tz.offset_secs_at_utc_ticks_with_span(lo, unit, &mut span);
            let local_us = ticks_to_utc_micros_i128(lo, unit)
                + i128::from(orig_off) * i128::from(MICROS_PER_SECOND);
            let local_days = i64::try_from(local_us.div_euclid(i128::from(MICROS_PER_DAY))).ok()?;
            let next_days = next_trunc_date_days(local_days, level)?;
            let next_local_us = i128::from(next_days).checked_mul(i128::from(MICROS_PER_DAY))?;
            let utc_us = spark_tz.local_to_utc_micros_wide_i128(next_local_us, None, true)?;
            utc_micros_i128_to_ticks(utc_us, unit)?
        }
        _ => return None,
    };

    if lo >= hi || trunc(hi, &mut span) != Some(hi) || trunc(hi - 1, &mut span) != Some(lo) {
        return None;
    }
    if let Some(prev) = lo.checked_sub(1)
        && !trunc(prev, &mut span).is_some_and(|t| t < lo)
    {
        return None;
    }

    // Verify monotonicity and exact bucket membership across every offset transition in
    // `[lo - 36h, hi + 36h]` so non-monotone fall-back anomalies return `None`.
    if spark_tz.fixed_offset_secs().is_none() {
        let lo_us_i128 = ticks_to_utc_micros_i128(lo, unit);
        let hi_us_i128 = ticks_to_utc_micros_i128(hi, unit);
        if hi_us_i128 >= -5_364_662_400_000_000 {
            let (Ok(lo_us), Ok(hi_us)) = (i64::try_from(lo_us_i128), i64::try_from(hi_us_i128))
            else {
                return None;
            };
            let mut cur_us = lo_us.saturating_sub(PREIMAGE_SCAN_MARGIN_MICROS);
            let end_us = hi_us.saturating_add(PREIMAGE_SCAN_MARGIN_MICROS);
            let mut steps = 0usize;
            while cur_us < end_us {
                steps += 1;
                if steps > 32 {
                    return None;
                }
                let mut probe = None;
                spark_tz.offset_secs_at_utc_ticks_with_span(
                    cur_us,
                    TimeUnit::Microsecond,
                    &mut probe,
                );
                let sp = probe?;
                if sp.end_utc_micros_inclusive >= end_us {
                    break;
                }
                let Some(next_us) = sp.end_utc_micros_inclusive.checked_add(1) else {
                    break;
                };
                if let Some(t_trans) = utc_micros_i128_to_ticks(i128::from(next_us), unit)
                    && let Some(t_prev) = t_trans.checked_sub(1)
                {
                    let f_prev = trunc(t_prev, &mut span)?;
                    let f_curr = trunc(t_trans, &mut span)?;
                    if f_prev > f_curr {
                        return None;
                    }
                    for (t, ft) in [(t_prev, f_prev), (t_trans, f_curr)] {
                        if (t < lo && ft >= lo)
                            || (lo <= t && t < hi && ft != lo)
                            || (t >= hi && ft < hi)
                        {
                            return None;
                        }
                    }
                }
                cur_us = next_us;
            }
        }
    }

    Some((lo, hi))
}

/// Spark-compatible `date_trunc(part, ts)` and `trunc(date, part)` (with `(part, date)` arg order).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateTrunc {
    timezone: Option<PinnedTimeZone>,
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
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.timezone = PinnedTimeZone::from_opt(timezone);
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_ref().map(PinnedTimeZone::as_str)
    }
}

/// Preserves all Arrow `Timestamp(unit, tz)` units (including `TimeUnit::Nanosecond` and input
/// `tz.clone()`), `Date32`, and `Date64`.
fn canonical_trunc_data_type(dt: &DataType) -> Option<DataType> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Timestamp(unit, tz) => Some(DataType::Timestamp(*unit, tz.clone())),
        DataType::Date32 => Some(DataType::Date32),
        DataType::Date64 => Some(DataType::Date64),
        DataType::Null => Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("UTC")),
        )),
        _ => None,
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
            return invoke_lifted_columnar(value, args.number_rows, |arr| match arr.data_type() {
                DataType::Null => Ok(new_null_array(&out_dt, arr.len())),
                DataType::Date32 if !is_valid_for_date(level) => {
                    Ok(new_null_array(&out_dt, arr.len()))
                }
                DataType::Date32 => {
                    let a = arr
                        .as_primitive_opt::<Date32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                    let out: Date32Array = a.try_unary(|d| trunc_d32(d, level))?;
                    Ok(Arc::new(out))
                }
                DataType::Date64 if !is_valid_for_date(level) => {
                    Ok(new_null_array(&out_dt, arr.len()))
                }
                DataType::Date64 => {
                    let a = arr
                        .as_primitive_opt::<Date64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                    let out: Date64Array = a.try_unary(|ms| trunc_d64(ms, level))?;
                    Ok(Arc::new(out))
                }
                DataType::Timestamp(_, tz_opt) => {
                    let (spark_tz, out_tz): (SparkTimeZone, Option<Arc<str>>) = if tz_opt.is_some()
                    {
                        (
                            resolve_pinned_tz(self.timezone.as_ref(), &args.config_options)?,
                            tz_opt.clone(),
                        )
                    } else {
                        (SparkTimeZone::UTC, None)
                    };
                    let span = Cell::new(None::<UtcSpan>);
                    with_timestamp_array!(arr, |T, typed| {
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
                                    v.checked_sub(v.rem_euclid(MICROS_PER_SECOND)).ok_or_else(
                                        || {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        },
                                    )
                                })?,
                                TruncLevel::Minute => typed.try_unary(|v| {
                                    v.checked_sub(v.rem_euclid(MICROS_PER_MINUTE)).ok_or_else(
                                        || {
                                            exec_datafusion_err!(
                                                "[DATETIME_OVERFLOW] Timestamp {v} out of range in date_trunc"
                                            )
                                        },
                                    )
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
                    })
                }
                other => exec_err!("date_trunc unsupported input type: {other}"),
            });
        }

        let is_scalar_val = matches!(value, ColumnarValue::Scalar(_));
        let val_rows = if is_scalar_val { 1 } else { args.number_rows };
        let part_acc = StringArgAccessor::try_from_columnar(part_arg, args.number_rows)?;
        let arr = unpack_array_if_encoded(&value.to_array(val_rows)?)?;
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
                        resolve_pinned_tz(self.timezone.as_ref(), &args.config_options)?,
                        tz_opt.clone(),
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

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [Expr::Literal(part_sv, _), value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let Some(level) = scalar_str_ref(part_sv)
            .ok()
            .flatten()
            .and_then(parse_trunc_level)
        else {
            return Ok(PreimageResult::None);
        };
        let Expr::Literal(lit_sv, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };

        match info.get_data_type(value_expr)? {
            DataType::Date32 => {
                if !is_valid_for_date(level) {
                    return Ok(PreimageResult::None);
                }
                let ScalarValue::Date32(Some(lo_d)) = lit_sv else {
                    return Ok(PreimageResult::None);
                };
                if trunc_date_days(i64::from(*lo_d), level) != Some(i64::from(*lo_d)) {
                    return Ok(PreimageResult::None);
                }
                let Some(hi_d) = next_trunc_date_days(i64::from(*lo_d), level)
                    .and_then(|d| i32::try_from(d).ok())
                else {
                    return Ok(PreimageResult::None);
                };
                if *lo_d >= hi_d {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(*lo_d)),
                        ScalarValue::Date32(Some(hi_d)),
                    )?),
                })
            }
            DataType::Date64 => {
                if !is_valid_for_date(level) {
                    return Ok(PreimageResult::None);
                }
                let ScalarValue::Date64(Some(lo_ms)) = lit_sv else {
                    return Ok(PreimageResult::None);
                };
                if lo_ms.rem_euclid(MILLIS_PER_DAY) != 0 {
                    return Ok(PreimageResult::None);
                }
                let lo_days = lo_ms.div_euclid(MILLIS_PER_DAY);
                if trunc_date_days(lo_days, level) != Some(lo_days) {
                    return Ok(PreimageResult::None);
                }
                let Some(hi_ms) = next_trunc_date_days(lo_days, level)
                    .and_then(|d| d.checked_mul(MILLIS_PER_DAY))
                else {
                    return Ok(PreimageResult::None);
                };
                if *lo_ms >= hi_ms {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date64(Some(*lo_ms)),
                        ScalarValue::Date64(Some(hi_ms)),
                    )?),
                })
            }
            DataType::Timestamp(unit, tz_opt) => {
                let (lo, lit_unit, lit_tz) = match lit_sv {
                    ScalarValue::TimestampSecond(Some(v), tz) => (*v, TimeUnit::Second, tz),
                    ScalarValue::TimestampMillisecond(Some(v), tz) => {
                        (*v, TimeUnit::Millisecond, tz)
                    }
                    ScalarValue::TimestampMicrosecond(Some(v), tz) => {
                        (*v, TimeUnit::Microsecond, tz)
                    }
                    ScalarValue::TimestampNanosecond(Some(v), tz) => (*v, TimeUnit::Nanosecond, tz),
                    _ => return Ok(PreimageResult::None),
                };
                if lit_unit != unit || lit_tz.is_some() != tz_opt.is_some() {
                    return Ok(PreimageResult::None);
                }
                let spark_tz = if tz_opt.is_some() {
                    resolve_pinned_tz(self.timezone.as_ref(), info.config_options())?
                } else {
                    SparkTimeZone::UTC
                };
                let Some((lo, hi)) = timestamp_preimage_bounds(lo, unit, level, &spark_tz) else {
                    return Ok(PreimageResult::None);
                };
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        make_timestamp_scalar(lo, unit, tz_opt.clone()),
                        make_timestamp_scalar(hi, unit, tz_opt),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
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
                .timezone
                .as_ref()
                .and_then(PinnedTimeZone::parsed)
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
