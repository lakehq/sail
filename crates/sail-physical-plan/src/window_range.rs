// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/windows/window_agg_exec.rs
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/windows/bounded_window_agg_exec.rs
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/window_expr.rs
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/standard.rs
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/aggregate.rs
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/sliding_aggregate.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

//! Spark-compatible physical execution operator for temporal (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`,
//! `Date32`, `Date64`) `RANGE` window frames with finite offset bounds across all Spark time zones
//! (including IANA DST transitions, sub-minute fixed offsets, OpenJDK `SystemV/*DT` zones, and
//! wide proleptic Gregorian years).

use std::cmp::Ordering;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::compute::{concat, concat_batches, filter as arrow_filter};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::{evaluate_partition_ranges, transpose};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::window::window_expr::AggregateWindowExpr;
use datafusion::physical_expr::window::{
    PlainAggregateWindowExpr, SlidingAggregateWindowExpr, StandardWindowExpr, WindowExpr,
};
use datafusion::physical_expr::{
    OrderingRequirements, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr,
};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::EmptyRecordBatchStream;
use datafusion::physical_plan::windows::WindowAggExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, InputDistributionRequirements,
    PlanProperties, RecordBatchStream,
};
use datafusion_common::{
    Result, ScalarValue, Statistics, exec_datafusion_err, exec_err, internal_datafusion_err,
    internal_err,
};
use datafusion_expr::{WindowFrame, WindowFrameBound, WindowFrameUnits};
use futures::{Stream, StreamExt, ready};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, MILLIS_PER_SECOND, NANOS_PER_DAY, NANOS_PER_MICRO,
    NANOS_PER_SECOND, add_months_civil, civil_from_days_i128, civil_from_days_wide,
    civil_to_micros_i128, date32_add_days, date32_add_months, days_from_civil_i128,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;
use sail_function::scalar::datetime::timestamp_range_order::TimestampRangeOrder;

/// Returns `true` when `expr` is a [`TimestampRangeOrder`] physical marker expression.
pub fn is_timestamp_range_order_physical_expr(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<ScalarFunctionExpr>()
        .is_some_and(|f| f.fun().inner().is::<TimestampRangeOrder>())
}

fn bound_has_finite_offset(bound: &WindowFrameBound) -> bool {
    match bound {
        WindowFrameBound::Preceding(sv) | WindowFrameBound::Following(sv) => !sv.is_null(),
        WindowFrameBound::CurrentRow => false,
    }
}

/// Returns `true` when `frame` is a `RANGE` window frame with at least one finite offset bound.
pub fn frame_has_finite_range_offset(frame: &WindowFrame) -> bool {
    frame.units == WindowFrameUnits::Range
        && (bound_has_finite_offset(&frame.start_bound)
            || bound_has_finite_offset(&frame.end_bound))
}

/// Returns `true` when `window_expr` requires [`SparkTimestampRangeWindowExec`] (either via a
/// [`TimestampRangeOrder`] marker on `order_by()[0].expr` or a finite-offset `RANGE` frame over a
/// temporal `ORDER BY` expression).
pub fn window_exprs_need_timestamp_range_exec(
    window_expr: &[Arc<dyn WindowExpr>],
    input: &Arc<dyn ExecutionPlan>,
) -> bool {
    let input_schema = input.schema();
    window_expr.iter().any(|w| {
        let Some(first_sort) = w.order_by().first() else {
            return false;
        };
        if is_timestamp_range_order_physical_expr(&first_sort.expr) {
            return true;
        }
        frame_has_finite_range_offset(w.get_window_frame())
            && first_sort
                .expr
                .data_type(&input_schema)
                .ok()
                .is_some_and(|dt| {
                    matches!(
                        unwrap_dictionary_and_ree(&dt),
                        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64
                    )
                })
    })
}

fn extract_range_order_timezone(
    expr: &Arc<dyn PhysicalExpr>,
    fallback_tz: SparkTimeZone,
) -> Result<Option<SparkTimeZone>> {
    if let Some(sfe) = expr.downcast_ref::<ScalarFunctionExpr>()
        && let Some(marker) = sfe.fun().inner().downcast_ref::<TimestampRangeOrder>()
    {
        return match marker.timezone() {
            Some(tz_id) => SparkTimeZone::parse(tz_id)
                .map(Some)
                .map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(None),
        };
    }
    Ok(Some(fallback_tz))
}

#[inline]
fn datetime_overflow_err() -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "[DATETIME_OVERFLOW] Datetime operation overflow in RANGE window frame; long overflow."
    )
}

/// Signed calendar/physical interval offset `(months, days, nanos)` widened before negation so
/// `i32::MIN` and `i64::MIN` bounds never overflow during sign flipping.
#[derive(Clone, Copy, Debug)]
struct SignedRangeDelta {
    months: i64,
    days: i64,
    nanos: i128,
}

fn extract_signed_range_delta(bound: &ScalarValue, sign: i128) -> Result<SignedRangeDelta> {
    let sign_i64 = sign as i64;
    match bound {
        ScalarValue::IntervalYearMonth(Some(m)) => Ok(SignedRangeDelta {
            months: i64::from(*m) * sign_i64,
            days: 0,
            nanos: 0,
        }),
        ScalarValue::IntervalMonthDayNano(Some(mdn)) => Ok(SignedRangeDelta {
            months: i64::from(mdn.months) * sign_i64,
            days: i64::from(mdn.days) * sign_i64,
            nanos: i128::from(mdn.nanoseconds) * sign,
        }),
        ScalarValue::IntervalDayTime(Some(dt)) => {
            let signed_days = i128::from(dt.days) * sign;
            let signed_ms = i128::from(dt.milliseconds) * sign;
            let extra_days = signed_ms / i128::from(MILLIS_PER_DAY);
            let rem_ms = signed_ms % i128::from(MILLIS_PER_DAY);
            let days =
                i64::try_from(signed_days + extra_days).map_err(|_| datetime_overflow_err())?;
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_ms * 1_000_000,
            })
        }
        ScalarValue::DurationSecond(Some(s)) => {
            let total_secs = i128::from(*s) * sign;
            let days_i128 = total_secs / 86_400;
            let rem_secs = total_secs % 86_400;
            let days = i64::try_from(days_i128).map_err(|_| datetime_overflow_err())?;
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_secs * i128::from(NANOS_PER_SECOND),
            })
        }
        ScalarValue::DurationMillisecond(Some(ms)) => {
            let total_ms = i128::from(*ms) * sign;
            let days = (total_ms / i128::from(MILLIS_PER_DAY)) as i64;
            let rem_ms = total_ms % i128::from(MILLIS_PER_DAY);
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_ms * 1_000_000,
            })
        }
        ScalarValue::DurationMicrosecond(Some(us)) => {
            let total_us = i128::from(*us) * sign;
            let days = (total_us / i128::from(MICROS_PER_DAY)) as i64;
            let rem_us = total_us % i128::from(MICROS_PER_DAY);
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_us * i128::from(NANOS_PER_MICRO),
            })
        }
        ScalarValue::DurationNanosecond(Some(ns)) => {
            let total_ns = i128::from(*ns) * sign;
            let total_us = total_ns / 1_000;
            let sub_micro_ns = total_ns % 1_000;
            let days = (total_us / i128::from(MICROS_PER_DAY)) as i64;
            let rem_us = total_us % i128::from(MICROS_PER_DAY);
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_us * i128::from(NANOS_PER_MICRO) + sub_micro_ns,
            })
        }
        ScalarValue::Int32(Some(d)) => Ok(SignedRangeDelta {
            months: 0,
            days: i64::from(*d) * sign_i64,
            nanos: 0,
        }),
        other => exec_err!(
            "Unsupported RANGE window frame offset scalar in SparkTimestampRangeWindowExec: {other:?}"
        ),
    }
}

/// Converts `i128` local microseconds across the full wide Arrow `Timestamp(Second)` domain
/// (`±292B` years) to `i128` UTC microseconds without narrowing through `i64` milliseconds.
///
/// Outside `i64` microseconds (`|year| > 290,000`), proleptic Gregorian 400-year era folding
/// (`146,097` days = `20,871 * 7` days) shifts `year` into `2400..=2799` (post-2099) or
/// `1200..=1599` (pre-1800) while preserving leap-year parity, `(month, day, time)`, March-1
/// weekday, spring-forward gap resolution, and `preferred_offset` overlap disambiguation.
fn wide_local_to_utc_micros_i128(
    eff_tz: &SparkTimeZone,
    year: i64,
    local_micros: i128,
    preferred_offset: Option<i32>,
) -> Option<i128> {
    if i64::try_from(local_micros).is_ok() {
        return eff_tz
            .local_to_utc_micros_i128_with_options(local_micros, preferred_offset, false)
            .map(i128::from);
    }
    let anchor_year: i128 = if year >= 2100 { 2400 } else { 1200 };
    let delta_eras = (i128::from(year) - anchor_year).div_euclid(400);
    let delta_micros = delta_eras.checked_mul(146_097 * i128::from(MICROS_PER_DAY))?;
    let rep_local_micros = local_micros.checked_sub(delta_micros)?;
    let rep_utc_us =
        eff_tz.local_to_utc_micros_i128_with_options(rep_local_micros, preferred_offset, false)?;
    i128::from(rep_utc_us).checked_add(delta_micros)
}

fn add_timestamp_delta_ticks(
    eff_tz: &SparkTimeZone,
    ticks: i64,
    unit: TimeUnit,
    delta: SignedRangeDelta,
) -> Result<i64> {
    if let Ok(months_i32) = i32::try_from(delta.months)
        && matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond)
    {
        return eff_tz
            .add_interval_ticks(ticks, unit, months_i32, delta.days, delta.nanos)
            .ok_or_else(datetime_overflow_err);
    }
    if let Ok(months_i32) = i32::try_from(delta.months)
        && delta.months == 0
        && delta.days == 0
    {
        return eff_tz
            .add_interval_ticks(ticks, unit, months_i32, 0, delta.nanos)
            .ok_or_else(datetime_overflow_err);
    }

    // Wide `i128` calendar + timezone path covering both `delta.months == -(i32::MIN as i64)`
    // (`2_147_483_648`) and wide `Timestamp(Second | Millisecond)` up to `±292B` years.
    let (mut civil, mut prev_offset_secs) = eff_tz
        .utc_to_local_civil_and_offset(ticks, unit)
        .map_err(|_| datetime_overflow_err())?;
    if delta.months != 0 {
        let (my, mm, md) = add_months_civil(civil.year, civil.month, civil.day, delta.months)
            .ok_or_else(datetime_overflow_err)?;
        if delta.days != 0 {
            let mid_micros_of_sec = civil.nanosecond / 1_000;
            let mid_sub_micro_ns = civil.nanosecond % 1_000;
            if let Some(mid_local_micros) = civil_to_micros_i128(
                my,
                mm,
                md,
                civil.hour,
                civil.minute,
                civil.second,
                mid_micros_of_sec,
            ) && let Some(mid_utc_micros) =
                wide_local_to_utc_micros_i128(eff_tz, my, mid_local_micros, Some(prev_offset_secs))
                && let Ok(mid_utc_i64) = i64::try_from(mid_utc_micros)
                && let Ok((mut mid_civil, mid_offset_secs)) =
                    eff_tz.utc_to_local_civil_and_offset(mid_utc_i64, TimeUnit::Microsecond)
            {
                mid_civil.nanosecond =
                    mid_civil.nanosecond - (mid_civil.nanosecond % 1_000) + mid_sub_micro_ns;
                civil = mid_civil;
                prev_offset_secs = mid_offset_secs;
            } else {
                civil.year = my;
                civil.month = mm;
                civil.day = md;
            }
        } else {
            civil.year = my;
            civil.month = mm;
            civil.day = md;
        }
    }
    let (ny, nm, nd) = if delta.days != 0 {
        let base_days = days_from_civil_i128(civil.year, civil.month, civil.day)
            .and_then(|d| d.checked_add(i128::from(delta.days)))
            .ok_or_else(datetime_overflow_err)?;
        civil_from_days_i128(base_days).ok_or_else(datetime_overflow_err)?
    } else {
        (civil.year, civil.month, civil.day)
    };
    let micros_of_sec = civil.nanosecond / 1_000;
    let sub_micro_ns = i128::from(civil.nanosecond % 1_000);
    let new_local_micros = civil_to_micros_i128(
        ny,
        nm,
        nd,
        civil.hour,
        civil.minute,
        civil.second,
        micros_of_sec,
    )
    .ok_or_else(datetime_overflow_err)?;
    let utc_us = match unit {
        TimeUnit::Second | TimeUnit::Millisecond => {
            wide_local_to_utc_micros_i128(eff_tz, ny, new_local_micros, Some(prev_offset_secs))
                .ok_or_else(datetime_overflow_err)?
        }
        TimeUnit::Microsecond | TimeUnit::Nanosecond => eff_tz
            .local_to_utc_micros_i128_with_options(new_local_micros, Some(prev_offset_secs), false)
            .map(i128::from)
            .ok_or_else(datetime_overflow_err)?,
    };
    let new_utc_nanos = utc_us
        .checked_mul(i128::from(NANOS_PER_MICRO))
        .and_then(|ns| ns.checked_add(sub_micro_ns))
        .ok_or_else(datetime_overflow_err)?;
    let total_nanos = new_utc_nanos
        .checked_add(delta.nanos)
        .ok_or_else(datetime_overflow_err)?;
    let scaled = match unit {
        TimeUnit::Second => total_nanos.div_euclid(i128::from(NANOS_PER_SECOND)),
        TimeUnit::Millisecond => {
            total_nanos.div_euclid(i128::from(NANOS_PER_SECOND / MILLIS_PER_SECOND))
        }
        TimeUnit::Microsecond => total_nanos.div_euclid(i128::from(NANOS_PER_MICRO)),
        TimeUnit::Nanosecond => total_nanos,
    };
    i64::try_from(scaled).map_err(|_| datetime_overflow_err())
}

fn add_date32_delta(days: i32, delta: SignedRangeDelta) -> Result<i32> {
    let mut d = days;
    if delta.months != 0 {
        d = date32_add_months(d, delta.months).ok_or_else(datetime_overflow_err)?;
    }
    let extra_days = i64::try_from(delta.nanos / i128::from(NANOS_PER_DAY))
        .map_err(|_| datetime_overflow_err())?;
    let total_days = delta
        .days
        .checked_add(extra_days)
        .ok_or_else(datetime_overflow_err)?;
    if total_days != 0 {
        d = date32_add_days(d, total_days).ok_or_else(datetime_overflow_err)?;
    }
    Ok(d)
}

fn add_date64_delta(ms: i64, delta: SignedRangeDelta) -> Result<i64> {
    let base_days = ms.div_euclid(MILLIS_PER_DAY);
    let sub_day_ms = ms.rem_euclid(MILLIS_PER_DAY);
    let days_after_months = if delta.months != 0 {
        let (y, m, d) = civil_from_days_wide(base_days).ok_or_else(datetime_overflow_err)?;
        let (ny, nm, nd) =
            add_months_civil(y, m, d, delta.months).ok_or_else(datetime_overflow_err)?;
        days_from_civil_i128(ny, nm, nd).ok_or_else(datetime_overflow_err)?
    } else {
        i128::from(base_days)
    };
    let delta_ms = i128::from(delta.days)
        .checked_mul(i128::from(MILLIS_PER_DAY))
        .and_then(|d| d.checked_add(delta.nanos / 1_000_000))
        .ok_or_else(datetime_overflow_err)?;
    let total_ms = days_after_months
        .checked_mul(i128::from(MILLIS_PER_DAY))
        .and_then(|d| d.checked_add(i128::from(sub_day_ms)))
        .and_then(|d| d.checked_add(delta_ms))
        .ok_or_else(datetime_overflow_err)?;
    i64::try_from(total_ms).map_err(|_| datetime_overflow_err())
}

#[derive(Clone, Copy)]
enum CompiledBound {
    Unbounded,
    CurrentRow,
    Offset(SignedRangeDelta),
}

fn compile_start_bound(bound: &WindowFrameBound, is_descending: bool) -> Result<CompiledBound> {
    match bound {
        WindowFrameBound::Preceding(v) if v.is_null() => Ok(CompiledBound::Unbounded),
        WindowFrameBound::Following(v) if v.is_null() => {
            internal_err!("RANGE window frame start cannot be UNBOUNDED FOLLOWING")
        }
        WindowFrameBound::CurrentRow => Ok(CompiledBound::CurrentRow),
        WindowFrameBound::Preceding(v) => {
            let sign = if is_descending { 1 } else { -1 };
            Ok(CompiledBound::Offset(extract_signed_range_delta(v, sign)?))
        }
        WindowFrameBound::Following(v) => {
            let sign = if is_descending { -1 } else { 1 };
            Ok(CompiledBound::Offset(extract_signed_range_delta(v, sign)?))
        }
    }
}

fn compile_end_bound(bound: &WindowFrameBound, is_descending: bool) -> Result<CompiledBound> {
    match bound {
        WindowFrameBound::Following(v) if v.is_null() => Ok(CompiledBound::Unbounded),
        WindowFrameBound::Preceding(v) if v.is_null() => {
            internal_err!("RANGE window frame end cannot be UNBOUNDED PRECEDING")
        }
        WindowFrameBound::CurrentRow => Ok(CompiledBound::CurrentRow),
        WindowFrameBound::Preceding(v) => {
            let sign = if is_descending { 1 } else { -1 };
            Ok(CompiledBound::Offset(extract_signed_range_delta(v, sign)?))
        }
        WindowFrameBound::Following(v) => {
            let sign = if is_descending { -1 } else { 1 };
            Ok(CompiledBound::Offset(extract_signed_range_delta(v, sign)?))
        }
    }
}

/// Hint-narrowed partition-point finder over a sorted `non_null` slice where `pred` is
/// monotonically `true, ..., true, false, ..., false`.
///
/// Costs $O(1)$ comparisons when the bound stays stationary or advances by a small step, uses
/// exponential galloping + `partition_point` ($O(\log \Delta)$) on large jumps, and falls back to
/// `partition_point` over `..hint - 1` ($O(\log \text{hint})$) whenever calendar month-end
/// clamping or a DST transition makes the shifted target move backward relative to `hint`.
#[inline]
fn find_partition_point_with_hint<T: Copy>(
    non_null: &[T],
    hint: usize,
    pred: impl Fn(T) -> bool,
) -> usize {
    if let Some(prev_idx) = hint.checked_sub(1)
        && let Some(&prev_val) = non_null.get(prev_idx)
        && !pred(prev_val)
    {
        return non_null
            .get(..prev_idx)
            .map_or(0, |prefix| prefix.partition_point(|&v| pred(v)));
    }
    let Some(&cur_val) = non_null.get(hint) else {
        return non_null.len();
    };
    if !pred(cur_val) {
        return hint;
    }
    let mut low_true = hint;
    let mut step = 1usize;
    loop {
        let probe = low_true.saturating_add(step);
        let Some(&probe_val) = non_null.get(probe) else {
            let search_start = low_true + 1;
            return search_start
                + non_null
                    .get(search_start..)
                    .map_or(0, |tail| tail.partition_point(|&v| pred(v)));
        };
        if !pred(probe_val) {
            let search_start = low_true + 1;
            return search_start
                + non_null
                    .get(search_start..probe)
                    .map_or(0, |mid| mid.partition_point(|&v| pred(v)));
        }
        low_true = probe;
        step = step.saturating_mul(2);
    }
}

fn compute_temporal_ranges<T: Copy + Ord>(
    values: &[T],
    order_array: &dyn Array,
    is_descending: bool,
    nulls_first: bool,
    start_bound: CompiledBound,
    end_bound: CompiledBound,
    mut apply_delta: impl FnMut(T, SignedRangeDelta) -> Result<T>,
) -> Result<Vec<Range<usize>>> {
    let n = values.len();
    let null_count = order_array.null_count();
    let (null_range, non_null_range) = if null_count == 0 {
        (0..0, 0..n)
    } else if null_count >= n {
        (0..n, 0..0)
    } else if nulls_first {
        (0..null_count, null_count..n)
    } else {
        ((n - null_count)..n, 0..(n - null_count))
    };

    let non_null_slice = values
        .get(non_null_range.clone())
        .ok_or_else(|| internal_datafusion_err!("RANGE window non-null slice out of bounds"))?;
    let lo = non_null_range.start;
    let mut start_hint = 0usize;
    let mut end_hint = 0usize;
    let mut ranges = Vec::with_capacity(n);

    for idx in 0..n {
        if order_array.is_null(idx) {
            let cur_start = match start_bound {
                CompiledBound::Unbounded => 0,
                CompiledBound::CurrentRow | CompiledBound::Offset(_) => null_range.start,
            };
            let cur_end = match end_bound {
                CompiledBound::Unbounded => n,
                CompiledBound::CurrentRow | CompiledBound::Offset(_) => null_range.end,
            };
            ranges.push(cur_start.min(cur_end)..cur_end);
            continue;
        }

        let cur_val = *values.get(idx).ok_or_else(|| {
            internal_datafusion_err!("RANGE window row index {idx} out of bounds ({n})")
        })?;

        let cur_start = match start_bound {
            CompiledBound::Unbounded => 0,
            CompiledBound::CurrentRow => {
                start_hint = find_partition_point_with_hint(non_null_slice, start_hint, |cand| {
                    if is_descending {
                        cand > cur_val
                    } else {
                        cand < cur_val
                    }
                });
                lo + start_hint
            }
            CompiledBound::Offset(delta) => {
                let target = apply_delta(cur_val, delta)?;
                start_hint = find_partition_point_with_hint(non_null_slice, start_hint, |cand| {
                    if is_descending {
                        cand > target
                    } else {
                        cand < target
                    }
                });
                lo + start_hint
            }
        };

        let cur_end = match end_bound {
            CompiledBound::Unbounded => n,
            CompiledBound::CurrentRow => {
                end_hint = find_partition_point_with_hint(non_null_slice, end_hint, |cand| {
                    if is_descending {
                        cand >= cur_val
                    } else {
                        cand <= cur_val
                    }
                });
                lo + end_hint
            }
            CompiledBound::Offset(delta) => {
                let target = apply_delta(cur_val, delta)?;
                end_hint = find_partition_point_with_hint(non_null_slice, end_hint, |cand| {
                    if is_descending {
                        cand >= target
                    } else {
                        cand <= target
                    }
                });
                lo + end_hint
            }
        };

        ranges.push(cur_start.min(cur_end)..cur_end);
    }

    Ok(ranges)
}

fn calculate_temporal_range_frames(
    window_expr: &Arc<dyn WindowExpr>,
    partition_batch: &RecordBatch,
    frame: &WindowFrame,
    fallback_tz: SparkTimeZone,
) -> Result<Option<Vec<Range<usize>>>> {
    let [order_sort] = window_expr.order_by() else {
        return Ok(None);
    };
    let tz_from_marker = extract_range_order_timezone(&order_sort.expr, fallback_tz)?;
    let sort_col = order_sort.evaluate_to_sort_column(partition_batch)?;
    let leaf_dt = unwrap_dictionary_and_ree(sort_col.values.data_type()).clone();
    let order_array = if &leaf_dt != sort_col.values.data_type() {
        datafusion::arrow::compute::cast(sort_col.values.as_ref(), &leaf_dt)?
    } else {
        Arc::clone(&sort_col.values)
    };

    let is_descending = order_sort.options.descending;
    let nulls_first = order_sort.options.nulls_first;
    let start_bound = compile_start_bound(&frame.start_bound, is_descending)?;
    let end_bound = compile_end_bound(&frame.end_bound, is_descending)?;

    match &leaf_dt {
        DataType::Timestamp(unit, tz_opt) => {
            let eff_tz = if tz_opt.is_some() {
                tz_from_marker.unwrap_or(fallback_tz)
            } else {
                SparkTimeZone::FixedOffset(0)
            };
            let values: &[i64] = match unit {
                TimeUnit::Second => order_array
                    .as_primitive_opt::<TimestampSecondType>()
                    .ok_or_else(|| internal_datafusion_err!("expected Timestamp(Second) array"))?
                    .values(),
                TimeUnit::Millisecond => order_array
                    .as_primitive_opt::<TimestampMillisecondType>()
                    .ok_or_else(|| {
                        internal_datafusion_err!("expected Timestamp(Millisecond) array")
                    })?
                    .values(),
                TimeUnit::Microsecond => order_array
                    .as_primitive_opt::<TimestampMicrosecondType>()
                    .ok_or_else(|| {
                        internal_datafusion_err!("expected Timestamp(Microsecond) array")
                    })?
                    .values(),
                TimeUnit::Nanosecond => order_array
                    .as_primitive_opt::<TimestampNanosecondType>()
                    .ok_or_else(|| {
                        internal_datafusion_err!("expected Timestamp(Nanosecond) array")
                    })?
                    .values(),
            };
            compute_temporal_ranges(
                values,
                order_array.as_ref(),
                is_descending,
                nulls_first,
                start_bound,
                end_bound,
                |v, delta| add_timestamp_delta_ticks(&eff_tz, v, *unit, delta),
            )
            .map(Some)
        }
        DataType::Date32 => {
            let arr = order_array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| internal_datafusion_err!("expected Date32 array"))?;
            compute_temporal_ranges(
                arr.values(),
                order_array.as_ref(),
                is_descending,
                nulls_first,
                start_bound,
                end_bound,
                add_date32_delta,
            )
            .map(Some)
        }
        DataType::Date64 => {
            let arr = order_array
                .as_primitive_opt::<Date64Type>()
                .ok_or_else(|| internal_datafusion_err!("expected Date64 array"))?;
            compute_temporal_ranges(
                arr.values(),
                order_array.as_ref(),
                is_descending,
                nulls_first,
                start_bound,
                end_bound,
                add_date64_delta,
            )
            .map(Some)
        }
        _ => Ok(None),
    }
}

fn slice_and_filter_values(
    values: &[ArrayRef],
    filter_mask: Option<&BooleanArray>,
    start: usize,
    len: usize,
) -> Result<Vec<ArrayRef>> {
    match filter_mask {
        None => Ok(values.iter().map(|v| v.slice(start, len)).collect()),
        Some(mask) => {
            let slice_mask = mask.slice(start, len);
            values
                .iter()
                .map(|v| {
                    let sliced = v.slice(start, len);
                    Ok(arrow_filter(sliced.as_ref(), &slice_mask)?)
                })
                .collect()
        }
    }
}

fn evaluate_aggregate_over_ranges(
    aggregate: &AggregateFunctionExpr,
    values: &[ArrayRef],
    ranges: &[Range<usize>],
    filter_mask: Option<&BooleanArray>,
) -> Result<ArrayRef> {
    let n = ranges.len();
    let default_val = || aggregate.default_value(aggregate.field().data_type());
    let is_expanding = ranges.iter().all(|r| r.start == 0)
        && ranges
            .windows(2)
            .all(|w| matches!(w, [a, b] if a.end <= b.end));

    let mut results = Vec::with_capacity(n);
    let mut last_eval: Option<(Range<usize>, ScalarValue)> = None;

    if is_expanding {
        let mut accumulator = aggregate.create_accumulator()?;
        let mut last_end = 0usize;
        for cur_range in ranges {
            if cur_range.start == cur_range.end {
                results.push(default_val()?);
                continue;
            }
            if let Some((prev_r, prev_v)) = &last_eval
                && prev_r == cur_range
            {
                results.push(prev_v.clone());
                continue;
            }
            if cur_range.end > last_end {
                let len = cur_range.end - last_end;
                let slice = slice_and_filter_values(values, filter_mask, last_end, len)?;
                accumulator.update_batch(&slice)?;
                last_end = cur_range.end;
            }
            let val = accumulator.evaluate()?;
            last_eval = Some((cur_range.clone(), val.clone()));
            results.push(val);
        }
        return ScalarValue::iter_to_array(results);
    }

    if let Ok(mut accumulator) = aggregate.create_sliding_accumulator()
        && accumulator.supports_retract_batch()
    {
        let mut last_range = 0..0;
        for cur_range in ranges {
            if cur_range.start == cur_range.end {
                if last_range.end > last_range.start {
                    let retract_len = last_range.end - last_range.start;
                    let retract = slice_and_filter_values(
                        values,
                        filter_mask,
                        last_range.start,
                        retract_len,
                    )?;
                    accumulator.retract_batch(&retract)?;
                }
                last_range = 0..0;
                last_eval = None;
                results.push(default_val()?);
                continue;
            }
            if let Some((prev_r, prev_v)) = &last_eval
                && prev_r == cur_range
            {
                results.push(prev_v.clone());
                continue;
            }

            if last_range.start == last_range.end {
                let update_len = cur_range.end - cur_range.start;
                let update =
                    slice_and_filter_values(values, filter_mask, cur_range.start, update_len)?;
                accumulator.update_batch(&update)?;
            } else if cur_range.start >= last_range.end || cur_range.end <= last_range.start {
                // Disjoint jump forward or backward: retract old active frame, then add new frame.
                let retract_len = last_range.end - last_range.start;
                let retract =
                    slice_and_filter_values(values, filter_mask, last_range.start, retract_len)?;
                accumulator.retract_batch(&retract)?;

                let update_len = cur_range.end - cur_range.start;
                let update =
                    slice_and_filter_values(values, filter_mask, cur_range.start, update_len)?;
                accumulator.update_batch(&update)?;
            } else {
                // Overlapping frames (`cur_range.start < last_range.end` and
                // `last_range.start < cur_range.end`): retract exiting subsets first, then add
                // entering subsets across all 4 directional transitions.
                if cur_range.start.cmp(&last_range.start) == Ordering::Greater {
                    let retract_len = cur_range.start - last_range.start;
                    let retract = slice_and_filter_values(
                        values,
                        filter_mask,
                        last_range.start,
                        retract_len,
                    )?;
                    accumulator.retract_batch(&retract)?;
                }
                if cur_range.end.cmp(&last_range.end) == Ordering::Less {
                    let retract_len = last_range.end - cur_range.end;
                    let retract =
                        slice_and_filter_values(values, filter_mask, cur_range.end, retract_len)?;
                    accumulator.retract_batch(&retract)?;
                }
                if cur_range.start.cmp(&last_range.start) == Ordering::Less {
                    let update_len = last_range.start - cur_range.start;
                    let update =
                        slice_and_filter_values(values, filter_mask, cur_range.start, update_len)?;
                    accumulator.update_batch(&update)?;
                }
                if cur_range.end.cmp(&last_range.end) == Ordering::Greater {
                    let update_len = cur_range.end - last_range.end;
                    let update =
                        slice_and_filter_values(values, filter_mask, last_range.end, update_len)?;
                    accumulator.update_batch(&update)?;
                }
            }

            let val = accumulator.evaluate()?;
            last_range = cur_range.clone();
            last_eval = Some((cur_range.clone(), val.clone()));
            results.push(val);
        }
        return ScalarValue::iter_to_array(results);
    }

    // Fallback for non-retractable aggregates (`collect_list`, `collect_set`, `median`,
    // `percentile_cont`, `approx_percentile`, `count(distinct ...)`, `skewness`, `kurtosis`,
    // `try_sum`, PySpark aggregate UDFs): evaluate a fresh accumulator per distinct peer range.
    for cur_range in ranges {
        if cur_range.start == cur_range.end {
            results.push(default_val()?);
            continue;
        }
        if let Some((prev_r, prev_v)) = &last_eval
            && prev_r == cur_range
        {
            results.push(prev_v.clone());
            continue;
        }
        let mut acc = aggregate.create_accumulator()?;
        let len = cur_range.end - cur_range.start;
        let slice = slice_and_filter_values(values, filter_mask, cur_range.start, len)?;
        acc.update_batch(&slice)?;
        let val = acc.evaluate()?;
        last_eval = Some((cur_range.clone(), val.clone()));
        results.push(val);
    }
    ScalarValue::iter_to_array(results)
}

fn extract_aggregate_and_filter(
    window_expr: &Arc<dyn WindowExpr>,
) -> Option<(&AggregateFunctionExpr, Option<&Arc<dyn PhysicalExpr>>)> {
    if let Some(plain) = window_expr
        .as_any()
        .downcast_ref::<PlainAggregateWindowExpr>()
    {
        return Some((plain.get_aggregate_expr(), plain.filter_expr()));
    }
    if let Some(sliding) = window_expr
        .as_any()
        .downcast_ref::<SlidingAggregateWindowExpr>()
    {
        return Some((sliding.get_aggregate_expr(), sliding.filter_expr()));
    }
    None
}

fn evaluate_single_window_expr(
    window_expr: &Arc<dyn WindowExpr>,
    partition_batch: &RecordBatch,
    fallback_tz: SparkTimeZone,
) -> Result<ArrayRef> {
    let frame = window_expr.get_window_frame();
    if !frame_has_finite_range_offset(frame) {
        return window_expr.evaluate(partition_batch);
    }
    let Some(ranges) =
        calculate_temporal_range_frames(window_expr, partition_batch, frame, fallback_tz)?
    else {
        return window_expr.evaluate(partition_batch);
    };

    if let Some(std_expr) = window_expr.as_any().downcast_ref::<StandardWindowExpr>() {
        let mut evaluator = std_expr.get_standard_func_expr().create_evaluator()?;
        if evaluator.uses_window_frame() {
            let mut values = std_expr.evaluate_args(partition_batch)?;
            let order_bys = std_expr
                .order_by_columns(partition_batch)?
                .into_iter()
                .map(|s| s.values);
            values.extend(order_bys);
            return evaluator.evaluate_ranges(&values, &ranges);
        }
        return std_expr.evaluate(partition_batch);
    }

    if let Some((aggregate, filter_expr)) = extract_aggregate_and_filter(window_expr) {
        let values = window_expr.evaluate_args(partition_batch)?;
        let filter_mask_arr = match filter_expr {
            Some(expr) => Some(
                expr.evaluate(partition_batch)?
                    .into_array(partition_batch.num_rows())?,
            ),
            None => None,
        };
        let filter_mask = match filter_mask_arr.as_deref() {
            Some(arr) => Some(arr.as_boolean_opt().ok_or_else(|| {
                internal_datafusion_err!(
                    "Expected BooleanArray for window aggregate FILTER predicate, got {:?}",
                    arr.data_type()
                )
            })?),
            None => None,
        };
        return evaluate_aggregate_over_ranges(aggregate, &values, &ranges, filter_mask);
    }

    window_expr.evaluate(partition_batch)
}

/// Physical execution plan for temporal `RANGE` window frames with finite offset bounds.
#[derive(Debug, Clone)]
pub struct SparkTimestampRangeWindowExec {
    inner: Arc<WindowAggExec>,
    can_repartition: bool,
    metrics: ExecutionPlanMetricsSet,
}

impl SparkTimestampRangeWindowExec {
    pub fn try_new(
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: Arc<dyn ExecutionPlan>,
        can_repartition: bool,
    ) -> Result<Self> {
        let inner = WindowAggExec::try_new(window_expr, input, can_repartition)?;
        Ok(Self {
            inner: Arc::new(inner),
            can_repartition,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn inner(&self) -> &Arc<WindowAggExec> {
        &self.inner
    }

    pub fn can_repartition(&self) -> bool {
        self.can_repartition
    }

    pub fn window_expr(&self) -> &[Arc<dyn WindowExpr>] {
        self.inner.window_expr()
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        self.inner.input()
    }

    pub fn partition_keys(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.inner.partition_keys()
    }

    pub fn partition_by_sort_keys(&self) -> Result<Vec<PhysicalSortExpr>> {
        self.inner.partition_by_sort_keys()
    }
}

impl DisplayAs for SparkTimestampRangeWindowExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "SparkTimestampRangeWindowExec: ")?;
                let g: Vec<String> = self
                    .window_expr()
                    .iter()
                    .map(|e| {
                        format!(
                            "{}: {:?}, frame: {:?}",
                            e.name(),
                            e.field(),
                            e.get_window_frame()
                        )
                    })
                    .collect();
                write!(f, "wdw=[{}]", g.join(", "))?;
            }
            DisplayFormatType::TreeRender => {
                let g: Vec<String> = self
                    .window_expr()
                    .iter()
                    .map(|e| e.name().to_string())
                    .collect();
                writeln!(f, "select_list={}", g.join(", "))?;
            }
        }
        Ok(())
    }
}

impl ExecutionPlan for SparkTimestampRangeWindowExec {
    fn name(&self) -> &'static str {
        "SparkTimestampRangeWindowExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inner.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let tn = self.inner.apply_expressions(f)?;
        if tn == TreeNodeRecursion::Stop {
            return Ok(TreeNodeRecursion::Stop);
        }
        for w in self.window_expr() {
            if let Some((_, Some(filter))) = extract_aggregate_and_filter(w)
                && f(filter)? == TreeNodeRecursion::Stop
            {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.inner.maintains_input_order()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.inner.benefits_from_input_partitioning()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.inner.required_input_ordering()
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.inner.input_distribution_requirements()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [child]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|v: Vec<_>| {
            internal_datafusion_err!(
                "SparkTimestampRangeWindowExec requires 1 child, got {}",
                v.len()
            )
        })?;
        Ok(Arc::new(Self::try_new(
            self.inner.window_expr().to_vec(),
            child,
            self.can_repartition,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let fallback_tz = session_spark_time_zone(context.session_config().options());
        let input = self.inner.input().execute(partition, context)?;
        let stream = Box::pin(SparkTimestampRangeWindowStream::new(
            self.inner.schema(),
            self.inner.window_expr().to_vec(),
            input,
            BaselineMetrics::new(&self.metrics, partition),
            self.inner.partition_by_sort_keys()?,
            fallback_tz,
        )?);
        Ok(stream)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner().with_output_rows_skew())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.inner.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.inner.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.inner.cardinality_effect()
    }
}

struct SparkTimestampRangeWindowStream {
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    batches: Vec<RecordBatch>,
    finished: bool,
    window_expr: Vec<Arc<dyn WindowExpr>>,
    partition_by_sort_keys: Vec<PhysicalSortExpr>,
    baseline_metrics: BaselineMetrics,
    fallback_tz: SparkTimeZone,
}

impl SparkTimestampRangeWindowStream {
    fn new(
        schema: SchemaRef,
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: SendableRecordBatchStream,
        baseline_metrics: BaselineMetrics,
        partition_by_sort_keys: Vec<PhysicalSortExpr>,
        fallback_tz: SparkTimeZone,
    ) -> Result<Self> {
        let expected_partition_cols = window_expr.first().map_or(0, |w| w.partition_by().len());
        if partition_by_sort_keys.len() != expected_partition_cols {
            return internal_err!(
                "All partition by columns should have an ordering: expected {expected_partition_cols}, got {}",
                partition_by_sort_keys.len()
            );
        }
        Ok(Self {
            schema,
            input,
            batches: Vec::new(),
            finished: false,
            window_expr,
            partition_by_sort_keys,
            baseline_metrics,
            fallback_tz,
        })
    }

    fn compute_aggregates(&self) -> Result<Option<RecordBatch>> {
        let _timer = self.baseline_metrics.elapsed_compute().timer();

        let batch = concat_batches(&self.input.schema(), &self.batches)?;
        if batch.num_rows() == 0 {
            return Ok(None);
        }

        let partition_by_sort_columns = self
            .partition_by_sort_keys
            .iter()
            .map(|k| k.evaluate_to_sort_column(&batch))
            .collect::<Result<Vec<_>>>()?;
        let partition_points =
            evaluate_partition_ranges(batch.num_rows(), &partition_by_sort_columns)?;

        let mut partition_results = Vec::with_capacity(partition_points.len());
        for partition_point in partition_points {
            let length = partition_point.end - partition_point.start;
            let partition_slice = batch.slice(partition_point.start, length);
            let cols = self
                .window_expr
                .iter()
                .map(|expr| evaluate_single_window_expr(expr, &partition_slice, self.fallback_tz))
                .collect::<Result<Vec<_>>>()?;
            partition_results.push(cols);
        }

        let columns = transpose(partition_results)
            .iter()
            .map(|elems| concat(&elems.iter().map(|x| x.as_ref()).collect::<Vec<_>>()))
            .collect::<Result<Vec<ArrayRef>, ArrowError>>()?;

        let mut batch_columns = batch.columns().to_vec();
        batch_columns.extend_from_slice(&columns);
        Ok(Some(RecordBatch::try_new(
            Arc::clone(&self.schema),
            batch_columns,
        )?))
    }

    fn poll_next_inner(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<RecordBatch>>> {
        if self.finished {
            return Poll::Ready(None);
        }

        loop {
            return Poll::Ready(Some(match ready!(self.input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => {
                    self.batches.push(batch);
                    continue;
                }
                Some(Err(e)) => {
                    self.finished = true;
                    Err(e)
                }
                None => {
                    let input_schema = self.input.schema();
                    self.input = Box::pin(EmptyRecordBatchStream::new(input_schema));
                    self.finished = true;
                    let Some(result) = self.compute_aggregates()? else {
                        return Poll::Ready(None);
                    };
                    Ok(result)
                }
            }));
        }
    }
}

impl Stream for SparkTimestampRangeWindowStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let poll = self.poll_next_inner(cx);
        self.baseline_metrics.record_poll(poll)
    }
}

impl RecordBatchStream for SparkTimestampRangeWindowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
