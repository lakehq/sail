// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/windows/window_agg_exec.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/standard.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/aggregate.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-expr/src/window/sliding_aggregate.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/expr/src/window_state.rs

//! Spark-compatible physical execution operator for temporal (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`,
//! `Date32`, `Date64`) `RANGE` window frames with finite offset bounds across all Spark time zones
//! (including IANA DST transitions, sub-minute fixed offsets, OpenJDK `SystemV/*DT` zones, and
//! wide proleptic Gregorian years).

use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::{concat, concat_batches};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::{evaluate_partition_ranges, transpose};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::window::{
    PlainAggregateWindowExpr, SlidingAggregateWindowExpr, StandardWindowExpr, WindowExpr,
};
use datafusion::physical_expr::{
    OrderingRequirements, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr,
};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::EmptyRecordBatchStream;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, InputDistributionRequirements, PlanProperties,
    RecordBatchStream,
};
use datafusion_common::{
    Result, ScalarValue, Statistics, exec_datafusion_err, exec_err, internal_datafusion_err,
    internal_err,
};
use datafusion_expr::{ScalarUDF, WindowFrame, WindowFrameBound, WindowFrameUnits};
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

/// Traces `expr` directly or through CSE-hoisted `Column` references across pass-through unary
/// operators (`SortExec`, chained window operators, `RepartitionExec`, etc.) into a child
/// `ProjectionExec` to recover a [`TimestampRangeOrder`] marker's optional pinned timezone.
pub fn resolve_range_order_marker_through_plan(
    expr: &Arc<dyn PhysicalExpr>,
    input: &Arc<dyn ExecutionPlan>,
) -> Option<Option<Arc<str>>> {
    if let Some(sfe) = expr.downcast_ref::<ScalarFunctionExpr>()
        && let Some(marker) = sfe.fun().inner().downcast_ref::<TimestampRangeOrder>()
    {
        return Some(marker.timezone_arc().cloned());
    }
    let col = expr.downcast_ref::<Column>()?;
    let col_idx = col.index();
    if let Some(proj) = input.downcast_ref::<ProjectionExec>() {
        let proj_expr = proj.expr().get(col_idx)?;
        return resolve_range_order_marker_through_plan(&proj_expr.expr, proj.input());
    }
    if let Some(w) = input.downcast_ref::<WindowAggExec>() {
        if col_idx < w.input().schema().fields().len() {
            return resolve_range_order_marker_through_plan(expr, w.input());
        }
        return None;
    }
    if let Some(w) = input.downcast_ref::<BoundedWindowAggExec>() {
        if col_idx < w.input().schema().fields().len() {
            return resolve_range_order_marker_through_plan(expr, w.input());
        }
        return None;
    }
    if let Some(w) = input.downcast_ref::<SparkTimestampRangeWindowExec>() {
        if col_idx < w.input().schema().fields().len() {
            return w
                .hoisted_timezone
                .clone()
                .or_else(|| resolve_range_order_marker_through_plan(expr, w.input()));
        }
        return None;
    }
    if let [child] = input.children().as_slice() {
        let in_schema = input.schema();
        let ch_schema = child.schema();
        if in_schema.fields().len() == ch_schema.fields().len()
            && let (Some(in_f), Some(ch_f)) = (
                in_schema.fields().get(col_idx),
                ch_schema.fields().get(col_idx),
            )
            && in_f.name() == ch_f.name()
            && in_f.data_type() == ch_f.data_type()
        {
            return resolve_range_order_marker_through_plan(expr, child);
        }
    }
    None
}

fn resolve_window_exprs_range_order_timezone(
    window_expr: &[Arc<dyn WindowExpr>],
    input: &Arc<dyn ExecutionPlan>,
) -> Option<Option<Arc<str>>> {
    window_expr.iter().find_map(|w| {
        let first_sort = w.order_by().first()?;
        resolve_range_order_marker_through_plan(&first_sort.expr, input)
    })
}

/// Returns `true` when any [`WindowExpr`] in `window_expr` carries a [`TimestampRangeOrder`]
/// marker in `order_by()[0].expr`.
pub fn window_exprs_have_timestamp_range_order(window_expr: &[Arc<dyn WindowExpr>]) -> bool {
    window_expr.iter().any(|w| {
        w.order_by()
            .first()
            .is_some_and(|s| is_timestamp_range_order_physical_expr(&s.expr))
    })
}

/// Returns `true` when `window_expr` requires [`SparkTimestampRangeWindowExec`] (either via a
/// direct or CSE-hoisted [`TimestampRangeOrder`] marker, or a finite-offset `RANGE` frame over a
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
        if resolve_range_order_marker_through_plan(&first_sort.expr, input).is_some() {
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
    hoisted_timezone: Option<&Option<Arc<str>>>,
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
    if let Some(tz_opt) = hoisted_timezone {
        return match tz_opt.as_deref() {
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

fn add_timestamp_delta_ticks(
    eff_tz: &SparkTimeZone,
    ticks: i64,
    unit: TimeUnit,
    delta: SignedRangeDelta,
) -> Result<i64> {
    if let Ok(months_i32) = i32::try_from(delta.months) {
        return eff_tz
            .add_interval_ticks(ticks, unit, months_i32, delta.days, delta.nanos)
            .ok_or_else(datetime_overflow_err);
    }

    // Fallback when `delta.months == -(i32::MIN as i64) == 2_147_483_648` (only reachable on
    // wide `Timestamp(Second | Millisecond)` without overflowing `i64`).
    let (civil, prev_offset_secs) = eff_tz
        .utc_to_local_civil_and_offset(ticks, unit)
        .map_err(|_| datetime_overflow_err())?;
    let (ny0, nm0, nd0) = add_months_civil(civil.year, civil.month, civil.day, delta.months)
        .ok_or_else(datetime_overflow_err)?;
    let base_days = days_from_civil_i128(ny0, nm0, nd0)
        .and_then(|d| d.checked_add(i128::from(delta.days)))
        .ok_or_else(datetime_overflow_err)?;
    let (ny, nm, nd) = civil_from_days_i128(base_days).ok_or_else(datetime_overflow_err)?;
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
    let new_utc_nanos = match unit {
        TimeUnit::Second | TimeUnit::Millisecond if i64::try_from(new_local_micros).is_err() => {
            let local_ms = i64::try_from(new_local_micros.div_euclid(1_000))
                .map_err(|_| datetime_overflow_err())?;
            let utc_ms = eff_tz
                .local_to_utc_ticks(local_ms, TimeUnit::Millisecond)
                .ok_or_else(datetime_overflow_err)?;
            i128::from(utc_ms) * 1_000_000 + sub_micro_ns
        }
        _ => {
            let utc_us = eff_tz
                .local_to_utc_micros_i128_with_options(
                    new_local_micros,
                    Some(prev_offset_secs),
                    false,
                )
                .ok_or_else(datetime_overflow_err)?;
            i128::from(utc_us) * i128::from(NANOS_PER_MICRO) + sub_micro_ns
        }
    };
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

fn compute_monotone_ranges<T: Copy + Ord>(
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

    let mut non_null_start_cursor = non_null_range.start;
    let mut non_null_end_cursor = non_null_range.start;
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
                while non_null_start_cursor < non_null_range.end {
                    let Some(&cand) = values.get(non_null_start_cursor) else {
                        break;
                    };
                    let before = if is_descending {
                        cand > cur_val
                    } else {
                        cand < cur_val
                    };
                    if before {
                        non_null_start_cursor += 1;
                    } else {
                        break;
                    }
                }
                non_null_start_cursor
            }
            CompiledBound::Offset(delta) => {
                let target = apply_delta(cur_val, delta)?;
                while non_null_start_cursor < non_null_range.end {
                    let Some(&cand) = values.get(non_null_start_cursor) else {
                        break;
                    };
                    let before = if is_descending {
                        cand > target
                    } else {
                        cand < target
                    };
                    if before {
                        non_null_start_cursor += 1;
                    } else {
                        break;
                    }
                }
                non_null_start_cursor
            }
        };

        let cur_end = match end_bound {
            CompiledBound::Unbounded => n,
            CompiledBound::CurrentRow => {
                while non_null_end_cursor < non_null_range.end {
                    let Some(&cand) = values.get(non_null_end_cursor) else {
                        break;
                    };
                    let within = if is_descending {
                        cand >= cur_val
                    } else {
                        cand <= cur_val
                    };
                    if within {
                        non_null_end_cursor += 1;
                    } else {
                        break;
                    }
                }
                non_null_end_cursor
            }
            CompiledBound::Offset(delta) => {
                let target = apply_delta(cur_val, delta)?;
                while non_null_end_cursor < non_null_range.end {
                    let Some(&cand) = values.get(non_null_end_cursor) else {
                        break;
                    };
                    let within = if is_descending {
                        cand >= target
                    } else {
                        cand <= target
                    };
                    if within {
                        non_null_end_cursor += 1;
                    } else {
                        break;
                    }
                }
                non_null_end_cursor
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
    hoisted_timezone: Option<&Option<Arc<str>>>,
    fallback_tz: SparkTimeZone,
) -> Result<Option<Vec<Range<usize>>>> {
    let [order_sort] = window_expr.order_by() else {
        return Ok(None);
    };
    let tz_from_marker =
        extract_range_order_timezone(&order_sort.expr, hoisted_timezone, fallback_tz)?;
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
            compute_monotone_ranges(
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
            compute_monotone_ranges(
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
            compute_monotone_ranges(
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

fn evaluate_aggregate_over_ranges(
    aggregate: &AggregateFunctionExpr,
    values: &[ArrayRef],
    ranges: &[Range<usize>],
) -> Result<ArrayRef> {
    let n = ranges.len();
    let default_val = || aggregate.default_value(aggregate.field().data_type());
    let is_expanding = ranges.iter().all(|r| r.start == 0);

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
                let slice: Vec<ArrayRef> = values.iter().map(|v| v.slice(last_end, len)).collect();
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
                let retract_len = last_range.end - last_range.start;
                if retract_len > 0 {
                    let retract: Vec<ArrayRef> = values
                        .iter()
                        .map(|v| v.slice(last_range.start, retract_len))
                        .collect();
                    accumulator.retract_batch(&retract)?;
                }
                last_range = cur_range.clone();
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

            if cur_range.start >= last_range.end {
                // Disjoint jump: retract old active frame without touching skipped gap rows.
                let retract_len = last_range.end - last_range.start;
                if retract_len > 0 {
                    let retract: Vec<ArrayRef> = values
                        .iter()
                        .map(|v| v.slice(last_range.start, retract_len))
                        .collect();
                    accumulator.retract_batch(&retract)?;
                }
                let update_len = cur_range.end - cur_range.start;
                if update_len > 0 {
                    let update: Vec<ArrayRef> = values
                        .iter()
                        .map(|v| v.slice(cur_range.start, update_len))
                        .collect();
                    accumulator.update_batch(&update)?;
                }
            } else {
                // Overlapping window: retract exiting prefix first, then add entering suffix.
                let retract_len = cur_range.start - last_range.start;
                if retract_len > 0 {
                    let retract: Vec<ArrayRef> = values
                        .iter()
                        .map(|v| v.slice(last_range.start, retract_len))
                        .collect();
                    accumulator.retract_batch(&retract)?;
                }
                let update_len = cur_range.end - last_range.end;
                if update_len > 0 {
                    let update: Vec<ArrayRef> = values
                        .iter()
                        .map(|v| v.slice(last_range.end, update_len))
                        .collect();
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
        let slice: Vec<ArrayRef> = values
            .iter()
            .map(|v| v.slice(cur_range.start, len))
            .collect();
        acc.update_batch(&slice)?;
        let val = acc.evaluate()?;
        last_eval = Some((cur_range.clone(), val.clone()));
        results.push(val);
    }
    ScalarValue::iter_to_array(results)
}

fn evaluate_single_window_expr(
    window_expr: &Arc<dyn WindowExpr>,
    partition_batch: &RecordBatch,
    hoisted_timezone: Option<&Option<Arc<str>>>,
    fallback_tz: SparkTimeZone,
) -> Result<ArrayRef> {
    let frame = window_expr.get_window_frame();
    if !frame_has_finite_range_offset(frame) {
        return window_expr.evaluate(partition_batch);
    }
    let Some(ranges) = calculate_temporal_range_frames(
        window_expr,
        partition_batch,
        frame,
        hoisted_timezone,
        fallback_tz,
    )?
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

    let aggregate = window_expr
        .as_any()
        .downcast_ref::<PlainAggregateWindowExpr>()
        .map(PlainAggregateWindowExpr::get_aggregate_expr)
        .or_else(|| {
            window_expr
                .as_any()
                .downcast_ref::<SlidingAggregateWindowExpr>()
                .map(SlidingAggregateWindowExpr::get_aggregate_expr)
        });

    if let Some(aggregate) = aggregate {
        let values = window_expr.evaluate_args(partition_batch)?;
        return evaluate_aggregate_over_ranges(aggregate, &values, &ranges);
    }

    window_expr.evaluate(partition_batch)
}

fn rebuild_window_expr_with_marker(
    window_expr: &Arc<dyn WindowExpr>,
    tz_opt: &Option<Arc<str>>,
    input_schema: &SchemaRef,
) -> Result<Arc<dyn WindowExpr>> {
    let Some(first_sort) = window_expr.order_by().first() else {
        return Ok(Arc::clone(window_expr));
    };
    if is_timestamp_range_order_physical_expr(&first_sort.expr) {
        return Ok(Arc::clone(window_expr));
    }
    let wrapped_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(TimestampRangeOrder::new(tz_opt.clone()))),
        vec![Arc::clone(&first_sort.expr)],
        input_schema.as_ref(),
        Arc::new(ConfigOptions::default()),
    )?);
    let mut new_order_by = window_expr.order_by().to_vec();
    if let Some(slot) = new_order_by.first_mut() {
        slot.expr = wrapped_expr;
    }
    if let Some(std_expr) = window_expr.as_any().downcast_ref::<StandardWindowExpr>() {
        return Ok(Arc::new(StandardWindowExpr::new(
            Arc::clone(std_expr.get_standard_func_expr()),
            std_expr.partition_by(),
            &new_order_by,
            Arc::clone(std_expr.get_window_frame()),
        )));
    }
    if let Some(plain) = window_expr
        .as_any()
        .downcast_ref::<PlainAggregateWindowExpr>()
    {
        return Ok(Arc::new(PlainAggregateWindowExpr::new(
            Arc::new(plain.get_aggregate_expr().clone()),
            plain.partition_by(),
            &new_order_by,
            Arc::clone(plain.get_window_frame()),
            None,
        )));
    }
    if let Some(sliding) = window_expr
        .as_any()
        .downcast_ref::<SlidingAggregateWindowExpr>()
    {
        return Ok(Arc::new(SlidingAggregateWindowExpr::new(
            Arc::new(sliding.get_aggregate_expr().clone()),
            sliding.partition_by(),
            &new_order_by,
            Arc::clone(sliding.get_window_frame()),
            None,
        )));
    }
    Ok(Arc::clone(window_expr))
}

/// Physical execution plan for temporal `RANGE` window frames with finite offset bounds.
#[derive(Debug, Clone)]
pub struct SparkTimestampRangeWindowExec {
    inner: Arc<WindowAggExec>,
    can_repartition: bool,
    hoisted_timezone: Option<Option<Arc<str>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl SparkTimestampRangeWindowExec {
    pub fn try_new(
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: Arc<dyn ExecutionPlan>,
        can_repartition: bool,
    ) -> Result<Self> {
        let hoisted_timezone = resolve_window_exprs_range_order_timezone(&window_expr, &input);
        Self::try_new_with_hoisted_timezone(window_expr, input, can_repartition, hoisted_timezone)
    }

    fn try_new_with_hoisted_timezone(
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: Arc<dyn ExecutionPlan>,
        can_repartition: bool,
        hoisted_timezone: Option<Option<Arc<str>>>,
    ) -> Result<Self> {
        let inner = WindowAggExec::try_new(window_expr, input, can_repartition)?;
        Ok(Self {
            inner: Arc::new(inner),
            can_repartition,
            hoisted_timezone,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn from_window_agg(inner: Arc<WindowAggExec>) -> Self {
        let can_repartition = !inner.partition_keys().is_empty();
        let hoisted_timezone =
            resolve_window_exprs_range_order_timezone(inner.window_expr(), inner.input());
        Self {
            inner,
            can_repartition,
            hoisted_timezone,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn inner(&self) -> &Arc<WindowAggExec> {
        &self.inner
    }

    /// Returns a [`WindowAggExec`] for distributed protobuf encoding with [`TimestampRangeOrder`]
    /// re-attached when `CommonSubexprEliminate` hoisted the marker below a shuffle boundary.
    pub fn inner_for_proto(&self) -> Result<Arc<WindowAggExec>> {
        let Some(ref tz_opt) = self.hoisted_timezone else {
            return Ok(Arc::clone(&self.inner));
        };
        if window_exprs_have_timestamp_range_order(self.window_expr()) {
            return Ok(Arc::clone(&self.inner));
        }
        let input_schema = self.input().schema();
        let wrapped = self
            .window_expr()
            .iter()
            .map(|w| rebuild_window_expr_with_marker(w, tz_opt, &input_schema))
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(WindowAggExec::try_new(
            wrapped,
            Arc::clone(self.input()),
            self.can_repartition,
        )?))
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
        self.inner.apply_expressions(f)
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
        let hoisted_timezone =
            resolve_window_exprs_range_order_timezone(self.inner.window_expr(), &child)
                .or_else(|| self.hoisted_timezone.clone());
        Ok(Arc::new(Self::try_new_with_hoisted_timezone(
            self.inner.window_expr().to_vec(),
            child,
            self.can_repartition,
            hoisted_timezone,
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
            self.hoisted_timezone.clone(),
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
    hoisted_timezone: Option<Option<Arc<str>>>,
    fallback_tz: SparkTimeZone,
}

impl SparkTimestampRangeWindowStream {
    fn new(
        schema: SchemaRef,
        window_expr: Vec<Arc<dyn WindowExpr>>,
        input: SendableRecordBatchStream,
        baseline_metrics: BaselineMetrics,
        partition_by_sort_keys: Vec<PhysicalSortExpr>,
        hoisted_timezone: Option<Option<Arc<str>>>,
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
            hoisted_timezone,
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
                .map(|expr| {
                    evaluate_single_window_expr(
                        expr,
                        &partition_slice,
                        self.hoisted_timezone.as_ref(),
                        self.fallback_tz,
                    )
                })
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
