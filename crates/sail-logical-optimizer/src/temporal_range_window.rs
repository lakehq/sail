// SPDX-License-Identifier: Apache-2.0

//! Rewrites window plans in a single pre-/post-`Projection` pass per `LogicalPlan::Window`:
//! 1. Temporal (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`, `Date32`, `Date64`) and encoded
//!    (`Dictionary`, `RunEndEncoded`) `RANGE` window frames are lowered into either:
//!    - zero-copy 4-byte `Int32` day bounds over `CAST(order_expr AS Int32)` for constant-day
//!      `Date32` frames (falling back to `Int64` only for >1B-day offsets), running in streaming
//!      `BoundedWindowAggExec` without `chrono::NaiveDate` overflow or sort-key widening,
//!    - exact unit-matched `Duration(unit)` native bounds for fixed-offset / sub-day
//!      `Timestamp` frames,
//!    - unpacked sort keys for `Dictionary`- or `RunEndEncoded`-encoded `RANGE` `ORDER BY`
//!      columns, or
//!    - schema-free [`SparkTemporalRangeUdwf`] with pre-bound scalar temporal boundary
//!      expressions and a conservative outer `RANGE` lookahead frame so finite-end windows
//!      execute in streaming `BoundedWindowAggExec` with $O(W)$ bounded memory.
//!
//! When an affected window orders by a non-column or cast expression, this pass materializes it
//! in the pre-`Projection` (`__sail_range_order_k`) and rewrites matching `partition_by` and
//! `order_by` keys across all co-located window expressions in the same `LogicalPlan::Window`
//! (never touching `params.args`), followed by at most one post-`Projection` restoring the
//! original window output schema.

use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, IntervalMonthDayNano, TimeUnit};
use datafusion::functions_window::cume_dist::CumeDist;
use datafusion::functions_window::lead_lag::WindowShift;
use datafusion::functions_window::nth_value::NthValue;
use datafusion::functions_window::ntile::Ntile as DfNtile;
use datafusion::functions_window::rank::Rank;
use datafusion::functions_window::row_number::RowNumber;
use datafusion::logical_expr::function::PartitionEvaluatorArgs;
use datafusion::physical_expr::create_physical_expr;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{
    Column, DFSchema, Result, ScalarValue, internal_datafusion_err, internal_err,
};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr::{
    Alias, Case, Cast, NullTreatment, WindowFunction, WindowFunctionParams,
};
use datafusion_expr::logical_plan::{Projection, Window};
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    AggregateUDF, Expr, ExprSchemable, LogicalPlan, ScalarUDF, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition, WindowUDF, lit,
};
use sail_common::datetime::calendar::{
    IntervalDelta, NANOS_PER_DAY, NANOS_PER_SECOND, ticks_per_second,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;
use sail_common_datafusion::udf::{
    PreserveTypeMetadataUdf, maybe_preserve_top_level_type_metadata,
};
use sail_function::aggregate::count_min_sketch::CountMinSketch;
use sail_function::aggregate::hll_sketch::HllSketchAgg;
use sail_function::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, TimestampAddInterval,
};
use sail_function::window::{
    FirstLastValue, Ntile as SailNtile, RangeBoundMode, SparkTemporalRangeUdwf,
    TemporalRangeConfig, TemporalRangeInner, frame_has_finite_range_offset,
    spark_temporal_range_udwf,
};

const RANGE_ORDER_COLUMN_PREFIX: &str = "__sail_range_order_";

/// Maximum possible UTC-offset swing across any two instants in any Spark timezone (`[-18h, +18h]`).
const MAX_TZ_SWING_HOURS: i128 = 36;

/// Safe threshold (`1,073,741,823` days, ~2.94M years) keeping constant-day `Date32` bounds on
/// zero-copy 4-byte `Int32` sort keys without overflowing `i32` across proleptic dates.
const MAX_INT32_DATE_BOUND_DAYS: i64 = (i32::MAX / 2) as i64;

type TzPairCache = Option<(Arc<str>, SparkTimeZone)>;

fn resolve_tz_pair<'a>(
    cache: &'a mut TzPairCache,
    config: &ConfigOptions,
) -> Result<&'a (Arc<str>, SparkTimeZone)> {
    if cache.is_none() {
        let (tz_str, spark_tz, _) = SparkSessionTimeZone::resolve(config)?;
        *cache = Some((Arc::from(tz_str), spark_tz));
    }
    cache
        .as_ref()
        .ok_or_else(|| internal_datafusion_err!("timezone cache missing"))
}

fn peel_window_expr(expr: &Expr) -> Option<&WindowFunction> {
    match expr {
        Expr::WindowFunction(wf) => Some(wf.as_ref()),
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::WindowFunction(wf) => Some(wf.as_ref()),
            _ => None,
        },
        _ => None,
    }
}

fn next_unique_window_col(
    prefix: &str,
    next_idx: &mut usize,
    input_schema: &DFSchema,
    window_schema: &DFSchema,
    pre_projections: &[(Expr, String)],
) -> String {
    loop {
        let candidate = format!("{prefix}{}", *next_idx);
        *next_idx += 1;
        let col = Column::from_name(&candidate);
        if !input_schema.has_column(&col)
            && !window_schema.has_column(&col)
            && !pre_projections.iter().any(|(_, alias)| alias == &candidate)
        {
            return candidate;
        }
    }
}

fn try_bind_sketch_window_udaf(func: &Arc<AggregateUDF>, args: &[Expr]) -> Arc<AggregateUDF> {
    if let Some(udaf) = func.inner().downcast_ref::<CountMinSketch>()
        && let Some(bound) = udaf.try_bind_args(args)
    {
        return Arc::new(AggregateUDF::from(bound));
    }
    if let Some(udaf) = func.inner().downcast_ref::<HllSketchAgg>()
        && let Some(bound) = udaf.try_bind_args(args)
    {
        return Arc::new(AggregateUDF::from(bound));
    }
    Arc::clone(func)
}

/// Rewrites finite-offset temporal `RANGE` window frames (to native integer/duration bounds or
/// [`SparkTemporalRangeUdwf`]) and unpacks encoded `RANGE` sort keys in a single
/// pre-/post-`Projection` pass.
///
/// When `pin_timezone` is `true` (used by `analyze_view_plan` for temporary views), calendar-day
/// `TIMESTAMP_LTZ` frames are always pinned into [`SparkTemporalRangeUdwf`] even if the view's
/// creation timezone is a fixed offset (e.g. `UTC`), so querying the view later under a DST
/// timezone still honors the view's creation timezone.
pub(crate) fn rewrite_temporal_range_windows(
    plan: LogicalPlan,
    config: &ConfigOptions,
    pin_timezone: bool,
) -> Result<LogicalPlan> {
    let mut resolved_tz: TzPairCache = None;
    plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::Window(window) = node else {
            return Ok(Transformed::no(node));
        };
        rewrite_window_node(window, config, pin_timezone, &mut resolved_tz)
    })
    .data()
}

enum TemporalRangeAction {
    KeepNative,
    NormalizeNativeBounds {
        start_bound: WindowFrameBound,
        end_bound: WindowFrameBound,
        cast_order_to: Option<DataType>,
    },
    RewriteToUdwf {
        order_dt: DataType,
        cast_sort_to: Option<DataType>,
    },
}

fn udwf_uses_window_frame(
    udwf: &WindowUDF,
    args: &[Expr],
    input_schema: &DFSchema,
    ignore_nulls: bool,
    config: &ConfigOptions,
) -> Result<bool> {
    let inner = udwf.inner();
    if inner.is::<SparkTemporalRangeUdwf>()
        || inner.is::<RowNumber>()
        || inner.is::<Rank>()
        || inner.is::<CumeDist>()
        || inner.is::<DfNtile>()
        || inner.is::<SailNtile>()
        || inner.is::<WindowShift>()
    {
        return Ok(false);
    }
    if inner.is::<FirstLastValue>() || inner.is::<NthValue>() {
        return Ok(true);
    }
    // Fallback strictly for unknown custom WindowUDFs.
    let mut props = ExecutionProps::new();
    props.mark_start_execution(Arc::new(config.clone()));
    let phys_ctx = PhysicalPlanningContext::default();
    let phys_args = args
        .iter()
        .map(|arg| create_physical_expr(arg, input_schema, &props, &phys_ctx))
        .collect::<Result<Vec<_>>>()?;
    let input_fields = args
        .iter()
        .map(|arg| arg.to_field(input_schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>>>()?;
    let evaluator = udwf.partition_evaluator_factory(PartitionEvaluatorArgs::new(
        &phys_args,
        &input_fields,
        false,
        ignore_nulls,
    ))?;
    Ok(evaluator.uses_window_frame())
}

fn extract_bound_delta(sv: &ScalarValue) -> Option<IntervalDelta> {
    match sv {
        ScalarValue::IntervalYearMonth(Some(m)) => Some(IntervalDelta::new(i64::from(*m), 0, 0)),
        ScalarValue::IntervalDayTime(Some(dt)) => IntervalDelta::from_day_time(*dt, 1),
        ScalarValue::IntervalMonthDayNano(Some(mdn)) => IntervalDelta::from_month_day_nano(*mdn, 1),
        ScalarValue::DurationSecond(Some(v)) => {
            IntervalDelta::from_duration(*v, TimeUnit::Second, 1)
        }
        ScalarValue::DurationMillisecond(Some(v)) => {
            IntervalDelta::from_duration(*v, TimeUnit::Millisecond, 1)
        }
        ScalarValue::DurationMicrosecond(Some(v)) => {
            IntervalDelta::from_duration(*v, TimeUnit::Microsecond, 1)
        }
        ScalarValue::DurationNanosecond(Some(v)) => {
            IntervalDelta::from_duration(*v, TimeUnit::Nanosecond, 1)
        }
        ScalarValue::Int32(Some(d)) => Some(IntervalDelta::new(0, i64::from(*d), 0)),
        ScalarValue::Int64(Some(d)) => Some(IntervalDelta::new(0, *d, 0)),
        _ => None,
    }
}

fn duration_scalar(unit: TimeUnit, ticks: i64) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::DurationSecond(Some(ticks)),
        TimeUnit::Millisecond => ScalarValue::DurationMillisecond(Some(ticks)),
        TimeUnit::Microsecond => ScalarValue::DurationMicrosecond(Some(ticks)),
        TimeUnit::Nanosecond => ScalarValue::DurationNanosecond(Some(ticks)),
    }
}

fn order_tick_nanos(order_dt: &DataType) -> Option<i128> {
    match order_dt {
        DataType::Timestamp(unit, _) => {
            Some(i128::from(NANOS_PER_SECOND / ticks_per_second(*unit)))
        }
        DataType::Date64 => Some(1_000_000),
        _ => None,
    }
}

/// Attempts to convert a single `WindowFrameBound` into a unit-matched `Duration(unit)` bound
/// (quantizing sub-unit fractional offsets with `ceil`/`floor` according to frame side and sort
/// direction, and flipping `Preceding <-> Following` when negative).
/// Returns `None` if the bound requires `SparkTemporalRangeUdwf`.
fn try_normalize_native_bound(
    bound: &WindowFrameBound,
    unit: TimeUnit,
    is_ltz: bool,
    spark_tz: SparkTimeZone,
    pin_timezone: bool,
    is_start: bool,
    is_descending: bool,
) -> Option<WindowFrameBound> {
    match bound {
        WindowFrameBound::CurrentRow => Some(WindowFrameBound::CurrentRow),
        WindowFrameBound::Preceding(v) if v.is_null() => Some(WindowFrameBound::Preceding(
            ScalarValue::try_new_null(&DataType::Duration(unit)).ok()?,
        )),
        WindowFrameBound::Following(v) if v.is_null() => Some(WindowFrameBound::Following(
            ScalarValue::try_new_null(&DataType::Duration(unit)).ok()?,
        )),
        WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) => {
            let delta = extract_bound_delta(v)?;
            if delta.months != 0 {
                return None;
            }
            if is_ltz {
                let is_pure_subday_physical =
                    delta.days == 0 && delta.sub_day_nanos.abs() < i128::from(NANOS_PER_DAY);
                let is_unpinned_fixed_offset =
                    !pin_timezone && spark_tz.fixed_offset_secs().is_some();
                if !is_pure_subday_physical && !is_unpinned_fixed_offset {
                    return None;
                }
            }
            let raw_nanos = i128::from(delta.days)
                .checked_mul(i128::from(NANOS_PER_DAY))?
                .checked_add(delta.sub_day_nanos)?;
            let is_preceding = matches!(bound, WindowFrameBound::Preceding(_));
            let negate = is_preceding ^ is_descending;
            let signed_nanos = if negate {
                raw_nanos.checked_neg()?
            } else {
                raw_nanos
            };
            let tick_ns = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
            let need_ceil = is_start ^ is_descending;
            let signed_ticks = if need_ceil {
                signed_nanos.checked_add(tick_ns - 1)?.div_euclid(tick_ns)
            } else {
                signed_nanos.div_euclid(tick_ns)
            };
            if signed_ticks == 0 {
                return Some(WindowFrameBound::CurrentRow);
            }
            let abs_ticks = i64::try_from(signed_ticks.abs()).ok()?;
            let sv = duration_scalar(unit, abs_ticks);
            let effective_preceding = if is_descending {
                signed_ticks > 0
            } else {
                signed_ticks < 0
            };
            if effective_preceding {
                Some(WindowFrameBound::Preceding(sv))
            } else {
                Some(WindowFrameBound::Following(sv))
            }
        }
    }
}

enum NormalizedDate32Bound {
    UnboundedPreceding,
    UnboundedFollowing,
    CurrentRow,
    PrecedingDays(i64),
    FollowingDays(i64),
}

impl NormalizedDate32Bound {
    fn abs_days(&self) -> i64 {
        match self {
            Self::PrecedingDays(d) | Self::FollowingDays(d) => *d,
            Self::UnboundedPreceding | Self::UnboundedFollowing | Self::CurrentRow => 0,
        }
    }

    fn into_bound(self, use_int32: bool) -> Option<WindowFrameBound> {
        let mk_scalar = |opt_days: Option<i64>| -> Option<ScalarValue> {
            if use_int32 {
                match opt_days {
                    Some(d) => Some(ScalarValue::Int32(Some(i32::try_from(d).ok()?))),
                    None => Some(ScalarValue::Int32(None)),
                }
            } else {
                Some(ScalarValue::Int64(opt_days))
            }
        };
        match self {
            Self::UnboundedPreceding => Some(WindowFrameBound::Preceding(mk_scalar(None)?)),
            Self::UnboundedFollowing => Some(WindowFrameBound::Following(mk_scalar(None)?)),
            Self::CurrentRow => Some(WindowFrameBound::CurrentRow),
            Self::PrecedingDays(0) | Self::FollowingDays(0) => Some(WindowFrameBound::CurrentRow),
            Self::PrecedingDays(d) => Some(WindowFrameBound::Preceding(mk_scalar(Some(d))?)),
            Self::FollowingDays(d) => Some(WindowFrameBound::Following(mk_scalar(Some(d))?)),
        }
    }
}

/// Attempts to convert a single `Date32` `WindowFrameBound` into an integer day-offset bound so
/// constant-day `Date32` `RANGE` windows run in streaming `BoundedWindowAggExec` on zero-copy
/// 4-byte `Int32` sort keys (`CAST(order_expr AS Int32)`) without `chrono::NaiveDate` overflow or
/// `Int64` sort-key widening (falling back to `Int64` only when `abs_days > i32::MAX / 2`).
fn try_parse_native_date32_bound(bound: &WindowFrameBound) -> Option<NormalizedDate32Bound> {
    match bound {
        WindowFrameBound::CurrentRow => Some(NormalizedDate32Bound::CurrentRow),
        WindowFrameBound::Preceding(v) if v.is_null() => {
            Some(NormalizedDate32Bound::UnboundedPreceding)
        }
        WindowFrameBound::Following(v) if v.is_null() => {
            Some(NormalizedDate32Bound::UnboundedFollowing)
        }
        WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) => {
            let delta = extract_bound_delta(v)?;
            if delta.months != 0 || delta.sub_day_nanos % i128::from(NANOS_PER_DAY) != 0 {
                return None;
            }
            let total_days = i128::from(delta.days)
                .checked_add(delta.sub_day_nanos / i128::from(NANOS_PER_DAY))?;
            let abs_days = i64::try_from(total_days.abs()).ok()?;
            i64::from(i32::MAX).checked_add(abs_days)?;
            i64::from(i32::MIN).checked_sub(abs_days)?;
            if abs_days == 0 {
                return Some(NormalizedDate32Bound::CurrentRow);
            }
            let is_preceding = matches!(bound, WindowFrameBound::Preceding(_));
            let flipped = total_days < 0;
            if is_preceding ^ flipped {
                Some(NormalizedDate32Bound::PrecedingDays(abs_days))
            } else {
                Some(NormalizedDate32Bound::FollowingDays(abs_days))
            }
        }
    }
}

fn finalize_native_bounds(
    norm_start: Option<WindowFrameBound>,
    norm_end: Option<WindowFrameBound>,
    order_dt: DataType,
    cast_order_to: Option<DataType>,
    udwf_cast_sort_to: Option<DataType>,
) -> TemporalRangeAction {
    let Some((start_bound, end_bound)) = norm_start.zip(norm_end) else {
        return TemporalRangeAction::RewriteToUdwf {
            order_dt,
            cast_sort_to: udwf_cast_sort_to,
        };
    };
    // Post-flip check: DataFusion's WindowFrameStateRange / SlidingAggregateWindowExpr
    // can underflow or miscompute when start is finite Following or end is finite Preceding.
    if matches!(&start_bound, WindowFrameBound::Following(v) if !v.is_null())
        || matches!(&end_bound, WindowFrameBound::Preceding(v) if !v.is_null())
    {
        return TemporalRangeAction::RewriteToUdwf {
            order_dt,
            cast_sort_to: udwf_cast_sort_to,
        };
    }
    TemporalRangeAction::NormalizeNativeBounds {
        start_bound,
        end_bound,
        cast_order_to,
    }
}

fn classify_window_function(
    wf: &WindowFunction,
    input_schema: &DFSchema,
    config: &ConfigOptions,
    pin_timezone: bool,
    resolved_tz: &mut TzPairCache,
) -> Result<TemporalRangeAction> {
    if wf.params.window_frame.units != WindowFrameUnits::Range || wf.params.order_by.len() != 1 {
        return Ok(TemporalRangeAction::KeepNative);
    }
    let Some(sort) = wf.params.order_by.first() else {
        return Ok(TemporalRangeAction::KeepNative);
    };
    let raw_order_dt = sort.expr.get_type(input_schema)?;
    let order_dt = unwrap_dictionary_and_ree(&raw_order_dt).clone();
    let is_encoded_order = raw_order_dt != order_dt;
    let is_ree_order = matches!(raw_order_dt, DataType::RunEndEncoded(_, _));

    if !frame_has_finite_range_offset(&wf.params.window_frame) {
        if is_ree_order {
            return Ok(TemporalRangeAction::NormalizeNativeBounds {
                start_bound: wf.params.window_frame.start_bound.clone(),
                end_bound: wf.params.window_frame.end_bound.clone(),
                cast_order_to: Some(order_dt),
            });
        }
        return Ok(TemporalRangeAction::KeepNative);
    }

    let ignore_nulls = wf.params.null_treatment == Some(NullTreatment::IgnoreNulls);
    let uses_frame = match &wf.fun {
        WindowFunctionDefinition::AggregateUDF(_) => true,
        WindowFunctionDefinition::WindowUDF(udwf) => {
            udwf_uses_window_frame(udwf, &wf.params.args, input_schema, ignore_nulls, config)?
        }
    };
    if !uses_frame {
        if is_ree_order {
            return Ok(TemporalRangeAction::NormalizeNativeBounds {
                start_bound: WindowFrameBound::Preceding(ScalarValue::try_new_null(&order_dt)?),
                end_bound: WindowFrameBound::CurrentRow,
                cast_order_to: Some(order_dt),
            });
        }
        return Ok(TemporalRangeAction::KeepNative);
    }

    let udwf_cast_sort_to = is_encoded_order.then(|| order_dt.clone());
    let is_descending = !sort.asc;

    match &order_dt {
        DataType::Date64 | DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Ok(TemporalRangeAction::RewriteToUdwf {
                order_dt,
                cast_sort_to: udwf_cast_sort_to,
            })
        }
        DataType::Date32 => {
            let parsed_start = try_parse_native_date32_bound(&wf.params.window_frame.start_bound);
            let parsed_end = try_parse_native_date32_bound(&wf.params.window_frame.end_bound);
            let Some((s, e)) = parsed_start.zip(parsed_end) else {
                return Ok(TemporalRangeAction::RewriteToUdwf {
                    order_dt,
                    cast_sort_to: udwf_cast_sort_to,
                });
            };
            let max_abs_days = s.abs_days().max(e.abs_days());
            if max_abs_days == 0 && !is_encoded_order {
                // Zero-offset `RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING` needs no cast at all.
                return Ok(TemporalRangeAction::NormalizeNativeBounds {
                    start_bound: s.into_bound(true).unwrap_or(WindowFrameBound::CurrentRow),
                    end_bound: e.into_bound(true).unwrap_or(WindowFrameBound::CurrentRow),
                    cast_order_to: None,
                });
            }
            let use_int32 = max_abs_days <= MAX_INT32_DATE_BOUND_DAYS;
            let target_int_dt = if use_int32 {
                DataType::Int32
            } else {
                DataType::Int64
            };
            Ok(finalize_native_bounds(
                s.into_bound(use_int32),
                e.into_bound(use_int32),
                order_dt,
                Some(target_int_dt),
                udwf_cast_sort_to,
            ))
        }
        DataType::Timestamp(
            unit @ (TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond),
            tz,
        ) => {
            let is_ltz = tz.is_some();
            let spark_tz = if is_ltz {
                resolve_tz_pair(resolved_tz, config)?.1
            } else {
                SparkTimeZone::FixedOffset(0)
            };
            let norm_start = try_normalize_native_bound(
                &wf.params.window_frame.start_bound,
                *unit,
                is_ltz,
                spark_tz,
                pin_timezone,
                true,
                is_descending,
            );
            let norm_end = try_normalize_native_bound(
                &wf.params.window_frame.end_bound,
                *unit,
                is_ltz,
                spark_tz,
                pin_timezone,
                false,
                is_descending,
            );
            Ok(finalize_native_bounds(
                norm_start,
                norm_end,
                order_dt,
                udwf_cast_sort_to.clone(),
                udwf_cast_sort_to,
            ))
        }
        _ if is_encoded_order => Ok(TemporalRangeAction::NormalizeNativeBounds {
            start_bound: wf.params.window_frame.start_bound.clone(),
            end_bound: wf.params.window_frame.end_bound.clone(),
            cast_order_to: Some(order_dt),
        }),
        _ => Ok(TemporalRangeAction::KeepNative),
    }
}

/// Builds a conservative outer `WindowFrame` (`RANGE BETWEEN UNBOUNDED PRECEDING AND ...`) typed
/// for `sort_key_dt` so DataFusion plans finite-end [`SparkTemporalRangeUdwf`] expressions inside
/// streaming `BoundedWindowAggExec` while holding back emission until all rows within the true
/// DST/calendar end bound have arrived.
fn build_outer_streaming_window_frame(
    orig_end_bound: &WindowFrameBound,
    order_dt: &DataType,
    sort_key_dt: &DataType,
) -> Result<WindowFrame> {
    let unbounded_start = match sort_key_dt {
        DataType::Timestamp(unit, _) => {
            WindowFrameBound::Preceding(ScalarValue::try_new_null(&DataType::Duration(*unit))?)
        }
        DataType::Date32 | DataType::Date64 => {
            WindowFrameBound::Preceding(ScalarValue::IntervalMonthDayNano(None))
        }
        other => WindowFrameBound::Preceding(ScalarValue::try_new_null(other)?),
    };
    let unbounded_end = || -> Result<WindowFrameBound> {
        Ok(match sort_key_dt {
            DataType::Timestamp(unit, _) => {
                WindowFrameBound::Following(ScalarValue::try_new_null(&DataType::Duration(*unit))?)
            }
            DataType::Date32 | DataType::Date64 => {
                WindowFrameBound::Following(ScalarValue::IntervalMonthDayNano(None))
            }
            other => WindowFrameBound::Following(ScalarValue::try_new_null(other)?),
        })
    };

    let outer_end = match orig_end_bound {
        WindowFrameBound::CurrentRow => WindowFrameBound::CurrentRow,
        WindowFrameBound::Following(v) if v.is_null() => unbounded_end()?,
        WindowFrameBound::Preceding(v) if v.is_null() => {
            return internal_err!("RANGE window frame end cannot be UNBOUNDED PRECEDING");
        }
        WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) => {
            let Some(delta) = extract_bound_delta(v) else {
                return Ok(WindowFrame::new_bounds(
                    WindowFrameUnits::Range,
                    unbounded_start,
                    unbounded_end()?,
                ));
            };
            let is_preceding = matches!(orig_end_bound, WindowFrameBound::Preceding(_));
            let sign: i128 = if is_preceding { -1 } else { 1 };
            let signed_months = i128::from(delta.months) * sign;
            let signed_days = i128::from(delta.days) * sign;
            let signed_nanos = delta.sub_day_nanos * sign;
            let max_month_days = if signed_months >= 0 {
                signed_months.saturating_mul(31)
            } else {
                signed_months.saturating_mul(28)
            };
            let is_ltz = matches!(order_dt, DataType::Timestamp(_, Some(_)));
            let tz_slack_nanos = if is_ltz {
                MAX_TZ_SWING_HOURS * 3_600 * i128::from(NANOS_PER_SECOND)
            } else {
                0
            };
            let total_days = max_month_days.saturating_add(signed_days);
            let Some(max_stream_nanos) = total_days
                .checked_mul(i128::from(NANOS_PER_DAY))
                .and_then(|d_ns| d_ns.checked_add(signed_nanos))
                .and_then(|ns| ns.checked_add(tz_slack_nanos))
            else {
                return Ok(WindowFrame::new_bounds(
                    WindowFrameUnits::Range,
                    unbounded_start,
                    unbounded_end()?,
                ));
            };

            if max_stream_nanos <= 0 {
                WindowFrameBound::CurrentRow
            } else {
                match sort_key_dt {
                    DataType::Timestamp(unit, _) => {
                        let tick_ns = i128::from(NANOS_PER_SECOND / ticks_per_second(*unit));
                        let slack_ticks = max_stream_nanos
                            .saturating_add(tick_ns - 1)
                            .div_euclid(tick_ns);
                        match i64::try_from(slack_ticks) {
                            Ok(t) => WindowFrameBound::Following(duration_scalar(*unit, t)),
                            Err(_) => unbounded_end()?,
                        }
                    }
                    DataType::Date32 | DataType::Date64 => {
                        let day_ns = i128::from(NANOS_PER_DAY);
                        let slack_days = max_stream_nanos
                            .saturating_add(day_ns - 1)
                            .div_euclid(day_ns);
                        match i32::try_from(slack_days) {
                            Ok(d) => {
                                WindowFrameBound::Following(ScalarValue::IntervalMonthDayNano(
                                    Some(IntervalMonthDayNano::new(0, d, 0)),
                                ))
                            }
                            Err(_) => unbounded_end()?,
                        }
                    }
                    DataType::Int32 => {
                        let day_ns = i128::from(NANOS_PER_DAY);
                        let slack_days = max_stream_nanos
                            .saturating_add(day_ns - 1)
                            .div_euclid(day_ns);
                        match i32::try_from(slack_days) {
                            Ok(d) if d <= i32::MAX / 2 => {
                                WindowFrameBound::Following(ScalarValue::Int32(Some(d)))
                            }
                            _ => unbounded_end()?,
                        }
                    }
                    DataType::Int64 => {
                        let day_ns = i128::from(NANOS_PER_DAY);
                        let slack_days = max_stream_nanos
                            .saturating_add(day_ns - 1)
                            .div_euclid(day_ns);
                        match i64::try_from(slack_days) {
                            Ok(d) if i64::from(i32::MAX).checked_add(d).is_some() => {
                                WindowFrameBound::Following(ScalarValue::Int64(Some(d)))
                            }
                            _ => unbounded_end()?,
                        }
                    }
                    _ => unbounded_end()?,
                }
            }
        }
    };

    Ok(WindowFrame::new_bounds(
        WindowFrameUnits::Range,
        unbounded_start,
        outer_end,
    ))
}

fn build_bound_mode_and_expr(
    order_expr: &Expr,
    order_dt: &DataType,
    bound: &WindowFrameBound,
    is_start: bool,
    is_descending: bool,
    session_tz: Option<Arc<str>>,
) -> Result<(RangeBoundMode, Option<Expr>)> {
    match bound {
        WindowFrameBound::Preceding(v) if v.is_null() => {
            if is_start {
                Ok((RangeBoundMode::Unbounded, None))
            } else {
                internal_err!("RANGE window frame end cannot be UNBOUNDED PRECEDING")
            }
        }
        WindowFrameBound::Following(v) if v.is_null() => {
            if is_start {
                internal_err!("RANGE window frame start cannot be UNBOUNDED FOLLOWING")
            } else {
                Ok((RangeBoundMode::Unbounded, None))
            }
        }
        WindowFrameBound::CurrentRow => Ok((RangeBoundMode::CurrentRow, None)),
        WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) => {
            let is_preceding = matches!(bound, WindowFrameBound::Preceding(_));
            let negate = is_preceding ^ is_descending;
            let bound_expr = match order_dt {
                DataType::Date32 => {
                    // For Date32 bounds, normalize sub-day nanoseconds into whole days so the
                    // boundary calculation stays strictly in Date32 space via `DateAddInterval`.
                    let Some(delta) = extract_bound_delta(v) else {
                        return internal_err!("unsupported Date32 RANGE bound offset: {v}");
                    };
                    let extra_days = delta.sub_day_nanos / i128::from(NANOS_PER_DAY);
                    let total_days =
                        i128::from(delta.days)
                            .checked_add(extra_days)
                            .ok_or_else(|| {
                                internal_datafusion_err!("Date32 RANGE bound days overflow")
                            })?;
                    let months = i32::try_from(delta.months).map_err(|_| {
                        internal_datafusion_err!("Date32 RANGE bound months overflow")
                    })?;
                    let days = i32::try_from(total_days).map_err(|_| {
                        internal_datafusion_err!("Date32 RANGE bound days overflow")
                    })?;
                    let offset_lit = ScalarValue::IntervalMonthDayNano(Some(
                        IntervalMonthDayNano::new(months, days, 0),
                    ));
                    ScalarUDF::from(DateAddInterval::new(Arc::from("UTC"), negate, true, false))
                        .call(vec![order_expr.clone(), lit(offset_lit)])
                }
                _ => {
                    let tz_opt = match order_dt {
                        DataType::Timestamp(_, Some(_)) => session_tz,
                        _ => None,
                    };
                    // When `order_dt` has coarse integer ticks (`Second`, `Millisecond`,
                    // `Microsecond`, or `Date64`) and the interval has a fractional sub-tick
                    // remainder, pre-quantize the signed sub-day nanoseconds (`ceil` when
                    // `is_start ^ is_descending`, `floor` otherwise) so integer-tick comparisons
                    // match exact real-valued interval bounds.
                    let (bound_lit, bound_negate) = if let Some(tick_ns) =
                        order_tick_nanos(order_dt)
                        && tick_ns > 1
                        && let Some(delta) = extract_bound_delta(v)
                        && delta.sub_day_nanos.rem_euclid(tick_ns) != 0
                        && let Some(adjusted) = quantize_sub_tick_bound(
                            delta,
                            negate,
                            is_start ^ is_descending,
                            tick_ns,
                        ) {
                        (adjusted, false)
                    } else {
                        (v.clone(), negate)
                    };
                    ScalarUDF::from(TimestampAddInterval::from_parts(false, true, tz_opt))
                        .call(vec![order_expr.clone(), lit(bound_lit), lit(bound_negate)])
                }
            };
            Ok((RangeBoundMode::Expr, Some(bound_expr)))
        }
    }
}

fn quantize_sub_tick_bound(
    delta: IntervalDelta,
    negate: bool,
    need_ceil: bool,
    tick_ns: i128,
) -> Option<ScalarValue> {
    let sign: i128 = if negate { -1 } else { 1 };
    let signed_months = i32::try_from(i128::from(delta.months).checked_mul(sign)?).ok()?;
    let signed_days = i128::from(delta.days).checked_mul(sign)?;
    let signed_sub_ns = delta.sub_day_nanos.checked_mul(sign)?;
    let quantized_ticks = if need_ceil {
        signed_sub_ns.checked_add(tick_ns - 1)?.div_euclid(tick_ns)
    } else {
        signed_sub_ns.div_euclid(tick_ns)
    };
    let quantized_ns = quantized_ticks.checked_mul(tick_ns)?;
    let extra_days = quantized_ns / i128::from(NANOS_PER_DAY);
    let rem_ns = i64::try_from(quantized_ns % i128::from(NANOS_PER_DAY)).ok()?;
    let total_days = i32::try_from(signed_days.checked_add(extra_days)?).ok()?;
    Some(ScalarValue::IntervalMonthDayNano(Some(
        IntervalMonthDayNano::new(signed_months, total_days, rem_ns),
    )))
}

fn normalize_null_range_bound(bound: &mut WindowFrameBound, target_dt: &DataType) -> Result<bool> {
    let null_scalar = ScalarValue::try_new_null(target_dt)?;
    match bound {
        WindowFrameBound::Preceding(v) if v.is_null() && *v != null_scalar => {
            *v = null_scalar;
            Ok(true)
        }
        WindowFrameBound::Following(v) if v.is_null() && *v != null_scalar => {
            *v = null_scalar;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn merge_sort_cast_target(existing: &mut Option<DataType>, incoming: Option<&DataType>) {
    let Some(inc) = incoming else {
        return;
    };
    match existing {
        None => *existing = Some(inc.clone()),
        Some(DataType::Int32) if inc == &DataType::Int64 => *existing = Some(DataType::Int64),
        Some(_) => {}
    }
}

struct OrderKeyRequirement {
    expr: Expr,
    raw_order_dt: DataType,
    sort_cast_to: Option<DataType>,
    udwf_order_dt: Option<DataType>,
}

fn rewrite_window_node(
    window: Window,
    config: &ConfigOptions,
    pin_timezone: bool,
    resolved_tz: &mut TzPairCache,
) -> Result<Transformed<LogicalPlan>> {
    let input_schema = window.input.schema();
    let mut actions = Vec::with_capacity(window.window_expr.len());
    let mut any_temporal_action = false;
    for expr in &window.window_expr {
        let action = match peel_window_expr(expr) {
            Some(wf) => {
                classify_window_function(wf, input_schema, config, pin_timezone, resolved_tz)?
            }
            None => TemporalRangeAction::KeepNative,
        };
        if !matches!(action, TemporalRangeAction::KeepNative) {
            any_temporal_action = true;
        }
        actions.push(action);
    }

    if !any_temporal_action {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }

    // Collect distinct affected order_by[0].expr requirements across all window expressions so
    // sort-key expressions (and Date32 -> Int32/Int64 or Dictionary/REE casts) are materialized
    // once in a single pre-Projection and kept symmetric across every co-located WindowFunction.
    let mut order_reqs: Vec<OrderKeyRequirement> = Vec::new();
    for (expr, action) in window.window_expr.iter().zip(&actions) {
        let (sort_cast, udwf_dt) = match action {
            TemporalRangeAction::KeepNative => continue,
            TemporalRangeAction::NormalizeNativeBounds { cast_order_to, .. } => {
                (cast_order_to.as_ref(), None)
            }
            TemporalRangeAction::RewriteToUdwf {
                order_dt,
                cast_sort_to,
            } => (cast_sort_to.as_ref(), Some(order_dt.clone())),
        };
        let Some(wf) = peel_window_expr(expr) else {
            continue;
        };
        let Some(sort) = wf.params.order_by.first() else {
            continue;
        };
        let raw_order_dt = sort.expr.get_type(input_schema)?;
        if let Some(existing) = order_reqs.iter_mut().find(|r| r.expr == sort.expr) {
            merge_sort_cast_target(&mut existing.sort_cast_to, sort_cast);
            if existing.udwf_order_dt.is_none() {
                existing.udwf_order_dt = udwf_dt;
            }
        } else {
            order_reqs.push(OrderKeyRequirement {
                expr: sort.expr.clone(),
                raw_order_dt,
                sort_cast_to: sort_cast.cloned(),
                udwf_order_dt: udwf_dt,
            });
        }
    }

    let mut pre_projections: Vec<(Expr, String)> = Vec::new();
    let mut order_replacements: Vec<(Expr, String)> = Vec::new();
    let mut cast_order_exprs: Vec<(Expr, DataType)> = Vec::new();
    let mut udwf_order_replacements: Vec<(Expr, String)> = Vec::new();
    let mut next_alias_idx = 0usize;

    for req in order_reqs {
        if let Some(target_dt) = req.sort_cast_to {
            let cast_alias = next_unique_window_col(
                RANGE_ORDER_COLUMN_PREFIX,
                &mut next_alias_idx,
                input_schema,
                &window.schema,
                &pre_projections,
            );
            let cast_expr = Expr::Cast(Cast::new(Box::new(req.expr.clone()), target_dt.clone()));
            pre_projections.push((cast_expr, cast_alias.clone()));
            order_replacements.push((req.expr.clone(), cast_alias.clone()));
            cast_order_exprs.push((req.expr.clone(), target_dt.clone()));

            if let Some(udwf_dt) = req.udwf_order_dt {
                if udwf_dt == target_dt {
                    udwf_order_replacements.push((req.expr, cast_alias));
                } else if req.raw_order_dt != udwf_dt {
                    let udwf_alias = next_unique_window_col(
                        RANGE_ORDER_COLUMN_PREFIX,
                        &mut next_alias_idx,
                        input_schema,
                        &window.schema,
                        &pre_projections,
                    );
                    let unpack_expr = Expr::Cast(Cast::new(Box::new(req.expr.clone()), udwf_dt));
                    pre_projections.push((unpack_expr, udwf_alias.clone()));
                    udwf_order_replacements.push((req.expr, udwf_alias));
                } else if !matches!(req.expr, Expr::Column(_)) {
                    let raw_alias = next_unique_window_col(
                        RANGE_ORDER_COLUMN_PREFIX,
                        &mut next_alias_idx,
                        input_schema,
                        &window.schema,
                        &pre_projections,
                    );
                    pre_projections.push((req.expr.clone(), raw_alias.clone()));
                    udwf_order_replacements.push((req.expr, raw_alias));
                }
            }
        } else if !matches!(req.expr, Expr::Column(_)) {
            let raw_alias = next_unique_window_col(
                RANGE_ORDER_COLUMN_PREFIX,
                &mut next_alias_idx,
                input_schema,
                &window.schema,
                &pre_projections,
            );
            pre_projections.push((req.expr.clone(), raw_alias.clone()));
            order_replacements.push((req.expr.clone(), raw_alias.clone()));
            if req.udwf_order_dt.is_some() {
                udwf_order_replacements.push((req.expr, raw_alias));
            }
        }
    }

    let orig_window_schema = Arc::clone(&window.schema);
    let orig_input_len = input_schema.fields().len();
    let new_input: Arc<LogicalPlan> = if pre_projections.is_empty() {
        window.input
    } else {
        let mut pre_exprs: Vec<Expr> = input_schema
            .iter()
            .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
            .collect();
        for (proj_expr, alias_name) in &pre_projections {
            pre_exprs.push(proj_expr.clone().alias(alias_name));
        }
        Arc::new(LogicalPlan::Projection(Projection::try_new(
            pre_exprs,
            window.input,
        )?))
    };

    let new_input_schema = new_input.schema();
    let mut new_window_exprs = Vec::with_capacity(window.window_expr.len());
    let mut any_modified = !pre_projections.is_empty();
    for (expr, action) in window.window_expr.into_iter().zip(actions) {
        let orig_bare_name =
            (!matches!(&expr, Expr::Alias(_))).then(|| expr.schema_name().to_string());
        let (alias, wf) = match expr {
            Expr::Alias(alias) => match *alias.expr {
                Expr::WindowFunction(wf) => {
                    (Some((alias.relation, alias.name, alias.metadata)), wf)
                }
                inner => {
                    new_window_exprs.push(Expr::Alias(Alias {
                        expr: Box::new(inner),
                        relation: alias.relation,
                        name: alias.name,
                        metadata: alias.metadata,
                    }));
                    continue;
                }
            },
            Expr::WindowFunction(wf) => (None, wf),
            other => {
                new_window_exprs.push(other);
                continue;
            }
        };

        let mut wf = *wf;
        let mut modified = false;
        let orig_order0 = wf.params.order_by.first().map(|s| s.expr.clone());

        // Replace any materialized order_expr in BOTH partition_by AND order_by across ALL
        // window_exprs in this LogicalPlan::Window, NEVER touching params.args.
        if !order_replacements.is_empty() {
            for part_expr in &mut wf.params.partition_by {
                if let Some((_, alias_name)) =
                    order_replacements.iter().find(|(e, _)| e == part_expr)
                {
                    *part_expr = Expr::Column(Column::from_name(alias_name));
                    modified = true;
                }
            }
            for sort in &mut wf.params.order_by {
                if let Some((_, alias_name)) =
                    order_replacements.iter().find(|(e, _)| e == &sort.expr)
                {
                    sort.expr = Expr::Column(Column::from_name(alias_name));
                    modified = true;
                }
            }
        }

        match action {
            TemporalRangeAction::KeepNative => {
                if !wf.params.order_by.is_empty()
                    && wf.params.window_frame.units == WindowFrameUnits::Range
                    && let Some((_, target_dt)) = orig_order0
                        .as_ref()
                        .and_then(|e| cast_order_exprs.iter().find(|(ce, _)| ce == e))
                {
                    if frame_has_finite_range_offset(&wf.params.window_frame) {
                        // A `KeepNative` window with a finite RANGE offset does not use its
                        // window frame (e.g. `row_number`/`rank`/`lag`), so reset the frame to
                        // keep bound types consistent with the cast sort key.
                        wf.params.window_frame = WindowFrame::new(Some(false));
                        modified = true;
                    } else {
                        modified |= normalize_null_range_bound(
                            &mut wf.params.window_frame.start_bound,
                            target_dt,
                        )?;
                        modified |= normalize_null_range_bound(
                            &mut wf.params.window_frame.end_bound,
                            target_dt,
                        )?;
                    }
                }
            }
            TemporalRangeAction::NormalizeNativeBounds {
                mut start_bound,
                mut end_bound,
                ..
            } => {
                // Align integer/null bound types with the final sort-key type (in case a
                // zero-offset Date32 window kept native Date32 or a co-located Date32 window
                // widened the shared sort key from Int32 to Int64).
                if let Some(sort) = wf.params.order_by.first() {
                    match sort.expr.get_type(new_input_schema)? {
                        DataType::Int64 => {
                            start_bound = widen_int32_bound_to_int64(start_bound);
                            end_bound = widen_int32_bound_to_int64(end_bound);
                        }
                        DataType::Date32 => {
                            let _ =
                                normalize_null_range_bound(&mut start_bound, &DataType::Date32)?;
                            let _ = normalize_null_range_bound(&mut end_bound, &DataType::Date32)?;
                        }
                        _ => {}
                    }
                }
                if wf.params.window_frame.start_bound != start_bound
                    || wf.params.window_frame.end_bound != end_bound
                {
                    wf.params.window_frame.start_bound = start_bound;
                    wf.params.window_frame.end_bound = end_bound;
                    modified = true;
                }
            }
            TemporalRangeAction::RewriteToUdwf { order_dt, .. } => {
                let Some(sort) = wf.params.order_by.first() else {
                    return internal_err!("temporal RANGE window missing ORDER BY");
                };
                let sort_options = SortOptions {
                    descending: !sort.asc,
                    nulls_first: sort.nulls_first,
                };
                let sort_key_dt = sort.expr.get_type(new_input_schema)?;
                let udwf_order_expr = match orig_order0.as_ref() {
                    Some(orig) => udwf_order_replacements
                        .iter()
                        .find(|(e, _)| e == orig)
                        .map(|(_, alias)| Expr::Column(Column::from_name(alias)))
                        .unwrap_or_else(|| orig.clone()),
                    None => return internal_err!("temporal RANGE window missing ORDER BY"),
                };
                let session_tz = if matches!(order_dt, DataType::Timestamp(_, Some(_))) {
                    Some(Arc::clone(&resolve_tz_pair(resolved_tz, config)?.0))
                } else {
                    None
                };
                let (start_mode, start_expr) = build_bound_mode_and_expr(
                    &udwf_order_expr,
                    &order_dt,
                    &wf.params.window_frame.start_bound,
                    true,
                    sort_options.descending,
                    session_tz.clone(),
                )?;
                let (end_mode, end_expr) = build_bound_mode_and_expr(
                    &udwf_order_expr,
                    &order_dt,
                    &wf.params.window_frame.end_bound,
                    false,
                    sort_options.descending,
                    session_tz,
                )?;
                let outer_window_frame = build_outer_streaming_window_frame(
                    &wf.params.window_frame.end_bound,
                    &order_dt,
                    &sort_key_dt,
                )?;

                let inner = match wf.fun {
                    WindowFunctionDefinition::AggregateUDF(udaf) => {
                        let bound_udaf = try_bind_sketch_window_udaf(&udaf, &wf.params.args);
                        TemporalRangeInner::Aggregate {
                            udaf: bound_udaf,
                            distinct: wf.params.distinct,
                        }
                    }
                    WindowFunctionDefinition::WindowUDF(udwf) => {
                        TemporalRangeInner::WindowUdf { udwf }
                    }
                };
                let inner_arg_count = wf.params.args.len();
                let filter_opt = wf.params.filter.take().map(|f| *f);
                let mut packed_args = match filter_opt.as_ref() {
                    Some(filter_expr) => {
                        guard_filtered_inner_args(wf.params.args, filter_expr, new_input_schema)?
                    }
                    None => wf.params.args,
                };
                packed_args.push(udwf_order_expr);
                if let Some(expr) = start_expr {
                    packed_args.push(expr);
                }
                if let Some(expr) = end_expr {
                    packed_args.push(expr);
                }
                let has_filter = if let Some(filter_expr) = filter_opt {
                    packed_args.push(filter_expr);
                    true
                } else {
                    false
                };
                let ignore_nulls = wf.params.null_treatment == Some(NullTreatment::IgnoreNulls);
                let udwf = spark_temporal_range_udwf(TemporalRangeConfig {
                    inner,
                    start_bound: start_mode,
                    end_bound: end_mode,
                    sort_options,
                    inner_arg_count,
                    has_filter,
                    ignore_nulls,
                });

                wf = WindowFunction {
                    fun: WindowFunctionDefinition::WindowUDF(udwf),
                    params: WindowFunctionParams {
                        args: packed_args,
                        partition_by: wf.params.partition_by,
                        order_by: wf.params.order_by,
                        window_frame: outer_window_frame,
                        filter: None,
                        null_treatment: None,
                        distinct: false,
                    },
                };
                modified = true;
            }
        }

        any_modified |= modified;
        let wf_expr = Expr::WindowFunction(Box::new(wf));
        let wrapped = match alias {
            Some((relation, name, metadata)) => Expr::Alias(Alias {
                expr: Box::new(wf_expr),
                relation,
                name,
                metadata,
            }),
            None if modified => match orig_bare_name {
                Some(name) => wf_expr.alias(name),
                None => wf_expr,
            },
            None => wf_expr,
        };
        new_window_exprs.push(wrapped);
    }

    if !any_modified {
        return Ok(Transformed::no(LogicalPlan::Window(Window {
            input: new_input,
            window_expr: new_window_exprs,
            schema: orig_window_schema,
        })));
    }

    if pre_projections.is_empty() {
        return Ok(Transformed::yes(LogicalPlan::Window(
            Window::try_new_with_schema(new_window_exprs, new_input, orig_window_schema)?,
        )));
    }

    let new_input_len = new_input.schema().fields().len();
    let new_window = LogicalPlan::Window(Window::try_new(new_window_exprs, new_input)?);
    let post_exprs: Vec<Expr> = (0..orig_input_len)
        .chain(new_input_len..new_window.schema().fields().len())
        .map(|i| Expr::Column(Column::from(new_window.schema().qualified_field(i))))
        .collect();
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new_with_schema(post_exprs, Arc::new(new_window), orig_window_schema)?,
    )))
}

fn is_already_filter_guarded(arg: &Expr, filter_expr: &Expr) -> bool {
    let peeled = match arg {
        Expr::ScalarFunction(sf)
            if sf.func.inner().is::<PreserveTypeMetadataUdf>() && sf.args.len() == 1 =>
        {
            sf.args.first().unwrap_or(arg)
        }
        other => other,
    };
    matches!(
        peeled,
        Expr::Case(Case {
            expr: None,
            when_then_expr,
            else_expr,
        }) if when_then_expr.len() == 1
            && when_then_expr
                .first()
                .is_some_and(|(w, _)| w.as_ref() == filter_expr)
            && else_expr
                .as_ref()
                .is_none_or(|e| matches!(e.as_ref(), Expr::Literal(sv, _) if sv.is_null()))
    )
}

fn guard_filtered_inner_args(
    args: Vec<Expr>,
    filter_expr: &Expr,
    schema: &DFSchema,
) -> Result<Vec<Expr>> {
    if matches!(
        filter_expr,
        Expr::Literal(ScalarValue::Boolean(Some(true)), _)
    ) {
        return Ok(args);
    }
    args.into_iter()
        .enumerate()
        .map(|(idx, arg)| {
            // Bare literals and bare columns never fail during batch-wide window argument
            // evaluation and are never hoisted by `CommonSubexprEliminate`. For trailing
            // configuration arguments (`idx > 0`), also keep column-free deterministic
            // expressions (e.g. `array(0.25, 0.75)` or `CAST(0.5 AS DOUBLE)` in
            // `percentile`/`percentile_approx`/`histogram_numeric`/`mode`) unwrapped so
            // `collect_columns(expr).is_empty()` continues to hold inside
            // `SparkTemporalRangeUdwf::partition_evaluator`.
            if matches!(arg, Expr::Literal(_, _) | Expr::Column(_))
                || (idx > 0 && arg.column_refs().is_empty() && !arg.is_volatile())
                || is_already_filter_guarded(&arg, filter_expr)
            {
                return Ok(arg);
            }
            let (_, arg_field) = arg.to_field(schema)?;
            let case_expr = Expr::Case(Case {
                expr: None,
                when_then_expr: vec![(Box::new(filter_expr.clone()), Box::new(arg))],
                else_expr: None,
            });
            maybe_preserve_top_level_type_metadata(
                case_expr,
                std::slice::from_ref(&arg_field),
                arg_field.data_type(),
            )
        })
        .collect()
}

fn widen_int32_bound_to_int64(bound: WindowFrameBound) -> WindowFrameBound {
    match bound {
        WindowFrameBound::Preceding(ScalarValue::Int32(opt)) => {
            WindowFrameBound::Preceding(ScalarValue::Int64(opt.map(i64::from)))
        }
        WindowFrameBound::Following(ScalarValue::Int32(opt)) => {
            WindowFrameBound::Following(ScalarValue::Int64(opt.map(i64::from)))
        }
        other => other,
    }
}
