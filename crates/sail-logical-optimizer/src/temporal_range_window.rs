// SPDX-License-Identifier: Apache-2.0

//! Rewrites window plans in a single pre-/post-`Projection` pass per `LogicalPlan::Window`:
//! 1. Temporal (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`, `Date32`, `Date64`) `RANGE` window frames
//!    with finite offset bounds are lowered into either:
//!    - exact `Int64` day bounds over `CAST(order_expr AS Int64)` for constant-day `Date32`
//!      frames (running in streaming `BoundedWindowAggExec` without `chrono::NaiveDate`
//!      overflow or `i32` `unbounded_edge` NULL leakage across the full `Date32` domain),
//!    - exact unit-matched `Duration(unit)` native bounds for fixed-offset / sub-day
//!      `Timestamp` frames, or
//!    - schema-free [`SparkTemporalRangeUdwf`] with pre-bound scalar temporal boundary
//!      expressions.
//! 2. When `pin_timezone` is `false`, opaque `WindowUDF`s (such as `nth_value`, `lead`, `lag`)
//!    whose first argument requires physical short-circuit rewriting have that argument
//!    materialized in the same pre-`Projection` (`__sail_win_sc_arg_k`) via
//!    [`crate::window_short_circuit::plan_short_circuit_args`].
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
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::create_physical_expr;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult};
use datafusion_common::{
    Column, DFSchema, Result, ScalarValue, internal_datafusion_err, internal_err,
};
use datafusion_expr::execution_props::ExecutionProps;
use datafusion_expr::expr::{Alias, Cast, NullTreatment, WindowFunction, WindowFunctionParams};
use datafusion_expr::logical_plan::{Projection, Window};
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, ScalarUDF, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowFunctionDefinition, WindowUDF, lit,
};
use sail_common::datetime::calendar::{
    IntervalDelta, NANOS_PER_DAY, NANOS_PER_SECOND, ticks_per_second,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_function::scalar::datetime::timestamp_add_interval::{
    DateAddInterval, TimestampAddInterval,
};
use sail_function::window::{
    FirstLastValue, Ntile as SailNtile, RangeBoundMode, SparkTemporalRangeUdwf,
    TemporalRangeConfig, TemporalRangeInner, frame_has_finite_range_offset,
    spark_temporal_range_udwf,
};

use crate::lower_spark_casts::resolve_tz_pair;
use crate::window_short_circuit::{
    next_unique_window_col, peel_window_expr, plan_short_circuit_args,
};

const RANGE_ORDER_COLUMN_PREFIX: &str = "__sail_range_order_";

/// Rewrites finite-offset temporal `RANGE` window frames (to native integer/duration bounds or
/// [`SparkTemporalRangeUdwf`]) and, when `pin_timezone` is `false`, materializes short-circuit
/// arguments for opaque `WindowUDF`s in a single pre-/post-`Projection` pass.
///
/// When `pin_timezone` is `true` (used by `analyze_view_plan` for temporary views), calendar-day
/// `TIMESTAMP_LTZ` frames are always pinned into [`SparkTemporalRangeUdwf`] even if the view's
/// creation timezone is a fixed offset (e.g. `UTC`), so querying the view later under a DST
/// timezone still honors the view's creation timezone.
#[derive(Debug, Default)]
pub struct RewriteTemporalRangeWindows {
    pin_timezone: bool,
}

impl RewriteTemporalRangeWindows {
    pub fn new() -> Self {
        Self {
            pin_timezone: false,
        }
    }

    pub fn rewrite_plan(
        plan: LogicalPlan,
        config: &ConfigOptions,
        pin_timezone: bool,
    ) -> Result<LogicalPlan> {
        rewrite_window_plan(plan, config, pin_timezone).data()
    }
}

impl OptimizerRule for RewriteTemporalRangeWindows {
    fn name(&self) -> &str {
        "rewrite_temporal_range_windows"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        rewrite_window_plan(plan, &config.options(), self.pin_timezone)
    }
}

fn rewrite_window_plan(
    plan: LogicalPlan,
    config: &ConfigOptions,
    pin_timezone: bool,
) -> Result<Transformed<LogicalPlan>> {
    let mut resolved_tz: Option<(Arc<str>, SparkTimeZone)> = None;
    plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::Window(window) = node else {
            return Ok(Transformed::no(node));
        };
        rewrite_window_node(window, config, pin_timezone, &mut resolved_tz)
    })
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

/// Attempts to convert a single `WindowFrameBound` into a unit-matched `Duration(unit)` bound
/// (flipping `Preceding <-> Following` when a mixed-sign interval yields negative total ticks).
/// Returns `None` if the bound requires `SparkTemporalRangeUdwf`.
fn try_normalize_native_bound(
    bound: &WindowFrameBound,
    unit: TimeUnit,
    is_ltz: bool,
    spark_tz: SparkTimeZone,
    pin_timezone: bool,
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
            let total_nanos = i128::from(delta.days)
                .checked_mul(i128::from(NANOS_PER_DAY))?
                .checked_add(delta.sub_day_nanos)?;
            let tick_ns = i128::from(NANOS_PER_SECOND / ticks_per_second(unit));
            if total_nanos % tick_ns != 0 {
                return None;
            }
            let ticks = total_nanos / tick_ns;
            let abs_ticks = i64::try_from(ticks.abs()).ok()?;
            let sv = duration_scalar(unit, abs_ticks);
            let is_preceding = matches!(bound, WindowFrameBound::Preceding(_));
            let flipped = ticks < 0;
            if is_preceding ^ flipped {
                Some(WindowFrameBound::Preceding(sv))
            } else {
                Some(WindowFrameBound::Following(sv))
            }
        }
    }
}

/// Attempts to convert a single `Date32` `WindowFrameBound` into an exact `Int64` day-offset
/// bound paired with `CAST(order_expr AS Int64)`, so constant-day `Date32` `RANGE` windows run
/// in streaming `BoundedWindowAggExec` across the entire `i32` `Date32` domain without hitting
/// Arrow's `chrono::NaiveDate` limits or `i32` `unbounded_edge` NULL leakage.
/// Returns `None` for calendar-month bounds, sub-day offsets, or day offsets that could overflow
/// `i64` when added to or subtracted from an `i32` `Date32` day value.
fn try_normalize_native_date32_bound(bound: &WindowFrameBound) -> Option<WindowFrameBound> {
    match bound {
        WindowFrameBound::CurrentRow => Some(WindowFrameBound::CurrentRow),
        WindowFrameBound::Preceding(v) if v.is_null() => {
            Some(WindowFrameBound::Preceding(ScalarValue::Int64(None)))
        }
        WindowFrameBound::Following(v) if v.is_null() => {
            Some(WindowFrameBound::Following(ScalarValue::Int64(None)))
        }
        WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) => {
            let delta = extract_bound_delta(v)?;
            if delta.months != 0 || delta.sub_day_nanos % i128::from(NANOS_PER_DAY) != 0 {
                return None;
            }
            let total_days = i128::from(delta.days)
                .checked_add(delta.sub_day_nanos / i128::from(NANOS_PER_DAY))?;
            let abs_days = i64::try_from(total_days.abs()).ok()?;
            // Guarantee `i64::from(d) ± abs_days` never overflows `i64` for any `Date32` value
            // `d: i32`, so DataFusion's `WindowFrameStateRange` never collapses a finite bound
            // to `unbounded_edge` (which would include leading/trailing NULLs in non-null frames).
            i64::from(i32::MAX).checked_add(abs_days)?;
            i64::from(i32::MIN).checked_sub(abs_days)?;
            let sv = ScalarValue::Int64(Some(abs_days));
            let is_preceding = matches!(bound, WindowFrameBound::Preceding(_));
            let flipped = total_days < 0;
            if is_preceding ^ flipped {
                Some(WindowFrameBound::Preceding(sv))
            } else {
                Some(WindowFrameBound::Following(sv))
            }
        }
    }
}

fn finalize_native_bounds(
    norm_start: Option<WindowFrameBound>,
    norm_end: Option<WindowFrameBound>,
    order_dt: DataType,
    cast_order_to: Option<DataType>,
) -> TemporalRangeAction {
    let Some((start_bound, end_bound)) = norm_start.zip(norm_end) else {
        return TemporalRangeAction::RewriteToUdwf { order_dt };
    };
    // Post-flip check: DataFusion's WindowFrameStateRange / SlidingAggregateWindowExpr
    // can underflow or miscompute when start is finite Following or end is finite Preceding.
    if matches!(&start_bound, WindowFrameBound::Following(v) if !v.is_null())
        || matches!(&end_bound, WindowFrameBound::Preceding(v) if !v.is_null())
    {
        return TemporalRangeAction::RewriteToUdwf { order_dt };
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
    resolved_tz: &mut Option<(Arc<str>, SparkTimeZone)>,
) -> Result<TemporalRangeAction> {
    if !frame_has_finite_range_offset(&wf.params.window_frame) || wf.params.order_by.len() != 1 {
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
        return Ok(TemporalRangeAction::KeepNative);
    }

    let Some(sort) = wf.params.order_by.first() else {
        return Ok(TemporalRangeAction::KeepNative);
    };
    let raw_order_dt = sort.expr.get_type(input_schema)?;
    let order_dt = unwrap_dictionary_and_ree(&raw_order_dt).clone();

    match &order_dt {
        DataType::Date64 | DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Ok(TemporalRangeAction::RewriteToUdwf { order_dt })
        }
        DataType::Date32 => {
            let norm_start = try_normalize_native_date32_bound(&wf.params.window_frame.start_bound);
            let norm_end = try_normalize_native_date32_bound(&wf.params.window_frame.end_bound);
            Ok(finalize_native_bounds(
                norm_start,
                norm_end,
                order_dt,
                Some(DataType::Int64),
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
            );
            let norm_end = try_normalize_native_bound(
                &wf.params.window_frame.end_bound,
                *unit,
                is_ltz,
                spark_tz,
                pin_timezone,
            );
            Ok(finalize_native_bounds(norm_start, norm_end, order_dt, None))
        }
        _ => Ok(TemporalRangeAction::KeepNative),
    }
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
                    ScalarUDF::from(TimestampAddInterval::from_parts(false, true, tz_opt))
                        .call(vec![order_expr.clone(), lit(v.clone()), lit(negate)])
                }
            };
            Ok((RangeBoundMode::Expr, Some(bound_expr)))
        }
    }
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

struct OrderKeyRequirement {
    expr: Expr,
    cast_to: Option<DataType>,
    used_by_udwf: bool,
}

fn rewrite_window_node(
    window: Window,
    config: &ConfigOptions,
    pin_timezone: bool,
    resolved_tz: &mut Option<(Arc<str>, SparkTimeZone)>,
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

    // Collect distinct affected order_by[0].expr requirements across all temporal window
    // expressions so sort-key expressions (and Date32 -> Int64 casts) are materialized once
    // in a single pre-Projection and kept symmetric across every co-located WindowFunction.
    let mut order_reqs: Vec<OrderKeyRequirement> = Vec::new();
    for (expr, action) in window.window_expr.iter().zip(&actions) {
        let (cast_to, used_by_udwf) = match action {
            TemporalRangeAction::KeepNative => continue,
            TemporalRangeAction::NormalizeNativeBounds { cast_order_to, .. } => {
                (cast_order_to.as_ref(), false)
            }
            TemporalRangeAction::RewriteToUdwf { .. } => (None, true),
        };
        let Some(wf) = peel_window_expr(expr) else {
            continue;
        };
        let Some(sort) = wf.params.order_by.first() else {
            continue;
        };
        if let Some(existing) = order_reqs.iter_mut().find(|r| r.expr == sort.expr) {
            if existing.cast_to.is_none()
                && let Some(dt) = cast_to
            {
                existing.cast_to = Some(dt.clone());
            }
            existing.used_by_udwf |= used_by_udwf;
        } else {
            order_reqs.push(OrderKeyRequirement {
                expr: sort.expr.clone(),
                cast_to: cast_to.cloned(),
                used_by_udwf,
            });
        }
    }

    let mut pre_projections: Vec<(Expr, String)> = Vec::new();
    let mut order_replacements: Vec<(Expr, String)> = Vec::new();
    let mut cast_order_exprs: Vec<(Expr, DataType)> = Vec::new();
    let mut udwf_order_replacements: Vec<(Expr, String)> = Vec::new();
    let mut next_alias_idx = 0usize;

    for req in order_reqs {
        if let Some(target_dt) = req.cast_to {
            let cast_alias = next_unique_window_col(
                RANGE_ORDER_COLUMN_PREFIX,
                &mut next_alias_idx,
                input_schema,
                &window.schema,
                &pre_projections,
            );
            let cast_expr = Expr::Cast(Cast::new(Box::new(req.expr.clone()), target_dt.clone()));
            pre_projections.push((cast_expr, cast_alias.clone()));
            order_replacements.push((req.expr.clone(), cast_alias));
            cast_order_exprs.push((req.expr.clone(), target_dt));
            if req.used_by_udwf && !matches!(req.expr, Expr::Column(_)) {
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
            if req.used_by_udwf {
                udwf_order_replacements.push((req.expr, raw_alias));
            }
        }
    }

    let sc_arg0_aliases = if pin_timezone {
        vec![None; window.window_expr.len()]
    } else {
        let skip_window: Vec<bool> = actions
            .iter()
            .map(|a| matches!(a, TemporalRangeAction::RewriteToUdwf { .. }))
            .collect();
        plan_short_circuit_args(
            &window.window_expr,
            &skip_window,
            input_schema,
            &window.schema,
            config.execution.enable_ansi_mode,
            &mut pre_projections,
        )
    };
    let any_sc_action = sc_arg0_aliases.iter().any(Option::is_some);

    if !any_temporal_action && !any_sc_action {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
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

    let mut new_window_exprs = Vec::with_capacity(window.window_expr.len());
    let mut any_modified = !pre_projections.is_empty();
    for (idx, (expr, action)) in window.window_expr.into_iter().zip(actions).enumerate() {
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

        if let Some(Some(arg0_alias)) = sc_arg0_aliases.get(idx)
            && let Some(arg0) = wf.params.args.first_mut()
        {
            *arg0 = Expr::Column(Column::from_name(arg0_alias));
            modified = true;
        }

        match action {
            TemporalRangeAction::KeepNative => {
                if wf.params.order_by.len() == 1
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
                start_bound,
                end_bound,
                ..
            } => {
                if wf.params.window_frame.start_bound != start_bound
                    || wf.params.window_frame.end_bound != end_bound
                {
                    wf.params.window_frame.start_bound = start_bound;
                    wf.params.window_frame.end_bound = end_bound;
                    modified = true;
                }
            }
            TemporalRangeAction::RewriteToUdwf { order_dt } => {
                let Some(sort) = wf.params.order_by.first() else {
                    return internal_err!("temporal RANGE window missing ORDER BY");
                };
                let sort_options = SortOptions {
                    descending: !sort.asc,
                    nulls_first: sort.nulls_first,
                };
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

                let inner = match wf.fun {
                    WindowFunctionDefinition::AggregateUDF(udaf) => TemporalRangeInner::Aggregate {
                        udaf,
                        distinct: wf.params.distinct,
                    },
                    WindowFunctionDefinition::WindowUDF(udwf) => {
                        TemporalRangeInner::WindowUdf { udwf }
                    }
                };
                let inner_arg_count = wf.params.args.len();
                let mut packed_args = wf.params.args;
                packed_args.push(udwf_order_expr);
                if let Some(expr) = start_expr {
                    packed_args.push(expr);
                }
                if let Some(expr) = end_expr {
                    packed_args.push(expr);
                }
                let has_filter = if let Some(filter) = wf.params.filter {
                    packed_args.push(*filter);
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
                        window_frame: WindowFrame::new(Some(false)),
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
