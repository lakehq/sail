// SPDX-License-Identifier: Apache-2.0

//! Schema-free Spark-compatible user-defined window function ([`SparkTemporalRangeUdwf`]) for
//! temporal (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`, `Date32`, `Date64`) `RANGE` window frames with
//! finite offset bounds.
//!
//! Boundary expressions (`order_expr ± offset`) are pre-bound by `RewriteTemporalRangeWindows`
//! using Sail's own scalar temporal arithmetic expressions, keeping this UDWF completely
//! schema-free and timezone-free. Arguments are packed in order:
//! `[inner_args..., order_expr, start_bound_expr?, end_bound_expr?, filter_expr?]`.
//!
//! For finite-end frames, `RewriteTemporalRangeWindows` attaches a conservative outer `RANGE`
//! lookahead frame (`UNBOUNDED PRECEDING` to `CURRENT ROW` or `offset + slack FOLLOWING`) so
//! DataFusion runs [`SparkTemporalRangeUdwf`] inside streaming `BoundedWindowAggExec` while
//! [`SparkTemporalRangeEvaluator::memoize`] prunes expired prefix rows in $O(W)$ bounded memory.

use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, PrimitiveArray, new_empty_array};
use arrow::compute::{SortOptions, cast as arrow_cast, filter as arrow_filter};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Date64Type, FieldRef, Schema, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use datafusion::logical_expr::function::{
    ExpressionArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::window_state::WindowAggState;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
};
use datafusion_expr::{
    Accumulator, AggregateUDF, LimitEffect, PartitionEvaluator, ReversedUDWF, Signature,
    Volatility, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowUDF, WindowUDFImpl,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

pub const SPARK_TEMPORAL_RANGE_UDWF_NAME: &str = "spark_temporal_range";

/// Maximum possible UTC-offset swing across any two instants in any Spark timezone (`[-18h, +18h]`),
/// providing a strict mathematical bound on how far a `TIMESTAMP_LTZ` calendar `start_bound` can
/// step backward across DST or historical timezone transitions.
const MAX_TZ_SWING_SECONDS: i64 = 36 * 3_600;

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

/// How one side of a [`SparkTemporalRangeUdwf`] frame bound is determined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RangeBoundMode {
    Unbounded,
    CurrentRow,
    /// Pre-computed per-row boundary expression packed into the UDWF argument tail.
    Expr,
}

/// Underlying window function wrapped by [`SparkTemporalRangeUdwf`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TemporalRangeInner {
    Aggregate {
        udaf: Arc<AggregateUDF>,
        distinct: bool,
    },
    WindowUdf {
        udwf: Arc<WindowUDF>,
    },
}

/// Schema-free, timezone-free configuration for [`SparkTemporalRangeUdwf`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TemporalRangeConfig {
    pub inner: TemporalRangeInner,
    pub start_bound: RangeBoundMode,
    pub end_bound: RangeBoundMode,
    pub sort_options: SortOptions,
    pub inner_arg_count: usize,
    pub has_filter: bool,
    pub ignore_nulls: bool,
}

impl TemporalRangeConfig {
    #[inline]
    const fn tail_arg_count(&self) -> usize {
        1 + (matches!(self.start_bound, RangeBoundMode::Expr) as usize)
            + (matches!(self.end_bound, RangeBoundMode::Expr) as usize)
            + (self.has_filter as usize)
    }
}

/// User-defined window function evaluating Spark temporal `RANGE` frames inside native
/// DataFusion `BoundedWindowAggExec` (for finite-end frames) or `WindowAggExec` (for
/// `UNBOUNDED FOLLOWING` frames).
///
/// Arguments are packed in order:
/// `[inner_args..., order_expr, start_bound_expr?, end_bound_expr?, filter_expr?]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SparkTemporalRangeUdwf {
    config: TemporalRangeConfig,
    signature: Signature,
}

impl SparkTemporalRangeUdwf {
    pub fn new(config: TemporalRangeConfig) -> Self {
        Self {
            config,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn config(&self) -> &TemporalRangeConfig {
        &self.config
    }
}

pub fn spark_temporal_range_udwf(config: TemporalRangeConfig) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::from(SparkTemporalRangeUdwf::new(config)))
}

impl WindowUDFImpl for SparkTemporalRangeUdwf {
    fn name(&self) -> &str {
        SPARK_TEMPORAL_RANGE_UDWF_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn expressions(&self, expr_args: ExpressionArgs) -> Vec<Arc<dyn PhysicalExpr>> {
        let input_exprs = expr_args.input_exprs();
        let input_fields = expr_args.input_fields();
        let inner_count = self.config.inner_arg_count;
        let inner_exprs = input_exprs.get(..inner_count).unwrap_or(input_exprs);
        let inner_fields = input_fields.get(..inner_count).unwrap_or(input_fields);
        let mut exprs = match &self.config.inner {
            TemporalRangeInner::Aggregate { .. } => inner_exprs.to_vec(),
            TemporalRangeInner::WindowUdf { udwf } => {
                udwf.expressions(ExpressionArgs::new(inner_exprs, inner_fields))
            }
        };
        if let Some(tail) = input_exprs.get(inner_count..) {
            exprs.extend(tail.iter().cloned());
        }
        exprs
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let inner_count = self.config.inner_arg_count;
        let tail_len = self.config.tail_arg_count();
        let expected_total = inner_count.checked_add(tail_len).ok_or_else(|| {
            internal_datafusion_err!("spark_temporal_range argument count overflow")
        })?;
        let input_exprs = args.input_exprs();
        let input_fields = args.input_fields();
        if input_exprs.len() != expected_total || input_fields.len() != expected_total {
            return internal_err!(
                "spark_temporal_range expected {expected_total} arguments, got {} exprs and {} fields",
                input_exprs.len(),
                input_fields.len()
            );
        }

        let inner_exprs = input_exprs
            .get(..inner_count)
            .ok_or_else(|| internal_datafusion_err!("inner expression slice out of bounds"))?;
        let inner_fields = input_fields
            .get(..inner_count)
            .ok_or_else(|| internal_datafusion_err!("inner field slice out of bounds"))?;

        let (inner, output_field) = match &self.config.inner {
            TemporalRangeInner::Aggregate { udaf, distinct } => {
                // Build a schema-free synthetic schema from `inner_fields`, preserving every
                // column-free constant expression (literals, `make_array(...)`, `cast(lit)` for
                // `percentile`/`percentile_approx`/`histogram_numeric`/`mode`) verbatim while
                // binding column-referencing expressions positionally into the synthetic schema.
                let synthetic_schema = Arc::new(Schema::new(inner_fields.to_vec()));
                let synthetic_exprs: Vec<Arc<dyn PhysicalExpr>> = inner_exprs
                    .iter()
                    .zip(inner_fields.iter())
                    .enumerate()
                    .map(|(i, (expr, field))| {
                        if collect_columns(expr).is_empty() {
                            Arc::clone(expr)
                        } else {
                            Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>
                        }
                    })
                    .collect();
                let aggregate = Arc::new(
                    AggregateExprBuilder::new(Arc::clone(udaf), synthetic_exprs)
                        .schema(synthetic_schema)
                        .alias(udaf.name())
                        .with_ignore_nulls(self.config.ignore_nulls)
                        .with_distinct(*distinct)
                        .build()?,
                );
                let field = aggregate.field();
                let mode = init_aggregate_eval_mode(
                    &aggregate,
                    self.config.start_bound,
                    self.config.end_bound,
                )?;
                (
                    TemporalRangeEvaluatorInner::Aggregate {
                        aggregate,
                        state: AggregateStreamState {
                            mode,
                            last_range: 0..0,
                            last_eval: None,
                        },
                    },
                    field,
                )
            }
            TemporalRangeInner::WindowUdf { udwf } => {
                let evaluator = udwf.partition_evaluator_factory(PartitionEvaluatorArgs::new(
                    inner_exprs,
                    inner_fields,
                    false,
                    self.config.ignore_nulls,
                ))?;
                let field = udwf.field(WindowUDFFieldArgs::new(inner_fields, udwf.name()))?;
                (TemporalRangeEvaluatorInner::WindowUdf(evaluator), field)
            }
        };

        Ok(Box::new(SparkTemporalRangeEvaluator {
            inner,
            output_field,
            start_bound: self.config.start_bound,
            end_bound: self.config.end_bound,
            sort_options: self.config.sort_options,
            has_filter: self.config.has_filter,
            resume_state: None,
            safe_prune_idx: 0,
        }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let inner_fields = field_args
            .input_fields()
            .get(..self.config.inner_arg_count)
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "spark_temporal_range expected at least {} inner arguments, got {}",
                    self.config.inner_arg_count,
                    field_args.input_fields().len()
                )
            })?;
        match &self.config.inner {
            TemporalRangeInner::Aggregate { udaf, .. } => {
                let field = udaf.return_field(inner_fields)?;
                Ok(Arc::new(
                    field.as_ref().clone().with_name(field_args.name()),
                ))
            }
            TemporalRangeInner::WindowUdf { udwf } => {
                udwf.field(WindowUDFFieldArgs::new(inner_fields, field_args.name()))
            }
        }
    }

    fn sort_options(&self) -> Option<SortOptions> {
        // DST fall-back transitions can move shifted targets backward, so output ordering is not
        // guaranteed.
        None
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        ReversedUDWF::NotSupported
    }

    fn limit_effect(&self, _args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect {
        LimitEffect::Unknown
    }
}

#[derive(Debug)]
enum AggregateEvalMode {
    Expanding(Box<dyn Accumulator>),
    Sliding(Box<dyn Accumulator>),
    Fresh,
}

fn init_aggregate_eval_mode(
    aggregate: &AggregateFunctionExpr,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
) -> Result<AggregateEvalMode> {
    if start_bound == RangeBoundMode::Unbounded && end_bound == RangeBoundMode::CurrentRow {
        Ok(AggregateEvalMode::Expanding(
            aggregate.create_accumulator()?,
        ))
    } else if let Ok(acc) = aggregate.create_sliding_accumulator()
        && acc.supports_retract_batch()
    {
        Ok(AggregateEvalMode::Sliding(acc))
    } else {
        Ok(AggregateEvalMode::Fresh)
    }
}

#[derive(Debug)]
struct AggregateStreamState {
    mode: AggregateEvalMode,
    last_range: Range<usize>,
    last_eval: Option<(Range<usize>, ScalarValue)>,
}

#[derive(Debug)]
enum TemporalRangeEvaluatorInner {
    Aggregate {
        aggregate: Arc<AggregateFunctionExpr>,
        state: AggregateStreamState,
    },
    WindowUdf(Box<dyn PartitionEvaluator>),
}

#[derive(Debug, Clone, Copy)]
struct StreamResumeState {
    /// `None` when the last evaluated row had a `NULL` ORDER BY key, or `Some(val_i64)`.
    last_key: Option<i64>,
    /// Index right after the last evaluated row in the previous call's buffered arrays.
    prev_eval_end: usize,
}

#[derive(Debug)]
struct SparkTemporalRangeEvaluator {
    inner: TemporalRangeEvaluatorInner,
    output_field: FieldRef,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
    sort_options: SortOptions,
    has_filter: bool,
    resume_state: Option<StreamResumeState>,
    safe_prune_idx: usize,
}

impl SparkTemporalRangeEvaluator {
    #[inline]
    const fn tail_len(&self) -> usize {
        1 + (matches!(self.start_bound, RangeBoundMode::Expr) as usize)
            + (matches!(self.end_bound, RangeBoundMode::Expr) as usize)
            + (self.has_filter as usize)
    }

    fn evaluate_packed_values(
        &mut self,
        arg_values: &[ArrayRef],
        eval_count_opt: Option<usize>,
    ) -> Result<ArrayRef> {
        // Index from the tail so WindowUDFs that omit constant args from `expressions()` (e.g.
        // `NthValue`) still locate `[order_expr, start_bound?, end_bound?, filter?]` accurately.
        let tail_len = self.tail_len();
        let order_idx = arg_values.len().checked_sub(tail_len).ok_or_else(|| {
            internal_datafusion_err!(
                "spark_temporal_range received {} evaluated values, expected at least {tail_len}",
                arg_values.len()
            )
        })?;
        let inner_values = arg_values
            .get(..order_idx)
            .ok_or_else(|| internal_datafusion_err!("inner values slice out of bounds"))?;
        let mut cursor = order_idx;
        let order_array = arg_values
            .get(cursor)
            .ok_or_else(|| internal_datafusion_err!("missing order_by array"))?;
        cursor += 1;

        let buf_len = order_array.len();
        let eval_count = eval_count_opt.unwrap_or(buf_len);
        if eval_count == 0 || buf_len == 0 {
            return Ok(new_empty_array(self.output_field.data_type()));
        }

        let start_array = if self.start_bound == RangeBoundMode::Expr {
            let arr = arg_values
                .get(cursor)
                .ok_or_else(|| internal_datafusion_err!("missing start_bound array"))?;
            cursor += 1;
            Some(arr)
        } else {
            None
        };
        let end_array = if self.end_bound == RangeBoundMode::Expr {
            let arr = arg_values
                .get(cursor)
                .ok_or_else(|| internal_datafusion_err!("missing end_bound array"))?;
            cursor += 1;
            Some(arr)
        } else {
            None
        };
        let raw_filter = if self.has_filter {
            Some(
                arg_values
                    .get(cursor)
                    .ok_or_else(|| internal_datafusion_err!("missing window FILTER array"))?,
            )
        } else {
            None
        };

        // Upfront length validation across all input arrays eliminates any risk of panicking
        // inside `Array::slice`.
        let check_len = |label: &str, arr: &ArrayRef| -> Result<()> {
            if arr.len() != buf_len {
                return internal_err!(
                    "spark_temporal_range {label} length {} != buffer length {buf_len}",
                    arr.len()
                );
            }
            Ok(())
        };
        if let Some(arr) = start_array {
            check_len("start_bound", arr)?;
        }
        if let Some(arr) = end_array {
            check_len("end_bound", arr)?;
        }
        for (i, arr) in inner_values.iter().enumerate() {
            if arr.len() != buf_len {
                return internal_err!(
                    "spark_temporal_range inner arg {i} length {} != buffer length {buf_len}",
                    arr.len()
                );
            }
        }
        if let Some(arr) = raw_filter {
            check_len("FILTER array", arr)?;
        }

        let (eval_start, n_pruned) = match self.resume_state {
            None => (0usize, 0usize),
            Some(prev) => {
                let start =
                    find_first_after_key(order_array.as_ref(), prev.last_key, self.sort_options)?;
                let pruned = prev.prev_eval_end.checked_sub(start).ok_or_else(|| {
                    internal_datafusion_err!(
                        "spark_temporal_range streaming index regression: prev_eval_end {} < eval_start {start}",
                        prev.prev_eval_end
                    )
                })?;
                (start, pruned)
            }
        };
        let eval_end = eval_start.checked_add(eval_count).ok_or_else(|| {
            internal_datafusion_err!("spark_temporal_range eval_end index overflow")
        })?;
        if eval_end > buf_len {
            return internal_err!(
                "spark_temporal_range eval_end {eval_end} exceeds buffer length {buf_len}"
            );
        }

        let FrameBatchPlan {
            ranges,
            last_key,
            safe_floor,
        } = calculate_temporal_range_frames(
            order_array.as_ref(),
            start_array.map(ArrayRef::as_ref),
            end_array.map(ArrayRef::as_ref),
            self.start_bound,
            self.end_bound,
            self.sort_options,
            eval_start..eval_end,
        )?;

        let out = match &mut self.inner {
            TemporalRangeEvaluatorInner::Aggregate { aggregate, state } => {
                if n_pruned > 0 {
                    state.last_eval = None;
                    if !state.last_range.is_empty() {
                        state.last_range = state.last_range.start.saturating_sub(n_pruned)
                            ..state.last_range.end.saturating_sub(n_pruned);
                    }
                }
                let filter_arr = match raw_filter {
                    Some(raw) => {
                        let bool_arr = if raw.data_type() == &DataType::Null {
                            Arc::new(BooleanArray::new_null(buf_len)) as ArrayRef
                        } else if raw.as_boolean_opt().is_some() {
                            Arc::clone(raw)
                        } else if unwrap_dictionary_and_ree(raw.data_type()) == &DataType::Boolean {
                            arrow_cast(raw.as_ref(), &DataType::Boolean)?
                        } else {
                            return internal_err!(
                                "Expected BooleanArray for window aggregate FILTER predicate, got {:?}",
                                raw.data_type()
                            );
                        };
                        Some(bool_arr)
                    }
                    None => None,
                };
                let filter_mask = filter_arr
                    .as_deref()
                    .map(|arr| {
                        arr.as_boolean_opt().ok_or_else(|| {
                            internal_datafusion_err!(
                                "Expected BooleanArray for window aggregate FILTER predicate, got {:?}",
                                arr.data_type()
                            )
                        })
                    })
                    .transpose()?;
                evaluate_aggregate_over_ranges(
                    aggregate,
                    state,
                    inner_values,
                    &ranges,
                    filter_mask,
                )?
            }
            TemporalRangeEvaluatorInner::WindowUdf(evaluator) => {
                evaluator.evaluate_ranges(inner_values, &ranges)?
            }
        };

        self.resume_state = Some(StreamResumeState {
            last_key,
            prev_eval_end: eval_end,
        });

        self.safe_prune_idx = if last_key.is_none() {
            0
        } else if self.start_bound == RangeBoundMode::Unbounded {
            match &self.inner {
                TemporalRangeEvaluatorInner::Aggregate { state, .. }
                    if self.end_bound == RangeBoundMode::CurrentRow
                        && matches!(state.mode, AggregateEvalMode::Expanding(_)) =>
                {
                    state.last_range.end.min(eval_end)
                }
                _ => 0,
            }
        } else {
            let mut prune_idx = safe_floor.min(eval_end);
            if let TemporalRangeEvaluatorInner::Aggregate { state, .. } = &self.inner
                && matches!(state.mode, AggregateEvalMode::Sliding(_))
                && !state.last_range.is_empty()
            {
                prune_idx = prune_idx.min(state.last_range.start);
            }
            prune_idx
        };

        Ok(out)
    }
}

impl PartitionEvaluator for SparkTemporalRangeEvaluator {
    fn memoize(&mut self, state: &mut WindowAggState) -> Result<()> {
        let prune_to = self
            .safe_prune_idx
            .min(state.last_calculated_index)
            .min(state.window_frame_range.end);
        if prune_to > state.window_frame_range.start {
            state.window_frame_range.start = prune_to;
        }
        Ok(())
    }

    fn evaluate_ranges(
        &mut self,
        values: &[ArrayRef],
        ranges: &[Range<usize>],
    ) -> Result<ArrayRef> {
        if ranges.is_empty() {
            return Ok(new_empty_array(self.output_field.data_type()));
        }
        // When `uses_window_frame()` is `true`, DataFusion's `StandardWindowExpr` appends the
        // single ORDER BY sort column after `evaluate_args(batch)`.
        let arg_len = values.len().checked_sub(1).ok_or_else(|| {
            internal_datafusion_err!("spark_temporal_range expected trailing ORDER BY column")
        })?;
        let arg_values = values
            .get(..arg_len)
            .ok_or_else(|| internal_datafusion_err!("arg_values slice out of bounds"))?;
        self.evaluate_packed_values(arg_values, Some(ranges.len()))
    }

    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        if num_rows == 0 {
            return Ok(new_empty_array(self.output_field.data_type()));
        }
        self.evaluate_packed_values(values, None)
    }

    fn uses_window_frame(&self) -> bool {
        true
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }
}

/// Finds the first index in `non_null` where `pred` becomes `false`, given `pred` is
/// monotonically `true, ..., true, false, ..., false`.
///
/// Costs $O(1)$ comparisons when stationary or stepping narrowly, $O(\log \Delta)$ via galloping
/// on large forward jumps, and falls back to `partition_point` over `..hint - 1` whenever DST
/// fall-back transitions move a shifted target backward relative to `hint`.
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

#[inline]
fn find_bound_index<T: Copy + Ord>(
    non_null: &[T],
    lo: usize,
    hint: &mut usize,
    target: T,
    is_descending: bool,
    is_end: bool,
) -> usize {
    *hint = find_partition_point_with_hint(non_null, *hint, |cand| match (is_descending, is_end) {
        (false, false) => cand < target,
        (false, true) => cand <= target,
        (true, false) => cand > target,
        (true, true) => cand >= target,
    });
    lo + *hint
}

fn split_null_and_non_null_ranges(
    n: usize,
    null_count: usize,
    nulls_first: bool,
) -> (Range<usize>, Range<usize>) {
    if null_count == 0 {
        (0..0, 0..n)
    } else if null_count >= n {
        (0..n, 0..0)
    } else if nulls_first {
        (0..null_count, null_count..n)
    } else {
        let split = n.saturating_sub(null_count);
        (split..n, 0..split)
    }
}

fn find_first_after_key_typed<P: ArrowPrimitiveType>(
    order_array: &dyn Array,
    last_key: Option<i64>,
    sort_options: SortOptions,
) -> Result<usize>
where
    P::Native: Copy + Ord + Into<i64>,
{
    let order = order_array.as_primitive_opt::<P>().ok_or_else(|| {
        exec_datafusion_err!("unexpected RANGE order_by type {}", order_array.data_type())
    })?;
    let values = order.values().as_ref();
    let n = values.len();
    let (_, non_null_range) =
        split_null_and_non_null_ranges(n, order.null_count(), sort_options.nulls_first);
    match last_key {
        None => Ok(if sort_options.nulls_first {
            non_null_range.start
        } else {
            n
        }),
        Some(last_v) => {
            let non_null_slice = values.get(non_null_range.clone()).ok_or_else(|| {
                internal_datafusion_err!("RANGE window non-null slice out of bounds")
            })?;
            let offset = if sort_options.descending {
                non_null_slice.partition_point(|&cand| cand.into() >= last_v)
            } else {
                non_null_slice.partition_point(|&cand| cand.into() <= last_v)
            };
            Ok(non_null_range.start + offset)
        }
    }
}

fn find_first_after_key(
    order_array: &dyn Array,
    last_key: Option<i64>,
    sort_options: SortOptions,
) -> Result<usize> {
    match order_array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            find_first_after_key_typed::<TimestampSecondType>(order_array, last_key, sort_options)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => find_first_after_key_typed::<
            TimestampMillisecondType,
        >(
            order_array, last_key, sort_options
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => find_first_after_key_typed::<
            TimestampMicrosecondType,
        >(
            order_array, last_key, sort_options
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => find_first_after_key_typed::<
            TimestampNanosecondType,
        >(
            order_array, last_key, sort_options
        ),
        DataType::Date32 => {
            find_first_after_key_typed::<Date32Type>(order_array, last_key, sort_options)
        }
        DataType::Date64 => {
            find_first_after_key_typed::<Date64Type>(order_array, last_key, sort_options)
        }
        other => exec_err!("unsupported temporal RANGE ORDER BY type: {other}"),
    }
}

struct FrameBatchPlan {
    ranges: Vec<Range<usize>>,
    last_key: Option<i64>,
    safe_floor: usize,
}

fn backward_tz_slack_ticks(dt: &DataType) -> i64 {
    match dt {
        DataType::Timestamp(TimeUnit::Second, Some(_)) => MAX_TZ_SWING_SECONDS,
        DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => MAX_TZ_SWING_SECONDS * 1_000,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => MAX_TZ_SWING_SECONDS * 1_000_000,
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => MAX_TZ_SWING_SECONDS * 1_000_000_000,
        _ => 0,
    }
}

fn compute_ranges_typed<P: ArrowPrimitiveType>(
    order_array: &dyn Array,
    start_array: Option<&dyn Array>,
    end_array: Option<&dyn Array>,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
    sort_options: SortOptions,
    eval_window: Range<usize>,
) -> Result<FrameBatchPlan>
where
    P::Native: Copy + Ord + Into<i64>,
{
    let order = order_array.as_primitive_opt::<P>().ok_or_else(|| {
        exec_datafusion_err!("unexpected RANGE order_by type {}", order_array.data_type())
    })?;
    let start_arr: Option<&PrimitiveArray<P>> = start_array
        .map(|a| {
            a.as_primitive_opt::<P>().ok_or_else(|| {
                exec_datafusion_err!(
                    "RANGE start_bound type {} does not match order_by type {}",
                    a.data_type(),
                    order_array.data_type()
                )
            })
        })
        .transpose()?;
    let end_arr: Option<&PrimitiveArray<P>> = end_array
        .map(|a| {
            a.as_primitive_opt::<P>().ok_or_else(|| {
                exec_datafusion_err!(
                    "RANGE end_bound type {} does not match order_by type {}",
                    a.data_type(),
                    order_array.data_type()
                )
            })
        })
        .transpose()?;

    let values = order.values().as_ref();
    let start_vals = start_arr.map(|a| a.values().as_ref());
    let end_vals = end_arr.map(|a| a.values().as_ref());

    let n = values.len();
    let is_descending = sort_options.descending;
    let (null_range, non_null_range) =
        split_null_and_non_null_ranges(n, order.null_count(), sort_options.nulls_first);

    let non_null_slice = values
        .get(non_null_range.clone())
        .ok_or_else(|| internal_datafusion_err!("RANGE window non-null slice out of bounds"))?;
    let lo = non_null_range.start;
    let mut start_hint = 0usize;
    let mut end_hint = 0usize;
    let mut ranges = Vec::with_capacity(eval_window.len());
    let mut last_key: Option<i64> = None;
    let mut last_cur_start = 0usize;
    let mut last_start_target_i64: Option<i64> = None;

    for idx in eval_window {
        if order.is_null(idx) {
            let cur_start = match start_bound {
                RangeBoundMode::Unbounded => 0,
                RangeBoundMode::CurrentRow | RangeBoundMode::Expr => null_range.start,
            };
            let cur_end = match end_bound {
                RangeBoundMode::Unbounded => n,
                RangeBoundMode::CurrentRow | RangeBoundMode::Expr => null_range.end,
            };
            ranges.push(cur_start.min(cur_end)..cur_end);
            last_key = None;
            last_cur_start = cur_start;
            last_start_target_i64 = None;
            continue;
        }

        let cur_val = *values.get(idx).ok_or_else(|| {
            internal_datafusion_err!("RANGE window row index {idx} out of bounds ({n})")
        })?;
        last_key = Some(cur_val.into());

        let cur_start = match start_bound {
            RangeBoundMode::Unbounded => {
                last_start_target_i64 = None;
                0
            }
            RangeBoundMode::CurrentRow => {
                last_start_target_i64 = None;
                find_bound_index(
                    non_null_slice,
                    lo,
                    &mut start_hint,
                    cur_val,
                    is_descending,
                    false,
                )
            }
            RangeBoundMode::Expr => {
                let Some(arr) = start_arr else {
                    return internal_err!("missing start_bound array");
                };
                if arr.is_null(idx) {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow in RANGE window start bound"
                    );
                }
                let target = *start_vals
                    .and_then(|s| s.get(idx))
                    .ok_or_else(|| internal_datafusion_err!("start_bound index out of bounds"))?;
                last_start_target_i64 = Some(target.into());
                find_bound_index(
                    non_null_slice,
                    lo,
                    &mut start_hint,
                    target,
                    is_descending,
                    false,
                )
            }
        };
        last_cur_start = cur_start;

        let cur_end = match end_bound {
            RangeBoundMode::Unbounded => n,
            RangeBoundMode::CurrentRow => find_bound_index(
                non_null_slice,
                lo,
                &mut end_hint,
                cur_val,
                is_descending,
                true,
            ),
            RangeBoundMode::Expr => {
                let Some(arr) = end_arr else {
                    return internal_err!("missing end_bound array");
                };
                if arr.is_null(idx) {
                    return exec_err!(
                        "[DATETIME_OVERFLOW] Datetime operation overflow in RANGE window end bound"
                    );
                }
                let target = *end_vals
                    .and_then(|s| s.get(idx))
                    .ok_or_else(|| internal_datafusion_err!("end_bound index out of bounds"))?;
                find_bound_index(
                    non_null_slice,
                    lo,
                    &mut end_hint,
                    target,
                    is_descending,
                    true,
                )
            }
        };

        ranges.push(cur_start.min(cur_end)..cur_end);
    }

    let safe_floor = if last_key.is_none() {
        0
    } else {
        match start_bound {
            RangeBoundMode::Unbounded => 0,
            RangeBoundMode::CurrentRow => last_cur_start,
            RangeBoundMode::Expr => match last_start_target_i64 {
                None => 0,
                Some(target_i64) => {
                    let slack = backward_tz_slack_ticks(order_array.data_type());
                    if slack == 0 {
                        last_cur_start
                    } else if is_descending {
                        let safe_target = target_i64.saturating_add(slack);
                        lo + non_null_slice.partition_point(|&cand| cand.into() > safe_target)
                    } else {
                        let safe_target = target_i64.saturating_sub(slack);
                        lo + non_null_slice.partition_point(|&cand| cand.into() < safe_target)
                    }
                }
            },
        }
    };

    Ok(FrameBatchPlan {
        ranges,
        last_key,
        safe_floor,
    })
}

fn calculate_temporal_range_frames(
    order_array: &dyn Array,
    start_array: Option<&dyn Array>,
    end_array: Option<&dyn Array>,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
    sort_options: SortOptions,
    eval_window: Range<usize>,
) -> Result<FrameBatchPlan> {
    macro_rules! dispatch {
        ($T:ty) => {
            compute_ranges_typed::<$T>(
                order_array,
                start_array,
                end_array,
                start_bound,
                end_bound,
                sort_options,
                eval_window,
            )
        };
    }
    match order_array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => dispatch!(TimestampSecondType),
        DataType::Timestamp(TimeUnit::Millisecond, _) => dispatch!(TimestampMillisecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => dispatch!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => dispatch!(TimestampNanosecondType),
        DataType::Date32 => dispatch!(Date32Type),
        DataType::Date64 => dispatch!(Date64Type),
        other => exec_err!("unsupported temporal RANGE ORDER BY type: {other}"),
    }
}

fn apply_accumulator_slice(
    accumulator: &mut dyn Accumulator,
    values: &[ArrayRef],
    filter_mask: Option<&BooleanArray>,
    start: usize,
    len: usize,
    retract: bool,
    scratch: &mut Vec<ArrayRef>,
) -> Result<()> {
    if len == 0 {
        return Ok(());
    }
    scratch.clear();
    if let Some(mask) = filter_mask {
        let mask_slice = mask.slice(start, len);
        let active_rows = mask_slice.true_count();
        if active_rows == 0 {
            return Ok(());
        }
        if active_rows == len {
            for arr in values {
                scratch.push(arr.slice(start, len));
            }
        } else {
            for arr in values {
                scratch.push(arrow_filter(&arr.slice(start, len), &mask_slice)?);
            }
        }
    } else {
        for arr in values {
            scratch.push(arr.slice(start, len));
        }
    }
    if retract {
        accumulator.retract_batch(scratch)
    } else {
        accumulator.update_batch(scratch)
    }
}

fn evaluate_aggregate_over_ranges(
    aggregate: &AggregateFunctionExpr,
    state: &mut AggregateStreamState,
    values: &[ArrayRef],
    ranges: &[Range<usize>],
    filter_mask: Option<&BooleanArray>,
) -> Result<ArrayRef> {
    if ranges.is_empty() {
        return Ok(new_empty_array(aggregate.field().data_type()));
    }

    let mut results = Vec::with_capacity(ranges.len());
    let mut scratch = Vec::with_capacity(values.len());

    for cur_range in ranges {
        if cur_range.start == cur_range.end {
            if let AggregateEvalMode::Sliding(acc) = &mut state.mode
                && !state.last_range.is_empty()
            {
                *acc = aggregate.create_sliding_accumulator()?;
            }
            if !matches!(state.mode, AggregateEvalMode::Expanding(_)) {
                state.last_range = 0..0;
                state.last_eval = None;
            }
            results.push(aggregate.default_value(aggregate.field().data_type())?);
            continue;
        }
        if let Some((prev_r, prev_v)) = &state.last_eval
            && prev_r == cur_range
        {
            results.push(prev_v.clone());
            continue;
        }

        let val = match &mut state.mode {
            AggregateEvalMode::Expanding(acc) => {
                if cur_range.end > state.last_range.end {
                    apply_accumulator_slice(
                        acc.as_mut(),
                        values,
                        filter_mask,
                        state.last_range.end,
                        cur_range.end - state.last_range.end,
                        false,
                        &mut scratch,
                    )?;
                    state.last_range = 0..cur_range.end;
                }
                acc.evaluate()?
            }
            AggregateEvalMode::Sliding(acc) => {
                // Check BOTH start and end monotonicity: DST fall-back can shrink either bound,
                // in which case we reset and rebuild in forward order (valid intentional deviation
                // fixing JVM Spark's one-way WindowFunctionFrame iterator bug).
                if state.last_range.is_empty()
                    || cur_range.start < state.last_range.start
                    || cur_range.end < state.last_range.end
                    || cur_range.start >= state.last_range.end
                {
                    if !state.last_range.is_empty() {
                        *acc = aggregate.create_sliding_accumulator()?;
                    }
                    apply_accumulator_slice(
                        acc.as_mut(),
                        values,
                        filter_mask,
                        cur_range.start,
                        cur_range.end - cur_range.start,
                        false,
                        &mut scratch,
                    )?;
                } else {
                    // Update BEFORE retracting to match DataFusion's SlidingAggregateWindowExpr
                    // and avoid transiently emptying filtered sliding windows.
                    if cur_range.end > state.last_range.end {
                        apply_accumulator_slice(
                            acc.as_mut(),
                            values,
                            filter_mask,
                            state.last_range.end,
                            cur_range.end - state.last_range.end,
                            false,
                            &mut scratch,
                        )?;
                    }
                    if cur_range.start > state.last_range.start {
                        apply_accumulator_slice(
                            acc.as_mut(),
                            values,
                            filter_mask,
                            state.last_range.start,
                            cur_range.start - state.last_range.start,
                            true,
                            &mut scratch,
                        )?;
                    }
                }
                state.last_range = cur_range.clone();
                acc.evaluate()?
            }
            AggregateEvalMode::Fresh => {
                let mut acc = aggregate.create_accumulator()?;
                apply_accumulator_slice(
                    acc.as_mut(),
                    values,
                    filter_mask,
                    cur_range.start,
                    cur_range.end - cur_range.start,
                    false,
                    &mut scratch,
                )?;
                state.last_range = cur_range.clone();
                acc.evaluate()?
            }
        };

        state.last_eval = Some((cur_range.clone(), val.clone()));
        results.push(val);
    }

    ScalarValue::iter_to_array(results)
}
