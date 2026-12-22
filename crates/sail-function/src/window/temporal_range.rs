// SPDX-License-Identifier: Apache-2.0

//! Schema-free Spark-compatible user-defined window function ([`SparkTemporalRangeUdwf`]) for
//! temporal (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`, `Date32`, `Date64`) `RANGE` window frames with
//! finite offset bounds.
//!
//! Boundary expressions (`order_expr ± offset`) are pre-bound by `RewriteTemporalRangeWindows`
//! using Sail's own scalar temporal arithmetic expressions, keeping this UDWF completely
//! schema-free and timezone-free. Arguments are packed in order:
//! `[inner_args..., order_expr, start_bound_expr?, end_bound_expr?, filter_expr?]`.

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
    pub const fn tail_arg_count(&self) -> usize {
        1 + (matches!(self.start_bound, RangeBoundMode::Expr) as usize)
            + (matches!(self.end_bound, RangeBoundMode::Expr) as usize)
            + (self.has_filter as usize)
    }
}

/// User-defined window function evaluating Spark temporal `RANGE` frames inside native
/// DataFusion `WindowAggExec`.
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
                (TemporalRangeEvaluatorInner::Aggregate(aggregate), field)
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
enum TemporalRangeEvaluatorInner {
    Aggregate(Arc<AggregateFunctionExpr>),
    WindowUdf(Box<dyn PartitionEvaluator>),
}

#[derive(Debug)]
struct SparkTemporalRangeEvaluator {
    inner: TemporalRangeEvaluatorInner,
    output_field: FieldRef,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
    sort_options: SortOptions,
    has_filter: bool,
}

impl SparkTemporalRangeEvaluator {
    #[inline]
    const fn tail_len(&self) -> usize {
        1 + (matches!(self.start_bound, RangeBoundMode::Expr) as usize)
            + (matches!(self.end_bound, RangeBoundMode::Expr) as usize)
            + (self.has_filter as usize)
    }
}

impl PartitionEvaluator for SparkTemporalRangeEvaluator {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        if num_rows == 0 {
            return Ok(new_empty_array(self.output_field.data_type()));
        }
        // Index from the tail so WindowUDFs that omit constant args from `expressions()` (e.g.
        // `NthValue`) still locate `[order_expr, start_bound?, end_bound?, filter?]` accurately.
        let tail_len = self.tail_len();
        let order_idx = values.len().checked_sub(tail_len).ok_or_else(|| {
            internal_datafusion_err!(
                "spark_temporal_range received {} evaluated values, expected at least {tail_len}",
                values.len()
            )
        })?;
        let inner_values = values
            .get(..order_idx)
            .ok_or_else(|| internal_datafusion_err!("inner values slice out of bounds"))?;
        let mut cursor = order_idx;
        let order_array = values
            .get(cursor)
            .ok_or_else(|| internal_datafusion_err!("missing order_by array"))?;
        cursor += 1;

        let start_array = if self.start_bound == RangeBoundMode::Expr {
            let arr = values
                .get(cursor)
                .ok_or_else(|| internal_datafusion_err!("missing start_bound array"))?;
            cursor += 1;
            Some(arr)
        } else {
            None
        };
        let end_array = if self.end_bound == RangeBoundMode::Expr {
            let arr = values
                .get(cursor)
                .ok_or_else(|| internal_datafusion_err!("missing end_bound array"))?;
            cursor += 1;
            Some(arr)
        } else {
            None
        };
        let raw_filter = if self.has_filter {
            Some(
                values
                    .get(cursor)
                    .ok_or_else(|| internal_datafusion_err!("missing window FILTER array"))?,
            )
        } else {
            None
        };

        // Upfront length validation across all input arrays eliminates any risk of panicking
        // inside `Array::slice`.
        if order_array.len() != num_rows {
            return internal_err!(
                "spark_temporal_range order_by length {} != partition num_rows {num_rows}",
                order_array.len()
            );
        }
        if let Some(arr) = start_array
            && arr.len() != num_rows
        {
            return internal_err!(
                "spark_temporal_range start_bound length {} != partition num_rows {num_rows}",
                arr.len()
            );
        }
        if let Some(arr) = end_array
            && arr.len() != num_rows
        {
            return internal_err!(
                "spark_temporal_range end_bound length {} != partition num_rows {num_rows}",
                arr.len()
            );
        }
        for (i, arr) in inner_values.iter().enumerate() {
            if arr.len() != num_rows {
                return internal_err!(
                    "spark_temporal_range inner arg {i} length {} != partition num_rows {num_rows}",
                    arr.len()
                );
            }
        }
        if let Some(arr) = raw_filter
            && arr.len() != num_rows
        {
            return internal_err!(
                "spark_temporal_range FILTER array length {} != partition num_rows {num_rows}",
                arr.len()
            );
        }

        let ranges = calculate_temporal_range_frames(
            order_array.as_ref(),
            start_array.map(ArrayRef::as_ref),
            end_array.map(ArrayRef::as_ref),
            self.start_bound,
            self.end_bound,
            self.sort_options,
        )?;

        match &mut self.inner {
            TemporalRangeEvaluatorInner::Aggregate(aggregate) => {
                let filter_arr = match raw_filter {
                    Some(raw) => {
                        let bool_arr = if raw.data_type() == &DataType::Null {
                            Arc::new(BooleanArray::new_null(num_rows)) as ArrayRef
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
                evaluate_aggregate_over_ranges(aggregate, inner_values, &ranges, filter_mask)
            }
            TemporalRangeEvaluatorInner::WindowUdf(evaluator) => {
                evaluator.evaluate_ranges(inner_values, &ranges)
            }
        }
    }

    fn uses_window_frame(&self) -> bool {
        false
    }

    fn supports_bounded_execution(&self) -> bool {
        false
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

fn compute_ranges_typed<P: ArrowPrimitiveType>(
    order_array: &dyn Array,
    start_array: Option<&dyn Array>,
    end_array: Option<&dyn Array>,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
    sort_options: SortOptions,
) -> Result<Vec<Range<usize>>>
where
    P::Native: Copy + Ord,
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
    let null_count = order.null_count();
    let is_descending = sort_options.descending;
    let (null_range, non_null_range) = if null_count == 0 {
        (0..0, 0..n)
    } else if null_count >= n {
        (0..n, 0..0)
    } else if sort_options.nulls_first {
        (0..null_count, null_count..n)
    } else {
        let split = n.saturating_sub(null_count);
        (split..n, 0..split)
    };

    let non_null_slice = values
        .get(non_null_range.clone())
        .ok_or_else(|| internal_datafusion_err!("RANGE window non-null slice out of bounds"))?;
    let lo = non_null_range.start;
    let mut start_hint = 0usize;
    let mut end_hint = 0usize;
    let mut ranges = Vec::with_capacity(n);

    for idx in 0..n {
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
            continue;
        }

        let cur_val = *values.get(idx).ok_or_else(|| {
            internal_datafusion_err!("RANGE window row index {idx} out of bounds ({n})")
        })?;

        let cur_start = match start_bound {
            RangeBoundMode::Unbounded => 0,
            RangeBoundMode::CurrentRow => find_bound_index(
                non_null_slice,
                lo,
                &mut start_hint,
                cur_val,
                is_descending,
                false,
            ),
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

    Ok(ranges)
}

fn calculate_temporal_range_frames(
    order_array: &dyn Array,
    start_array: Option<&dyn Array>,
    end_array: Option<&dyn Array>,
    start_bound: RangeBoundMode,
    end_bound: RangeBoundMode,
    sort_options: SortOptions,
) -> Result<Vec<Range<usize>>> {
    match order_array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => compute_ranges_typed::<TimestampSecondType>(
            order_array,
            start_array,
            end_array,
            start_bound,
            end_bound,
            sort_options,
        ),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            compute_ranges_typed::<TimestampMillisecondType>(
                order_array,
                start_array,
                end_array,
                start_bound,
                end_bound,
                sort_options,
            )
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            compute_ranges_typed::<TimestampMicrosecondType>(
                order_array,
                start_array,
                end_array,
                start_bound,
                end_bound,
                sort_options,
            )
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            compute_ranges_typed::<TimestampNanosecondType>(
                order_array,
                start_array,
                end_array,
                start_bound,
                end_bound,
                sort_options,
            )
        }
        DataType::Date32 => compute_ranges_typed::<Date32Type>(
            order_array,
            start_array,
            end_array,
            start_bound,
            end_bound,
            sort_options,
        ),
        DataType::Date64 => compute_ranges_typed::<Date64Type>(
            order_array,
            start_array,
            end_array,
            start_bound,
            end_bound,
            sort_options,
        ),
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

enum AggregateEvalMode {
    Expanding(Box<dyn Accumulator>),
    Sliding(Box<dyn Accumulator>),
    Fresh,
}

fn evaluate_aggregate_over_ranges(
    aggregate: &AggregateFunctionExpr,
    values: &[ArrayRef],
    ranges: &[Range<usize>],
    filter_mask: Option<&BooleanArray>,
) -> Result<ArrayRef> {
    if ranges.is_empty() {
        return Ok(new_empty_array(aggregate.field().data_type()));
    }
    let is_expanding = ranges.iter().all(|r| r.start == 0)
        && ranges
            .windows(2)
            .all(|w| matches!(w, [a, b] if a.end <= b.end));

    let mut mode = if is_expanding {
        AggregateEvalMode::Expanding(aggregate.create_accumulator()?)
    } else if let Ok(acc) = aggregate.create_sliding_accumulator()
        && acc.supports_retract_batch()
    {
        AggregateEvalMode::Sliding(acc)
    } else {
        AggregateEvalMode::Fresh
    };

    let mut results = Vec::with_capacity(ranges.len());
    let mut scratch = Vec::with_capacity(values.len());
    let mut last_range = 0..0;
    let mut last_eval: Option<(Range<usize>, ScalarValue)> = None;

    for cur_range in ranges {
        if cur_range.start == cur_range.end {
            if let AggregateEvalMode::Sliding(acc) = &mut mode
                && !last_range.is_empty()
            {
                *acc = aggregate.create_sliding_accumulator()?;
            }
            if !matches!(mode, AggregateEvalMode::Expanding(_)) {
                last_range = 0..0;
                last_eval = None;
            }
            results.push(aggregate.default_value(aggregate.field().data_type())?);
            continue;
        }
        if let Some((prev_r, prev_v)) = &last_eval
            && prev_r == cur_range
        {
            results.push(prev_v.clone());
            continue;
        }

        let val = match &mut mode {
            AggregateEvalMode::Expanding(acc) => {
                if cur_range.end > last_range.end {
                    apply_accumulator_slice(
                        acc.as_mut(),
                        values,
                        filter_mask,
                        last_range.end,
                        cur_range.end - last_range.end,
                        false,
                        &mut scratch,
                    )?;
                }
                acc.evaluate()?
            }
            AggregateEvalMode::Sliding(acc) => {
                // Check BOTH start and end monotonicity: DST fall-back can shrink either bound,
                // in which case we reset and rebuild in forward order (valid intentional deviation
                // fixing JVM Spark's one-way WindowFunctionFrame iterator bug).
                if last_range.is_empty()
                    || cur_range.start < last_range.start
                    || cur_range.end < last_range.end
                    || cur_range.start >= last_range.end
                {
                    if !last_range.is_empty() {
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
                    if cur_range.end > last_range.end {
                        apply_accumulator_slice(
                            acc.as_mut(),
                            values,
                            filter_mask,
                            last_range.end,
                            cur_range.end - last_range.end,
                            false,
                            &mut scratch,
                        )?;
                    }
                    if cur_range.start > last_range.start {
                        apply_accumulator_slice(
                            acc.as_mut(),
                            values,
                            filter_mask,
                            last_range.start,
                            cur_range.start - last_range.start,
                            true,
                            &mut scratch,
                        )?;
                    }
                }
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
                acc.evaluate()?
            }
        };

        last_range = cur_range.clone();
        last_eval = Some((cur_range.clone(), val.clone()));
        results.push(val);
    }

    ScalarValue::iter_to_array(results)
}
