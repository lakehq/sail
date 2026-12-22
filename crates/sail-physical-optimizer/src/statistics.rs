// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, IntervalUnit, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, JoinType, Result, ScalarValue, Statistics};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal, TryCastExpr};
use datafusion::physical_expr::window::StandardWindowExpr;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsRegistry, StatisticsResult,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec, WindowUDFExpr};
use datafusion::physical_plan::{ExecutionPlan, WindowExpr};

/// Conservative selectivity factor applied when a `HashJoinExec` has a residual
/// non-equi filter predicate, which DataFusion's built-in join statistics ignore.
const JOIN_FILTER_SELECTIVITY: f64 = 0.25;

/// Conservative minimum survival ratio for `LeftAnti` / `RightAnti` hash joins.
/// DataFusion's built-in anti-join estimator computes `outer_rows.saturating_sub(semi)`,
/// where `semi` uses `[min, max]` key ranges (an NDV upper bound). When the filtering
/// side spans a comparable key range (e.g. returns vs sales, or sales vs customer),
/// `semi` reaches `outer_rows` and collapses the anti-join estimate to `0` rows / `0` bytes,
/// tricking `JoinSelection` into broadcasting huge downstream tables via `CollectLeft`.
const ANTI_JOIN_MIN_SELECTIVITY: f64 = 0.5;

/// Default per-column width estimate (in bytes) for variable-length types when
/// byte statistics are absent.
const DEFAULT_VARIABLE_WIDTH_BYTES: usize = 32;

/// Creates the default Sail [`StatisticsRegistry`] with custom providers for
/// window byte-size preservation, `ROW_NUMBER` top-K filters, grouped
/// aggregates, and hash joins.
///
/// All providers emit [`Precision::Inexact`] estimates so correctness-sensitive
/// optimizer rules (e.g. `AggregateStatistics`, `LimitPushdown`) never treat
/// estimated values as exact.
pub fn sail_statistics_registry() -> StatisticsRegistry {
    let mut registry = StatisticsRegistry::new();
    registry.register(Arc::new(WindowStatisticsProvider));
    registry.register(Arc::new(WindowRankFilterStatisticsProvider));
    registry.register(Arc::new(AggregateStatisticsProvider));
    registry.register(Arc::new(HashJoinStatisticsProvider));
    registry
}

/// Preserves `total_byte_size` across `BoundedWindowAggExec` and
/// `WindowAggExec` during the single bottom-up statistics walk so downstream
/// filters do not need to recompute window-input statistics recursively.
#[derive(Debug, Default)]
struct WindowStatisticsProvider;

impl StatisticsProvider for WindowStatisticsProvider {
    fn matches(&self, plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<BoundedWindowAggExec>().is_some()
            || plan.downcast_ref::<WindowAggExec>().is_some()
    }

    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let Some(child_ext) = child_stats.first() else {
            return Ok(StatisticsResult::Delegate);
        };
        let child_base = child_ext.base_arc();
        let mut base = plan
            .statistics_from_inputs(&[Arc::clone(child_base)], &StatisticsArgs::new())?
            .as_ref()
            .clone();
        if base.total_byte_size.get_value().is_some() {
            return Ok(StatisticsResult::Delegate);
        }
        let Some(&rows) = base.num_rows.get_value() else {
            return Ok(StatisticsResult::Delegate);
        };
        let schema = plan.schema();
        let input_cols = plan
            .children()
            .first()
            .map_or(child_base.column_statistics.len(), |c| {
                c.schema().fields().len()
            });
        let bytes = if schema_is_fixed_width(&schema) {
            rows.saturating_mul(estimated_row_width(&schema))
        } else if let Some(&in_bytes) = child_base.total_byte_size.get_value() {
            let Some(extra_width) = schema
                .fields()
                .iter()
                .skip(input_cols)
                .try_fold(0usize, |acc, f| {
                    fixed_data_type_width(f.data_type()).map(|w| acc.saturating_add(w))
                })
            else {
                return Ok(StatisticsResult::Delegate);
            };
            in_bytes.saturating_add(rows.saturating_mul(extra_width))
        } else {
            return Ok(StatisticsResult::Delegate);
        };
        base.total_byte_size = Precision::Inexact(bytes);
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(base)))
    }
}

/// Estimates row count and byte size for `FilterExec` predicates that bound a
/// `ROW_NUMBER()` window column, such as `WHERE rn <= 10` or
/// `WHERE CAST(rn AS INT) < 11`.
///
/// Restricted strictly to `ROW_NUMBER()` (which guarantees at most `K` rows
/// per partition without tie-expansion risk) and operates purely on
/// `child_stats` from the single bottom-up walk without recursive subtree
/// recomputation.
#[derive(Debug, Default)]
struct WindowRankFilterStatisticsProvider;

impl StatisticsProvider for WindowRankFilterStatisticsProvider {
    fn matches(&self, plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<FilterExec>().is_some()
    }

    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let Some(filter) = plan.downcast_ref::<FilterExec>() else {
            return Ok(StatisticsResult::Delegate);
        };
        let candidates = extract_rank_upper_bounds(filter.predicate());
        if candidates.is_empty() {
            return Ok(StatisticsResult::Delegate);
        }

        let child_base = child_stats
            .first()
            .map(|s| s.base_arc())
            .cloned()
            .unwrap_or_else(|| Arc::new(Statistics::new_unknown(&filter.input().schema())));
        let child_schema = filter.input().schema();

        let mut best_cap: Option<usize> = None;
        for (col_idx, limit_n) in candidates {
            let Some((window_expr, input_to_child_map)) =
                find_row_number_window_expr(filter.input(), col_idx)
            else {
                continue;
            };

            let partition_by = window_expr.partition_by();
            let estimated_cap = if partition_by.is_empty() {
                Some(limit_n)
            } else {
                estimate_partition_count(
                    partition_by,
                    &input_to_child_map,
                    child_base.as_ref(),
                    &child_schema,
                )
                .map(|partitions| limit_n.saturating_mul(partitions))
            };

            if let Some(cap) = estimated_cap {
                best_cap = Some(match best_cap {
                    Some(prev) => prev.min(cap),
                    None => cap,
                });
            }
        }

        let Some(cap) = best_cap else {
            return Ok(StatisticsResult::Delegate);
        };

        let input_rows = child_base.num_rows.get_value().copied();
        let output_rows = match input_rows {
            Some(rows) => rows.min(cap),
            None => cap,
        };

        let schema = filter.schema();
        let mut base = filter
            .statistics_from_inputs(&[Arc::clone(&child_base)], &StatisticsArgs::new())?
            .as_ref()
            .clone();

        // Only tighten the estimate when our window bound is smaller than the
        // built-in filter estimate (or when the built-in estimate is absent).
        if let Some(&builtin_rows) = base.num_rows.get_value()
            && builtin_rows <= output_rows
        {
            return Ok(StatisticsResult::Delegate);
        }

        base.num_rows = Precision::Inexact(output_rows);
        base.total_byte_size =
            Precision::Inexact(scale_byte_size(&child_base, output_rows, &schema));
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(base)))
    }
}

/// Estimates row count and byte size for grouped `AggregateExec` nodes when
/// grouping columns lack `distinct_count` statistics.
#[derive(Debug, Default)]
struct AggregateStatisticsProvider;

impl StatisticsProvider for AggregateStatisticsProvider {
    fn matches(&self, plan: &dyn ExecutionPlan) -> bool {
        let Some(agg) = plan.downcast_ref::<AggregateExec>() else {
            return false;
        };
        matches!(
            agg.mode(),
            AggregateMode::Final
                | AggregateMode::FinalPartitioned
                | AggregateMode::Single
                | AggregateMode::SinglePartitioned
        ) && agg.group_expr().is_single()
            && !agg.group_expr().expr().is_empty()
    }

    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let Some(agg) = plan.downcast_ref::<AggregateExec>() else {
            return Ok(StatisticsResult::Delegate);
        };
        let Some(child_ext) = child_stats.first() else {
            return Ok(StatisticsResult::Delegate);
        };
        let child_base = child_ext.base_arc();
        let Some(&input_rows) = child_base.num_rows.get_value() else {
            return Ok(StatisticsResult::Delegate);
        };
        if input_rows <= 1 {
            return Ok(StatisticsResult::Delegate);
        }

        // If DataFusion's built-in estimation already narrowed the row count
        // using explicit `distinct_count` or limit, delegate to it.
        let mut base = agg
            .statistics_from_inputs(&[Arc::clone(child_base)], &StatisticsArgs::new())?
            .as_ref()
            .clone();
        if let Some(&builtin_rows) = base.num_rows.get_value()
            && builtin_rows < input_rows
        {
            return Ok(StatisticsResult::Delegate);
        }

        let child_schema = agg.input().schema();
        // Compute an upper bound on distinct groups from column domain bounds
        // (`distinct_count` or integer/date `[min, max]`), conservatively
        // including the NULL group whenever a grouping column may contain NULLs.
        let mut domain_product: Option<usize> = Some(1);
        for (expr, _) in agg.group_expr().expr() {
            let Some(col) = expr.downcast_ref::<Column>() else {
                domain_product = None;
                break;
            };
            let Some(col_stats) = child_base.column_statistics.get(col.index()) else {
                domain_product = None;
                break;
            };
            let Some(bound) = column_domain_bound(col_stats) else {
                domain_product = None;
                break;
            };
            let null_adj = null_group_adjustment(col_stats, child_schema.fields().get(col.index()));
            domain_product =
                domain_product.map(|acc| acc.saturating_mul(bound.saturating_add(null_adj)));
        }

        let output_rows = match domain_product {
            Some(bound) if bound < input_rows => bound.max(1),
            _ => input_rows,
        };
        let output_rows = if let Some(limit) = agg.limit_options().as_ref().map(|lo| lo.limit) {
            output_rows.min(limit)
        } else {
            output_rows
        };

        let schema = agg.schema();
        let fixed_width = schema_is_fixed_width(&schema);
        let schema_bytes = output_rows.saturating_mul(estimated_row_width(&schema));

        // Only compute byte estimates from schema width when the output schema
        // is strictly fixed-width. Variable-width aggregates (e.g.
        // `collect_list`, `array_agg`, or large string keys) can retain input
        // payload bytes even when the group count decreases, so preserve
        // existing byte stats.
        let new_bytes = if fixed_width {
            match base.total_byte_size.get_value() {
                Some(&builtin_bytes)
                    if output_rows < input_rows || schema_bytes != builtin_bytes =>
                {
                    Some(schema_bytes)
                }
                Some(_) => None,
                None if output_rows < input_rows => Some(schema_bytes),
                None => None,
            }
        } else {
            None
        };

        if output_rows == input_rows && new_bytes.is_none() {
            return Ok(StatisticsResult::Delegate);
        }

        base.num_rows = Precision::Inexact(output_rows);
        if let Some(bytes) = new_bytes {
            base.total_byte_size = Precision::Inexact(bytes);
        }
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(base)))
    }
}

/// Completes `HashJoinExec` statistics by:
/// 1. Flooring inexact `LeftAnti` / `RightAnti` row estimates at a conservative
///    fraction of the outer side (`ANTI_JOIN_MIN_SELECTIVITY`) so DataFusion's
///    `outer_rows.saturating_sub(semi)` cannot collapse to `0` and trigger
///    `CollectLeft` broadcasts on large tables.
/// 2. Applying a conservative selectivity factor when the join carries a
///    residual non-equi `filter`, which DataFusion's built-in estimator ignores.
/// 3. Computing `total_byte_size` from child byte widths and output schema
///    width when DataFusion leaves `total_byte_size` as [`Precision::Absent`],
///    so `JoinSelection` compares byte sizes consistently and uses the
///    byte-based `CollectLeft` threshold rather than falling back to the
///    row-count cap.
#[derive(Debug, Default)]
struct HashJoinStatisticsProvider;

impl StatisticsProvider for HashJoinStatisticsProvider {
    fn matches(&self, plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<HashJoinExec>().is_some()
    }

    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        child_stats: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
            return Ok(StatisticsResult::Delegate);
        };
        if child_stats.len() < 2 {
            return Ok(StatisticsResult::Delegate);
        }

        let input_bases = [
            Arc::clone(child_stats[0].base_arc()),
            Arc::clone(child_stats[1].base_arc()),
        ];
        let mut base = join
            .statistics_from_inputs(&input_bases, &StatisticsArgs::new())?
            .as_ref()
            .clone();

        let Some(&rows) = base.num_rows.get_value() else {
            return Ok(StatisticsResult::Delegate);
        };

        let mut adjusted_rows = rows;
        let mut modified = false;

        if matches!(join.join_type(), JoinType::LeftAnti | JoinType::RightAnti)
            && matches!(base.num_rows, Precision::Inexact(_))
        {
            let (outer_base, inner_base) = if *join.join_type() == JoinType::LeftAnti {
                (&input_bases[0], &input_bases[1])
            } else {
                (&input_bases[1], &input_bases[0])
            };
            if let (Some(&outer_rows), Some(&inner_rows)) = (
                outer_base.num_rows.get_value(),
                inner_base.num_rows.get_value(),
            ) && outer_rows > 0
                && inner_rows > 0
            {
                let min_rows = ((outer_rows as f64) * ANTI_JOIN_MIN_SELECTIVITY)
                    .ceil()
                    .min(outer_rows as f64) as usize;
                if adjusted_rows < min_rows {
                    adjusted_rows = min_rows;
                    base.num_rows = Precision::Inexact(adjusted_rows);
                    modified = true;
                }
            }
        }

        if join.filter().is_some()
            && rows > 0
            && matches!(
                join.join_type(),
                JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi
            )
        {
            adjusted_rows = ((rows as f64) * JOIN_FILTER_SELECTIVITY).ceil().max(1.0) as usize;
            base.num_rows = Precision::Inexact(adjusted_rows);
            modified = true;
        }

        if base.total_byte_size.get_value().is_none() || modified {
            let schema = join.schema();
            let estimated_bytes = if let Some(&builtin_bytes) = base.total_byte_size.get_value()
                && rows > 0
                && builtin_bytes > 0
            {
                let ratio = (adjusted_rows as f64) / (rows as f64);
                ((builtin_bytes as f64) * ratio).ceil() as usize
            } else {
                estimate_join_byte_size(join, &input_bases, adjusted_rows, &schema)
            };
            base.total_byte_size = Precision::Inexact(estimated_bytes);
            modified = true;
        }

        if modified {
            Ok(StatisticsResult::Computed(ExtendedStatistics::new(base)))
        } else {
            Ok(StatisticsResult::Delegate)
        }
    }
}

/// Extracts `(column_index, inclusive_upper_bound)` candidates from a predicate
/// (including all top-level `AND` conjuncts) of the form `col <= K`, `col < K`,
/// `K >= col`, `K > col`, or `col = K`, unwrapping lossless integer casts.
///
/// Multiple upper bounds on the same column are merged to the tightest bound,
/// while bounds on different columns are all retained so non-ranking columns
/// cannot shadow a valid ranking column bound.
fn extract_rank_upper_bounds(predicate: &Arc<dyn PhysicalExpr>) -> Vec<(usize, usize)> {
    let mut bounds: HashMap<usize, usize> = HashMap::new();
    collect_rank_upper_bounds(predicate, &mut bounds);
    let mut out: Vec<(usize, usize)> = bounds.into_iter().collect();
    out.sort_unstable_by_key(|&(col, _)| col);
    out
}

fn collect_rank_upper_bounds(
    predicate: &Arc<dyn PhysicalExpr>,
    bounds: &mut HashMap<usize, usize>,
) {
    let Some(bin) = predicate.downcast_ref::<BinaryExpr>() else {
        return;
    };
    if *bin.op() == Operator::And {
        collect_rank_upper_bounds(bin.left(), bounds);
        collect_rank_upper_bounds(bin.right(), bounds);
        return;
    }

    let bound = if let (Some(col), Some(lit)) = (
        unwrap_integer_column(bin.left()),
        bin.right().downcast_ref::<Literal>(),
    ) {
        literal_to_i128(lit.value()).and_then(|k| match bin.op() {
            Operator::LtEq => Some((col.index(), k.max(0) as usize)),
            Operator::Lt => Some((col.index(), (k - 1).max(0) as usize)),
            Operator::Eq => Some((col.index(), if k >= 1 { 1 } else { 0 })),
            _ => None,
        })
    } else if let (Some(lit), Some(col)) = (
        bin.left().downcast_ref::<Literal>(),
        unwrap_integer_column(bin.right()),
    ) {
        literal_to_i128(lit.value()).and_then(|k| match bin.op() {
            Operator::GtEq => Some((col.index(), k.max(0) as usize)),
            Operator::Gt => Some((col.index(), (k - 1).max(0) as usize)),
            Operator::Eq => Some((col.index(), if k >= 1 { 1 } else { 0 })),
            _ => None,
        })
    } else {
        None
    };

    if let Some((col_idx, limit_n)) = bound {
        bounds
            .entry(col_idx)
            .and_modify(|prev| *prev = (*prev).min(limit_n))
            .or_insert(limit_n);
    }
}

fn unwrap_integer_column(expr: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        return Some(col);
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>()
        && cast.cast_type().is_integer()
    {
        return unwrap_integer_column(cast.expr());
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>()
        && cast.cast_type().is_integer()
    {
        return unwrap_integer_column(cast.expr());
    }
    None
}

fn literal_to_i128(val: &ScalarValue) -> Option<i128> {
    match val {
        ScalarValue::Int8(Some(v)) => Some(*v as i128),
        ScalarValue::Int16(Some(v)) => Some(*v as i128),
        ScalarValue::Int32(Some(v)) => Some(*v as i128),
        ScalarValue::Int64(Some(v)) => Some(*v as i128),
        ScalarValue::UInt8(Some(v)) => Some(*v as i128),
        ScalarValue::UInt16(Some(v)) => Some(*v as i128),
        ScalarValue::UInt32(Some(v)) => Some(*v as i128),
        ScalarValue::UInt64(Some(v)) => Some(*v as i128),
        _ => None,
    }
}

/// Walks down transparent pass-through operators from `plan` tracking `col_idx`
/// until a `BoundedWindowAggExec` or `WindowAggExec` is reached.
///
/// Returns `(window_expr, window_input_to_plan_col)` when `col_idx` resolves
/// to a `ROW_NUMBER()` window expression. `window_input_to_plan_col` maps each
/// window-input column index to its position in `plan`'s output schema so
/// `partition_by` column statistics can be read directly from `child_stats`
/// without any recursive subtree traversal.
fn find_row_number_window_expr(
    plan: &Arc<dyn ExecutionPlan>,
    mut col_idx: usize,
) -> Option<(Arc<dyn WindowExpr>, HashMap<usize, usize>)> {
    // Track `current_col -> top_plan_col` as we descend through projections.
    let mut current_to_top: HashMap<usize, usize> =
        (0..plan.schema().fields().len()).map(|i| (i, i)).collect();
    let mut current = Arc::clone(plan);
    loop {
        if let Some(proj) = current.downcast_ref::<ProjectionExec>() {
            let proj_expr = proj.expr().get(col_idx)?;
            let col = unwrap_integer_column(&proj_expr.expr)?;
            col_idx = col.index();
            let mut next_map = HashMap::new();
            for (out_idx, expr) in proj.expr().iter().enumerate() {
                if let Some(&top_idx) = current_to_top.get(&out_idx)
                    && let Some(src_col) = expr.expr.downcast_ref::<Column>()
                {
                    next_map.entry(src_col.index()).or_insert(top_idx);
                }
            }
            current_to_top = next_map;
            current = Arc::clone(proj.input());
            continue;
        }
        if let Some(rep) = current.downcast_ref::<RepartitionExec>() {
            current = Arc::clone(rep.input());
            continue;
        }
        if let Some(cp) = current.downcast_ref::<CoalescePartitionsExec>() {
            current = Arc::clone(cp.input());
            continue;
        }
        if let Some(sort) = current.downcast_ref::<SortExec>() {
            current = Arc::clone(sort.input());
            continue;
        }
        if let Some(spm) = current.downcast_ref::<SortPreservingMergeExec>() {
            current = Arc::clone(spm.input());
            continue;
        }
        if let Some(flt) = current.downcast_ref::<FilterExec>() {
            if let Some(proj) = flt.projection() {
                col_idx = *proj.get(col_idx)?;
                let mut next_map = HashMap::new();
                for (out_idx, &src_idx) in proj.iter().enumerate() {
                    if let Some(&top_idx) = current_to_top.get(&out_idx) {
                        next_map.entry(src_idx).or_insert(top_idx);
                    }
                }
                current_to_top = next_map;
            }
            current = Arc::clone(flt.input());
            continue;
        }

        let (input_fields, window_exprs) =
            if let Some(w) = current.downcast_ref::<BoundedWindowAggExec>() {
                (w.input().schema().fields().len(), w.window_expr())
            } else {
                let w = current.downcast_ref::<WindowAggExec>()?;
                (w.input().schema().fields().len(), w.window_expr())
            };

        if col_idx < input_fields {
            return None;
        }
        let expr = window_exprs.get(col_idx - input_fields)?;
        if is_row_number_window_fn(expr) {
            return Some((Arc::clone(expr), current_to_top));
        }
        return None;
    }
}

fn is_row_number_window_fn(window_expr: &Arc<dyn WindowExpr>) -> bool {
    let Some(std_expr) = window_expr.as_any().downcast_ref::<StandardWindowExpr>() else {
        return false;
    };
    let Some(udf_expr) = std_expr
        .get_standard_func_expr()
        .as_any()
        .downcast_ref::<WindowUDFExpr>()
    else {
        return false;
    };
    udf_expr.fun() == &row_number_udwf()
}

fn estimate_partition_count(
    partition_by: &[Arc<dyn PhysicalExpr>],
    input_to_child_map: &HashMap<usize, usize>,
    child_stats: &Statistics,
    child_schema: &SchemaRef,
) -> Option<usize> {
    let mut product: usize = 1;
    for expr in partition_by {
        let col = expr.downcast_ref::<Column>()?;
        let &mapped_idx = input_to_child_map.get(&col.index())?;
        let col_stats = child_stats.column_statistics.get(mapped_idx)?;
        let bound = column_domain_bound(col_stats)?;
        let null_adj = null_group_adjustment(col_stats, child_schema.fields().get(mapped_idx));
        product = product.saturating_mul(bound.saturating_add(null_adj).max(1));
    }
    Some(product)
}

/// Conservatively includes 1 extra group/partition for `NULL` whenever a
/// column is nullable and its `null_count` is not known to be exact 0.
fn null_group_adjustment(col_stats: &ColumnStatistics, field: Option<&Arc<Field>>) -> usize {
    let nullable = field.is_none_or(|f| f.is_nullable());
    if !nullable {
        return 0;
    }
    match col_stats.null_count {
        Precision::Exact(0) => 0,
        _ => 1,
    }
}

fn column_domain_bound(col_stats: &ColumnStatistics) -> Option<usize> {
    if let Some(&ndv) = col_stats.distinct_count.get_value() {
        return Some(ndv.max(1));
    }
    let min = col_stats.min_value.get_value()?;
    let max = col_stats.max_value.get_value()?;
    let span = scalar_integer_span(min, max)?;
    Some(span.max(1))
}

fn scalar_integer_span(min: &ScalarValue, max: &ScalarValue) -> Option<usize> {
    let (lo, hi) = match (min, max) {
        (ScalarValue::Int8(Some(a)), ScalarValue::Int8(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::Int16(Some(a)), ScalarValue::Int16(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::Int32(Some(a)), ScalarValue::Int32(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::Int64(Some(a)), ScalarValue::Int64(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::UInt8(Some(a)), ScalarValue::UInt8(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::UInt16(Some(a)), ScalarValue::UInt16(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::UInt32(Some(a)), ScalarValue::UInt32(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::UInt64(Some(a)), ScalarValue::UInt64(Some(b))) => (*a as i128, *b as i128),
        (ScalarValue::Date32(Some(a)), ScalarValue::Date32(Some(b))) => (*a as i128, *b as i128),
        _ => return None,
    };
    if hi < lo {
        return None;
    }
    let span = hi - lo + 1;
    usize::try_from(span).ok()
}

fn scale_byte_size(child_stats: &Statistics, output_rows: usize, schema: &SchemaRef) -> usize {
    let schema_bytes = output_rows.saturating_mul(estimated_row_width(schema));
    // For strictly fixed-width schemas, `schema_bytes` is the exact output
    // byte size (including any appended ranking column and excluding dropped
    // columns), so do not cap it with a pre-window byte estimate.
    if schema_is_fixed_width(schema) {
        return schema_bytes;
    }
    if let (Some(&in_rows), Some(&in_bytes)) = (
        child_stats.num_rows.get_value(),
        child_stats.total_byte_size.get_value(),
    ) && in_rows > 0
    {
        let ratio = (output_rows as f64) / (in_rows as f64);
        let scaled = ((in_bytes as f64) * ratio).ceil() as usize;
        return scaled.max(schema_bytes);
    }
    schema_bytes
}

fn estimate_join_byte_size(
    join: &HashJoinExec,
    input_bases: &[Arc<Statistics>; 2],
    output_rows: usize,
    schema: &SchemaRef,
) -> usize {
    let schema_bytes = output_rows.saturating_mul(estimated_row_width(schema));
    if schema_is_fixed_width(schema) {
        return schema_bytes;
    }

    let side_retained_width = |side_schema: &SchemaRef,
                               side_stats: &Statistics,
                               retained: &[usize]|
     -> usize {
        if retained.is_empty() {
            return 0;
        }
        let mut fixed_sum = 0usize;
        let mut has_var = false;
        for &idx in retained {
            if let Some(field) = side_schema.fields().get(idx) {
                match fixed_data_type_width(field.data_type()) {
                    Some(w) => fixed_sum = fixed_sum.saturating_add(w),
                    None => has_var = true,
                }
            }
        }
        if !has_var {
            return fixed_sum;
        }
        let fallback_width: usize = retained
            .iter()
            .filter_map(|&idx| side_schema.fields().get(idx))
            .map(|f| fixed_data_type_width(f.data_type()).unwrap_or(DEFAULT_VARIABLE_WIDTH_BYTES))
            .sum();
        let Some(&rows) = side_stats.num_rows.get_value() else {
            return fallback_width;
        };
        let Some(&bytes) = side_stats.total_byte_size.get_value() else {
            return fallback_width;
        };
        if rows == 0 {
            return fallback_width;
        }
        let side_avg_width = ((bytes as f64) / (rows as f64)).ceil().max(1.0) as usize;
        let total_fixed_width: usize = side_schema
            .fields()
            .iter()
            .filter_map(|f| fixed_data_type_width(f.data_type()))
            .sum();
        // When any variable-width column is retained, conservatively keep
        // the full per-row variable-width payload rather than dividing
        // evenly across variable-width columns, since one retained column
        // may hold nearly all of the payload bytes.
        let var_bytes_per_row = side_avg_width.saturating_sub(total_fixed_width);
        fixed_sum
            .saturating_add(var_bytes_per_row)
            .max(fallback_width)
    };

    let left_schema = join.left().schema();
    let right_schema = join.right().schema();
    let left_len = left_schema.fields().len();
    let right_len = right_schema.fields().len();

    let row_width = match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
            let retained: Vec<usize> = match join.projection.as_ref() {
                Some(proj) => proj.iter().copied().filter(|&i| i < left_len).collect(),
                None => (0..left_len).collect(),
            };
            side_retained_width(&left_schema, &input_bases[0], &retained)
        }
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
            let retained: Vec<usize> = match join.projection.as_ref() {
                Some(proj) => proj.iter().copied().filter(|&i| i < right_len).collect(),
                None => (0..right_len).collect(),
            };
            side_retained_width(&right_schema, &input_bases[1], &retained)
        }
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            let (left_ret, right_ret): (Vec<usize>, Vec<usize>) = match join.projection.as_ref() {
                Some(proj) => {
                    let mut l = Vec::new();
                    let mut r = Vec::new();
                    for &idx in proj.iter() {
                        if idx < left_len {
                            l.push(idx);
                        } else if idx - left_len < right_len {
                            r.push(idx - left_len);
                        }
                    }
                    (l, r)
                }
                None => ((0..left_len).collect(), (0..right_len).collect()),
            };
            side_retained_width(&left_schema, &input_bases[0], &left_ret).saturating_add(
                side_retained_width(&right_schema, &input_bases[1], &right_ret),
            )
        }
    };

    output_rows
        .saturating_mul(row_width.max(1))
        .max(schema_bytes)
}

fn schema_is_fixed_width(schema: &SchemaRef) -> bool {
    schema
        .fields()
        .iter()
        .all(|f| fixed_data_type_width(f.data_type()).is_some())
}

fn estimated_row_width(schema: &SchemaRef) -> usize {
    schema
        .fields()
        .iter()
        .map(|f| fixed_data_type_width(f.data_type()).unwrap_or(DEFAULT_VARIABLE_WIDTH_BYTES))
        .sum::<usize>()
        .max(1)
}

fn fixed_data_type_width(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Null | DataType::Boolean | DataType::Int8 | DataType::UInt8 => Some(1),
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => Some(2),
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Interval(IntervalUnit::YearMonth) => Some(4),
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(IntervalUnit::DayTime) => Some(8),
        DataType::Decimal128(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => Some(16),
        DataType::Decimal256(_, _) => Some(32),
        DataType::FixedSizeBinary(n) => Some((*n).max(1) as usize),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};
    use datafusion::functions_window::rank::rank_udwf;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion::physical_plan::statistics::StatisticsContext;
    use datafusion::physical_plan::test::exec::StatisticsExec;
    use datafusion::physical_plan::windows::create_window_expr;
    use datafusion_expr::WindowFrame;

    use super::*;

    fn stats_exec_with_bytes(
        schema: SchemaRef,
        num_rows: usize,
        total_byte_size: usize,
        col_stats: Vec<ColumnStatistics>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(num_rows),
                total_byte_size: Precision::Inexact(total_byte_size),
                column_statistics: col_stats,
            },
            schema.as_ref().clone(),
        ))
    }

    fn stats_exec(
        schema: SchemaRef,
        num_rows: usize,
        col_stats: Vec<ColumnStatistics>,
    ) -> Arc<dyn ExecutionPlan> {
        let total_byte_size = num_rows * estimated_row_width(&schema);
        stats_exec_with_bytes(schema, num_rows, total_byte_size, col_stats)
    }

    #[test]
    fn test_window_row_number_filter_caps_global_topk() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("item_sk", DataType::Int32, false),
            Field::new("avg_val", DataType::Float64, false),
        ]));
        let input = stats_exec(
            Arc::clone(&schema),
            500_000,
            vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        );

        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            "row_number()".to_string(),
            &[],
            &[],
            &[PhysicalSortExpr::new_default(Arc::new(Column::new(
                "avg_val", 1,
            )))],
            Arc::new(WindowFrame::new(Some(false))),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window: Arc<dyn ExecutionPlan> =
            Arc::new(WindowAggExec::try_new(vec![window_expr], input, false)?);

        // CAST(row_number() AS Int32) < 11
        let cast_rn: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
            Arc::new(Column::new("row_number()", 2)),
            DataType::Int32,
            None,
        ));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            cast_rn,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(11)))),
        ));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, window)?);

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(10));
        // Output schema is (Int32=4, Float64=8, UInt64=8) = 20 bytes/row -> 200 bytes.
        assert_eq!(stats.total_byte_size, Precision::Inexact(200));
        Ok(())
    }

    #[test]
    fn test_window_rank_filter_delegates_when_ties_possible() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "avg_val",
            DataType::Float64,
            false,
        )]));
        let input = stats_exec(
            Arc::clone(&schema),
            100_000,
            vec![ColumnStatistics::new_unknown()],
        );

        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(rank_udwf()),
            "rank()".to_string(),
            &[],
            &[],
            &[PhysicalSortExpr::new_default(Arc::new(Column::new(
                "avg_val", 0,
            )))],
            Arc::new(WindowFrame::new(Some(false))),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window: Arc<dyn ExecutionPlan> =
            Arc::new(WindowAggExec::try_new(vec![window_expr], input, false)?);
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("rank()", 1)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::UInt64(Some(10)))),
        ));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, window)?);

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_ne!(stats.num_rows, Precision::Inexact(10));
        Ok(())
    }

    #[test]
    fn test_window_rank_filter_remaps_partition_columns_and_counts_null_partition() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int32, true),
            Field::new("x", DataType::Int32, false),
        ]));
        let mut pk_stats = ColumnStatistics::new_unknown();
        pk_stats.min_value = Precision::Inexact(ScalarValue::Int32(Some(1)));
        pk_stats.max_value = Precision::Inexact(ScalarValue::Int32(Some(100)));
        pk_stats.null_count = Precision::Exact(5);

        let mut x_stats = ColumnStatistics::new_unknown();
        x_stats.min_value = Precision::Inexact(ScalarValue::Int32(Some(1)));
        x_stats.max_value = Precision::Inexact(ScalarValue::Int32(Some(1)));

        let input = stats_exec(Arc::clone(&schema), 500_000, vec![pk_stats, x_stats]);
        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            "row_number()".to_string(),
            &[],
            &[Arc::new(Column::new("pk", 0))],
            &[PhysicalSortExpr::new_default(Arc::new(Column::new("x", 1)))],
            Arc::new(WindowFrame::new(Some(false))),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window: Arc<dyn ExecutionPlan> =
            Arc::new(WindowAggExec::try_new(vec![window_expr], input, false)?);

        // Intervening projection reorders [pk, x, rn] -> [x, pk, rn].
        let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr::new(Arc::new(Column::new("x", 1)), "x"),
                ProjectionExpr::new(Arc::new(Column::new("pk", 0)), "pk"),
                ProjectionExpr::new(Arc::new(Column::new("row_number()", 2)), "rn"),
            ],
            window,
        )?);

        // Conjunct has smaller bound on non-ranking column `x <= 1` AND `rn <= 2`.
        let pred_x: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("x", 0)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let pred_rn: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("rn", 2)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::UInt64(Some(2)))),
        ));
        let predicate: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(pred_x, Operator::And, pred_rn));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, proj)?);

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(filter.as_ref(), &StatisticsArgs::new())?;
        // 100 non-null pk values + 1 NULL partition = 101 partitions * 2 rows = 202.
        assert_eq!(stats.num_rows, Precision::Inexact(202));
        Ok(())
    }

    #[test]
    fn test_window_rank_filter_preserves_large_variable_width_bytes() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Utf8, false),
            Field::new("ord", DataType::Int32, false),
        ]));
        // 200,000 rows * 1,024 bytes = ~200 MiB.
        let input = stats_exec_with_bytes(
            Arc::clone(&schema),
            200_000,
            200_000 * 1_024,
            vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        );
        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            "row_number()".to_string(),
            &[],
            &[],
            &[PhysicalSortExpr::new_default(Arc::new(Column::new(
                "ord", 1,
            )))],
            Arc::new(WindowFrame::new(Some(false))),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window: Arc<dyn ExecutionPlan> =
            Arc::new(WindowAggExec::try_new(vec![window_expr], input, false)?);
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("row_number()", 2)),
            Operator::LtEq,
            Arc::new(Literal::new(ScalarValue::UInt64(Some(20_000)))),
        ));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, window)?);

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(20_000));
        // Scaled byte estimate (~20 MiB) must not be capped down to ~0.8 MiB.
        assert!(
            stats
                .total_byte_size
                .get_value()
                .is_some_and(|&b| b >= 15_000_000)
        );
        Ok(())
    }

    #[test]
    fn test_grouped_aggregate_uses_domain_bound_and_includes_null_group() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("item_sk", DataType::Int32, true),
            Field::new("val", DataType::Int64, false),
        ]));
        let mut item_col = ColumnStatistics::new_unknown();
        item_col.min_value = Precision::Inexact(ScalarValue::Int32(Some(1)));
        item_col.max_value = Precision::Inexact(ScalarValue::Int32(Some(1_000)));
        // Absent null_count on nullable column conservatively adds 1 for the NULL group.
        let input = stats_exec(
            Arc::clone(&schema),
            10_000_000,
            vec![item_col, ColumnStatistics::new_unknown()],
        );

        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("item_sk", 0)) as Arc<dyn PhysicalExpr>,
            "item_sk".to_string(),
        )]);
        let agg = AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            group_by,
            vec![],
            vec![],
            input,
            Arc::clone(&schema),
        )?;

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(&agg, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(1_001));
        assert_eq!(stats.total_byte_size, Precision::Inexact(1_001 * 4));

        // Large variable-width string keys must not be capped by the 32-byte fallback.
        let str_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
        let str_input = stats_exec_with_bytes(
            Arc::clone(&str_schema),
            200_000,
            200_000 * 1_024,
            vec![ColumnStatistics::new_unknown()],
        );
        let str_group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>,
            "k".to_string(),
        )]);
        let str_agg = AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            str_group_by,
            vec![],
            vec![],
            str_input,
            Arc::clone(&str_schema),
        )?;
        let str_stats = ctx.compute(&str_agg, &StatisticsArgs::new())?;
        assert!(
            str_stats
                .total_byte_size
                .get_value()
                .is_some_and(|&b| b >= 150_000_000)
        );
        Ok(())
    }

    #[test]
    fn test_hash_join_populates_byte_size_and_applies_filter_selectivity() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let left = stats_exec(
            Arc::clone(&left_schema),
            10_000,
            vec![ColumnStatistics::new_unknown()],
        );
        let right = stats_exec(
            Arc::clone(&right_schema),
            100_000,
            vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        );

        let join = HashJoinExec::try_new(
            left,
            right,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?;

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(&join, &StatisticsArgs::new())?;
        assert!(stats.total_byte_size.get_value().is_some());

        // Large variable-width join inputs must preserve child payload widths.
        let wide_right_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let wide_left = stats_exec(
            Arc::clone(&left_schema),
            200_000,
            vec![ColumnStatistics::new_unknown()],
        );
        let wide_right = stats_exec_with_bytes(
            Arc::clone(&wide_right_schema),
            200_000,
            200_000 * 1_024,
            vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        );
        let wide_join = HashJoinExec::try_new(
            wide_left,
            wide_right,
            vec![(Arc::new(Column::new("k", 0)), Arc::new(Column::new("k", 0)))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?;
        let wide_stats = ctx.compute(&wide_join, &StatisticsArgs::new())?;
        assert!(
            wide_stats
                .total_byte_size
                .get_value()
                .is_some_and(|&b| b >= 150_000_000)
        );
        Ok(())
    }

    #[test]
    fn test_window_statistics_delegates_on_variable_width_window_result() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let input = stats_exec_with_bytes(
            Arc::clone(&schema),
            20_000,
            20_000 * 64,
            vec![
                ColumnStatistics::new_unknown(),
                ColumnStatistics::new_unknown(),
            ],
        );

        // Fixed-width window output (`ROW_NUMBER`) over a variable-width input
        // preserves input bytes plus the fixed-width window column.
        let fixed_window_expr = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            "rn".to_string(),
            &[],
            &[],
            &[],
            Arc::new(WindowFrame::new(None)),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let fixed_window =
            WindowAggExec::try_new(vec![fixed_window_expr], Arc::clone(&input), false)?;
        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let fixed_stats = ctx.compute(&fixed_window, &StatisticsArgs::new())?;
        assert_eq!(
            fixed_stats.total_byte_size,
            Precision::Inexact(20_000 * 64 + 20_000 * 8)
        );

        // Variable-width window output (`FIRST_VALUE(s)`) delegates instead of
        // synthesizing a 32-byte placeholder width.
        let var_window_expr = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(
                datafusion::functions_window::nth_value::first_value_udwf(),
            ),
            "first_s".to_string(),
            &[Arc::new(Column::new("s", 1))],
            &[],
            &[],
            Arc::new(WindowFrame::new(None)),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let var_window = WindowAggExec::try_new(vec![var_window_expr], input, false)?;
        let var_stats = ctx.compute(&var_window, &StatisticsArgs::new())?;
        assert_eq!(var_stats.total_byte_size, Precision::Absent);
        Ok(())
    }

    #[test]
    fn test_anti_join_statistics_does_not_collapse_to_zero() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let overlapping_key_stats = vec![
            ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(ScalarValue::Int64(Some(1_000_000))),
                min_value: Precision::Exact(ScalarValue::Int64(Some(1))),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            },
            ColumnStatistics::new_unknown(),
        ];
        let outer = stats_exec_with_bytes(
            Arc::clone(&schema),
            10_000_000,
            10_000_000 * 16,
            overlapping_key_stats.clone(),
        );
        let inner = stats_exec_with_bytes(
            Arc::clone(&schema),
            2_000_000,
            2_000_000 * 16,
            overlapping_key_stats,
        );

        let right_anti = HashJoinExec::try_new(
            Arc::clone(&inner),
            Arc::clone(&outer),
            vec![(
                Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>,
                Arc::new(Column::new("k", 0)) as Arc<dyn PhysicalExpr>,
            )],
            None,
            &JoinType::RightAnti,
            None,
            datafusion::physical_plan::joins::PartitionMode::Partitioned,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?;
        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(&right_anti, &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(5_000_000));
        assert!(
            stats
                .total_byte_size
                .get_value()
                .is_some_and(|&b| b >= 5_000_000 * 16)
        );
        Ok(())
    }
}
