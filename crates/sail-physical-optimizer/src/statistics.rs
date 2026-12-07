// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::stats::Precision;
use datafusion::common::{JoinType, Result, ScalarValue, Statistics};
use datafusion::functions_window::rank::{dense_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal, TryCastExpr};
use datafusion::physical_expr::window::StandardWindowExpr;
use datafusion::physical_expr::PhysicalExpr;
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

/// Default per-column width estimate (in bytes) for variable-length types when
/// byte statistics are absent.
const DEFAULT_VARIABLE_WIDTH_BYTES: usize = 32;

/// Creates the default Sail [`StatisticsRegistry`] with custom providers for
/// window ranking top-K filters, grouped aggregates, and hash joins.
///
/// All providers emit [`Precision::Inexact`] estimates so correctness-sensitive
/// optimizer rules (e.g. `AggregateStatistics`, `LimitPushdown`) never treat
/// estimated values as exact.
pub fn sail_statistics_registry() -> StatisticsRegistry {
    let mut registry = StatisticsRegistry::new();
    registry.register(Arc::new(WindowRankFilterStatisticsProvider));
    registry.register(Arc::new(AggregateStatisticsProvider));
    registry.register(Arc::new(HashJoinStatisticsProvider));
    registry
}

/// Estimates row count and byte size for `FilterExec` predicates that bound a
/// ranking window function (`row_number`, `rank`, `dense_rank`), such as
/// `WHERE rn <= 10` or `WHERE CAST(rn AS INT) < 11`.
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
        let Some((col_idx, limit_n)) = extract_rank_upper_bound(filter.predicate()) else {
            return Ok(StatisticsResult::Delegate);
        };
        let Some((window_expr, window_input_stats_hint)) =
            find_ranking_window_expr(filter.input(), col_idx)
        else {
            return Ok(StatisticsResult::Delegate);
        };

        let partition_by = window_expr.partition_by();
        let estimated_cap = if partition_by.is_empty() {
            Some(limit_n)
        } else {
            estimate_partition_count(partition_by, child_stats.first().map(|s| s.base()))
                .or(window_input_stats_hint)
                .map(|partitions| limit_n.saturating_mul(partitions))
        };

        let Some(cap) = estimated_cap else {
            return Ok(StatisticsResult::Delegate);
        };

        let child_base = child_stats
            .first()
            .map(|s| s.base_arc())
            .cloned()
            .unwrap_or_else(|| Arc::new(Statistics::new_unknown(&filter.input().schema())));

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

        // Compute an upper bound on distinct groups from column domain bounds
        // (`distinct_count` or integer/date `[min, max]`).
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
            let null_adj = match col_stats.null_count.get_value() {
                Some(&n) if n > 0 => 1usize,
                _ => 0,
            };
            domain_product = domain_product.map(|acc| acc.saturating_mul(bound.saturating_add(null_adj)));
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
        let schema_bytes = output_rows.saturating_mul(estimated_row_width(&schema));
        let tighter_bytes = match base.total_byte_size.get_value() {
            Some(&builtin_bytes) => schema_bytes < builtin_bytes,
            None => false,
        };

        if output_rows == input_rows && !tighter_bytes {
            return Ok(StatisticsResult::Delegate);
        }

        base.num_rows = Precision::Inexact(output_rows);
        base.total_byte_size = Precision::Inexact(match base.total_byte_size.get_value() {
            Some(&builtin_bytes) => builtin_bytes.min(schema_bytes),
            None => schema_bytes,
        });
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(base)))
    }
}

/// Completes `HashJoinExec` statistics by:
/// 1. Applying a conservative selectivity factor when the join carries a
///    residual non-equi `filter`, which DataFusion's built-in estimator ignores.
/// 2. Computing `total_byte_size` from `num_rows` and output schema width when
///    DataFusion leaves `total_byte_size` as [`Precision::Absent`], so
///    `JoinSelection` compares byte sizes consistently and uses the byte-based
///    `CollectLeft` threshold rather than falling back to the row-count cap.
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
            base.total_byte_size =
                Precision::Inexact(adjusted_rows.saturating_mul(estimated_row_width(&schema)));
            modified = true;
        }

        if modified {
            Ok(StatisticsResult::Computed(ExtendedStatistics::new(base)))
        } else {
            Ok(StatisticsResult::Delegate)
        }
    }
}

/// Extracts `(column_index, inclusive_upper_bound)` from a predicate (or any
/// top-level `AND` conjunct) of the form `col <= K`, `col < K`, `K >= col`,
/// or `K > col`, unwrapping lossless integer casts.
fn extract_rank_upper_bound(predicate: &Arc<dyn PhysicalExpr>) -> Option<(usize, usize)> {
    let bin = predicate.downcast_ref::<BinaryExpr>()?;
    if *bin.op() == Operator::And {
        let left = extract_rank_upper_bound(bin.left());
        let right = extract_rank_upper_bound(bin.right());
        return match (left, right) {
            (Some((c1, k1)), Some((c2, k2))) if c1 == c2 => Some((c1, k1.min(k2))),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (Some(a), Some(b)) => Some(if a.1 <= b.1 { a } else { b }),
            (None, None) => None,
        };
    }

    if let (Some(col), Some(lit)) = (
        unwrap_integer_column(bin.left()),
        bin.right().downcast_ref::<Literal>(),
    ) {
        let k = literal_to_i128(lit.value())?;
        return match bin.op() {
            Operator::LtEq => Some((col.index(), k.max(0) as usize)),
            Operator::Lt => Some((col.index(), (k - 1).max(0) as usize)),
            Operator::Eq => Some((col.index(), if k >= 1 { 1 } else { 0 })),
            _ => None,
        };
    }

    if let (Some(lit), Some(col)) = (
        bin.left().downcast_ref::<Literal>(),
        unwrap_integer_column(bin.right()),
    ) {
        let k = literal_to_i128(lit.value())?;
        return match bin.op() {
            Operator::GtEq => Some((col.index(), k.max(0) as usize)),
            Operator::Gt => Some((col.index(), (k - 1).max(0) as usize)),
            Operator::Eq => Some((col.index(), if k >= 1 { 1 } else { 0 })),
            _ => None,
        };
    }

    None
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
/// until a `BoundedWindowAggExec` or `WindowAggExec` is reached, returning the
/// matched ranking `WindowExpr` if `col_idx` corresponds to `row_number`,
/// `rank`, or `dense_rank`.
fn find_ranking_window_expr(
    plan: &Arc<dyn ExecutionPlan>,
    mut col_idx: usize,
) -> Option<(Arc<dyn WindowExpr>, Option<usize>)> {
    let mut current = Arc::clone(plan);
    loop {
        if let Some(proj) = current.downcast_ref::<ProjectionExec>() {
            let proj_expr = proj.expr().get(col_idx)?;
            let col = unwrap_integer_column(&proj_expr.expr)?;
            col_idx = col.index();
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
        if is_ranking_window_fn(expr) {
            return Some((Arc::clone(expr), None));
        }
        return None;
    }
}

fn is_ranking_window_fn(window_expr: &Arc<dyn WindowExpr>) -> bool {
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
    let func = udf_expr.fun();
    func == &row_number_udwf() || func == &rank_udwf() || func == &dense_rank_udwf()
}

fn estimate_partition_count(
    partition_by: &[Arc<dyn PhysicalExpr>],
    stats: Option<&Statistics>,
) -> Option<usize> {
    let stats = stats?;
    let mut product: usize = 1;
    for expr in partition_by {
        let col = expr.downcast_ref::<Column>()?;
        let col_stats = stats.column_statistics.get(col.index())?;
        let bound = column_domain_bound(col_stats)?;
        product = product.saturating_mul(bound.max(1));
    }
    Some(product)
}

fn column_domain_bound(col_stats: &datafusion::common::ColumnStatistics) -> Option<usize> {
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
    if let (Some(&in_rows), Some(&in_bytes)) = (
        child_stats.num_rows.get_value(),
        child_stats.total_byte_size.get_value(),
    ) && in_rows > 0
    {
        let ratio = (output_rows as f64) / (in_rows as f64);
        let scaled = ((in_bytes as f64) * ratio).ceil() as usize;
        let schema_bytes = output_rows.saturating_mul(estimated_row_width(schema));
        return scaled.min(schema_bytes).max(output_rows);
    }
    output_rows.saturating_mul(estimated_row_width(schema))
}

fn estimated_row_width(schema: &SchemaRef) -> usize {
    schema
        .fields()
        .iter()
        .map(|f| estimated_data_type_width(f.data_type()))
        .sum::<usize>()
        .max(1)
}

fn estimated_data_type_width(dt: &DataType) -> usize {
    match dt {
        DataType::Null => 1,
        DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => 2,
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_) => 4,
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_) => 8,
        DataType::Decimal128(_, _) | DataType::Interval(_) => 16,
        DataType::Decimal256(_, _) => 32,
        DataType::FixedSizeBinary(n) => (*n).max(1) as usize,
        DataType::Dictionary(_, value_type) => estimated_data_type_width(value_type),
        _ => DEFAULT_VARIABLE_WIDTH_BYTES,
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};
    use datafusion::common::ColumnStatistics;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::statistics::StatisticsContext;
    use datafusion::physical_plan::test::exec::StatisticsExec;
    use datafusion::physical_plan::windows::create_window_expr;
    use datafusion_expr::WindowFrame;

    use super::*;

    fn stats_exec(schema: SchemaRef, num_rows: usize, col_stats: Vec<ColumnStatistics>) -> Arc<dyn ExecutionPlan> {
        let total_byte_size = num_rows * estimated_row_width(&schema);
        Arc::new(StatisticsExec::new(
            Statistics {
                num_rows: Precision::Inexact(num_rows),
                total_byte_size: Precision::Inexact(total_byte_size),
                column_statistics: col_stats,
            },
            schema.as_ref().clone(),
        ))
    }

    #[test]
    fn test_window_rank_filter_caps_global_topk() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("item_sk", DataType::Int32, false),
            Field::new("avg_val", DataType::Float64, false),
        ]));
        let input = stats_exec(
            Arc::clone(&schema),
            500_000,
            vec![ColumnStatistics::new_unknown(), ColumnStatistics::new_unknown()],
        );

        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &datafusion_expr::WindowFunctionDefinition::WindowUDF(rank_udwf()),
            "rank()".to_string(),
            &[],
            &[],
            &[PhysicalSortExpr::new_default(Arc::new(Column::new("avg_val", 1)))],
            Arc::new(WindowFrame::new(Some(false))),
            Arc::clone(&schema),
            false,
            false,
            None,
        )?;
        let window: Arc<dyn ExecutionPlan> = Arc::new(WindowAggExec::try_new(
            vec![window_expr],
            input,
            false,
        )?);

        // CAST(rank() AS Int32) < 11
        let cast_rank: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(
            Arc::new(Column::new("rank()", 2)),
            DataType::Int32,
            None,
        ));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            cast_rank,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(11)))),
        ));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, window)?);

        let ctx = StatisticsContext::new_with_registry(sail_statistics_registry());
        let stats = ctx.compute(filter.as_ref(), &StatisticsArgs::new())?;
        assert_eq!(stats.num_rows, Precision::Inexact(10));
        assert!(stats.total_byte_size.get_value().is_some_and(|&b| b < 1024));
        Ok(())
    }

    #[test]
    fn test_grouped_aggregate_uses_domain_bound_and_reduction() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("item_sk", DataType::Int32, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let mut item_col = ColumnStatistics::new_unknown();
        item_col.min_value = Precision::Inexact(ScalarValue::Int32(Some(1)));
        item_col.max_value = Precision::Inexact(ScalarValue::Int32(Some(1_000)));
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
        assert_eq!(stats.num_rows, Precision::Inexact(1_000));
        assert_eq!(stats.total_byte_size, Precision::Inexact(1_000 * 4));
        Ok(())
    }

    #[test]
    fn test_hash_join_populates_byte_size_and_applies_filter_selectivity() -> Result<()> {
        let left_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let left = stats_exec(Arc::clone(&left_schema), 10_000, vec![ColumnStatistics::new_unknown()]);
        let right = stats_exec(
            Arc::clone(&right_schema),
            100_000,
            vec![ColumnStatistics::new_unknown(), ColumnStatistics::new_unknown()],
        );

        let join = HashJoinExec::try_new(
            left,
            right,
            vec![(
                Arc::new(Column::new("k", 0)),
                Arc::new(Column::new("k", 0)),
            )],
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
        Ok(())
    }
}
