// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

/// Selects the build side of semi/anti joins when `JoinSelection` statistics are
/// inconclusive:
/// - Swaps `NestedLoopJoinExec` `LeftSemi`/`LeftAnti` to `RightSemi`/`RightAnti` unless
///   statistics prove `left` is strictly smaller or `right` is unbounded, matching Spark's
///   `BuildRight` preference so the outer input streams across its partitions.
/// - For partitioned `HashJoinExec` `LeftSemi`, prefers an aggregated filtering input so
///   a large fact input does not land on the build side when distinct counts are missing.
///
/// Runs after `JoinSelection`, before dynamic filters and distribution enforcement.
#[derive(Debug)]
pub struct SelectSemiJoinBuildSide;

impl PhysicalOptimizerRule for SelectSemiJoinBuildSide {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.join_reordering {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            if let Some(nl_join) = node.downcast_ref::<NestedLoopJoinExec>() {
                if !matches!(nl_join.join_type(), JoinType::LeftSemi | JoinType::LeftAnti)
                    || nl_join.right().boundedness().is_unbounded()
                {
                    return Ok(Transformed::no(node));
                }
                // Keep `left` as the `SinglePartition` build side only when statistics prove
                // `left` is strictly smaller than `right` (`JoinSelection` already swapped
                // `l > r`). When statistics are absent or equal, swap to `RightSemi` /
                // `RightAnti` so the outer input streams across its partitions without
                // coalescing or bitmap coordination.
                if matches!(
                    compare_join_side_sizes(nl_join.left().as_ref(), nl_join.right().as_ref())?,
                    Some(Ordering::Less)
                ) {
                    return Ok(Transformed::no(node));
                }
                return Ok(Transformed::yes(nl_join.swap_inputs()?));
            }

            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if join.join_type() != &JoinType::LeftSemi
                || join.partition_mode() != &PartitionMode::Partitioned
                || join.null_aware
            {
                return Ok(Transformed::no(node));
            }
            let keys = join
                .on()
                .iter()
                .map(|(_, right)| right.downcast_ref::<Column>().map(Column::index))
                .collect::<Option<Vec<_>>>();
            if !keys.is_some_and(|keys| grouped_on_keys(join.right(), &keys)) {
                return Ok(Transformed::no(node));
            }

            // Match JoinSelection's byte-first comparison. Unequal byte estimates
            // already informed its decision; otherwise retain a smaller left input.
            if matches!(
                compare_join_side_sizes(join.left().as_ref(), join.right().as_ref())?,
                Some(Ordering::Less | Ordering::Greater)
            ) {
                return Ok(Transformed::no(node));
            }

            Ok(Transformed::yes(
                join.swap_inputs(PartitionMode::Partitioned)?,
            ))
        })
        .map(|result| result.data)
    }

    fn name(&self) -> &str {
        "SelectSemiJoinBuildSide"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn compare_join_side_sizes(
    left_plan: &dyn ExecutionPlan,
    right_plan: &dyn ExecutionPlan,
) -> Result<Option<Ordering>> {
    let statistics = StatisticsContext::new();
    let args = StatisticsArgs::new();
    let left = statistics.compute(left_plan, &args)?;
    let right = statistics.compute(right_plan, &args)?;
    Ok(
        match (
            left.total_byte_size.get_value(),
            right.total_byte_size.get_value(),
        ) {
            (Some(l), Some(r)) => Some(l.cmp(r)),
            _ => match (left.num_rows.get_value(), right.num_rows.get_value()) {
                (Some(l), Some(r)) => Some(l.cmp(r)),
                _ => None,
            },
        },
    )
}

/// Follow only direct column lineage to a completed ordinary aggregate whose
/// grouping columns are exactly the join keys. Windows append columns: a join on
/// a window result must not be mistaken for a join on an input grouping column.
fn grouped_on_keys(plan: &Arc<dyn ExecutionPlan>, keys: &[usize]) -> bool {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let grouping = aggregate.group_expr();
        return matches!(
            aggregate.mode(),
            AggregateMode::Final
                | AggregateMode::FinalPartitioned
                | AggregateMode::Single
                | AggregateMode::SinglePartitioned
        ) && grouping.is_single()
            && !grouping.expr().is_empty()
            && keys.iter().all(|&key| key < grouping.expr().len())
            && (0..grouping.expr().len()).all(|key| keys.contains(&key));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let mapped = keys
            .iter()
            .map(|&key| {
                projection
                    .expr()
                    .get(key)?
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<Vec<_>>>();
        return mapped.is_some_and(|keys| grouped_on_keys(projection.input(), &keys));
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        return match filter.projection() {
            Some(projection) => {
                let mapped = keys
                    .iter()
                    .map(|&key| projection.get(key).copied())
                    .collect::<Option<Vec<_>>>();
                mapped.is_some_and(|keys| grouped_on_keys(filter.input(), &keys))
            }
            None => grouped_on_keys(filter.input(), keys),
        };
    }
    let input = if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
        window.input()
    } else if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
        window.input()
    } else if let Some(sort) = plan.downcast_ref::<SortExec>() {
        sort.input()
    } else if let Some(sort) = plan.downcast_ref::<SortPreservingMergeExec>() {
        sort.input()
    } else {
        return false;
    };
    keys.iter().all(|&key| key < input.schema().fields().len()) && grouped_on_keys(input, keys)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{internal_datafusion_err, internal_err};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, lit};
    use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties};

    use super::*;

    #[derive(Debug)]
    struct UnboundedSourceExec(Arc<PlanProperties>);

    impl DisplayAs for UnboundedSourceExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "UnboundedSourceExec")
        }
    }

    impl ExecutionPlan for UnboundedSourceExec {
        fn name(&self) -> &'static str {
            "UnboundedSourceExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.0
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        #[expect(deprecated)]
        fn replace_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
            _options: datafusion::physical_plan::ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.with_new_children(children)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            internal_err!("not executed")
        }
    }

    #[test]
    fn test_nested_loop_left_semi_and_anti_swap_unless_left_is_strictly_smaller() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let unknown_left: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(schema.clone()));
        // FilterExec makes statistics Inexact/Absent so comparisons are inconclusive.
        let pred = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Gt,
            lit(0_i64),
        ));
        let inconclusive_left: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(
            pred.clone(),
            Arc::clone(&unknown_left),
        )?);
        let inconclusive_right: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(pred, unknown_left)?);

        let cfg = ConfigOptions::default();
        for (orig, expected) in [
            (JoinType::LeftSemi, JoinType::RightSemi),
            (JoinType::LeftAnti, JoinType::RightAnti),
        ] {
            let nlj: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
                Arc::clone(&inconclusive_left),
                Arc::clone(&inconclusive_right),
                None,
                &orig,
                None,
            )?);
            let optimized = SelectSemiJoinBuildSide.optimize(nlj, &cfg)?;
            let swapped = optimized
                .downcast_ref::<NestedLoopJoinExec>()
                .ok_or_else(|| internal_datafusion_err!("expected NLJ"))?;
            assert_eq!(swapped.join_type(), &expected);
        }

        // When exact statistics prove `left` (0 rows) is strictly smaller than `right` (10 rows),
        // keep `LeftSemi` / `LeftAnti`.
        let small_left: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..10))],
        )?;
        let larger_right: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let nlj: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
                Arc::clone(&small_left),
                Arc::clone(&larger_right),
                None,
                &join_type,
                None,
            )?);
            let optimized = SelectSemiJoinBuildSide.optimize(nlj, &cfg)?;
            let kept = optimized
                .downcast_ref::<NestedLoopJoinExec>()
                .ok_or_else(|| internal_datafusion_err!("expected NLJ"))?;
            assert_eq!(kept.join_type(), &join_type);
        }

        // Never swap onto an unbounded right input (would turn `NestedLoopJoinExec` into a
        // pipeline-breaking operator rejected by `SanityCheckPlan`).
        let unbounded_right: Arc<dyn ExecutionPlan> =
            Arc::new(UnboundedSourceExec(Arc::new(PlanProperties::new(
                EquivalenceProperties::new(Arc::clone(&schema)),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Unbounded {
                    requires_infinite_memory: false,
                },
            ))));
        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let nlj: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
                Arc::clone(&inconclusive_left),
                Arc::clone(&unbounded_right),
                None,
                &join_type,
                None,
            )?);
            let optimized = SelectSemiJoinBuildSide.optimize(nlj, &cfg)?;
            let kept = optimized
                .downcast_ref::<NestedLoopJoinExec>()
                .ok_or_else(|| internal_datafusion_err!("expected NLJ"))?;
            assert_eq!(kept.join_type(), &join_type);
        }

        Ok(())
    }
}
