// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_physical_expr::Distribution;
use sail_physical_plan::key_distribution::KeyDistributionExec;

/// Removes the key distributions that are not needed.
///
/// The rows are distributed by the keys unless the input of the distribution
/// has a single partition or is already partitioned by the keys.
///
/// This is decided on the plan that the other rules have optimized, so that
/// the partitions are the ones that are executed.
#[derive(Debug, Default)]
pub struct RemoveSatisfiedKeyDistribution;

impl PhysicalOptimizerRule for RemoveSatisfiedKeyDistribution {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(distribution) = plan.downcast_ref::<KeyDistributionExec>() else {
                return Ok(Transformed::no(plan));
            };
            let input = distribution.input();
            let partitioning = input.output_partitioning();
            let required = Distribution::KeyPartitioned(distribution.keys().to_vec());
            if partitioning.partition_count() <= 1
                || partitioning
                    .satisfaction(&required, input.equivalence_properties(), false)
                    .is_satisfied()
            {
                Ok(Transformed::yes(Arc::clone(input)))
            } else {
                Ok(Transformed::no(plan))
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "RemoveSatisfiedKeyDistribution"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{JoinType, NullEquality, internal_datafusion_err};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::logical_expr::Operator;
    use datafusion::logical_expr::physical_planning_context::{
        ScalarSubqueryResults, SubqueryIndex,
    };
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
    use datafusion::physical_expr::{LexOrdering, OrderingRequirements, PhysicalSortExpr};
    use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{
        CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode, PiecewiseMergeJoinExec,
    };
    use datafusion::physical_plan::materialized_cte::{MaterializedCteBuffer, MaterializedCteExec};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion_physical_expr::{Partitioning, PhysicalExpr};
    use sail_physical_plan::barrier::BarrierExec;
    use sail_physical_plan::partition_layout::has_query_partitions;
    use sail_physical_plan::repartition::ExplicitRepartitionExec;
    use sail_physical_plan::shared_cte::{SharedCte, SharedCteExec};
    use sail_physical_plan::writer_input::WriterInputExec;

    use super::*;
    use crate::{PhysicalOptimizerOptions, get_physical_optimizers};

    const TARGET_PARTITIONS: usize = 8;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int64, true),
            Field::new("o", DataType::Int64, true),
        ]))
    }

    fn column(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new(name, index))
    }

    /// A source whose partitions have more rows than a batch, so that
    /// the optimizer repartitions its rows for the plans that benefit from it.
    fn source(partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        source_with_rows(partitions, 10_000)
    }

    fn source_with_rows(partitions: usize, rows: i64) -> Result<Arc<dyn ExecutionPlan>> {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_new(schema(), vec![Arc::clone(&values), values])?;
        let partitions = vec![vec![batch]; partitions];
        Ok(MemorySourceConfig::try_new_exec(
            &partitions,
            schema(),
            None,
        )?)
    }

    fn explicit(partitioning: Partitioning) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ExplicitRepartitionExec::new(
            source(4)?,
            partitioning,
        )))
    }

    fn projection(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let sum: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(column("o", 1), Operator::Plus, lit(1_i64)));
        Ok(Arc::new(ProjectionExec::try_new(
            vec![
                ProjectionExpr {
                    expr: column("p", 0),
                    alias: "p".to_string(),
                },
                ProjectionExpr {
                    expr: sum,
                    alias: "o".to_string(),
                },
            ],
            input,
        )?))
    }

    fn filter(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let predicate: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(column("o", 1), Operator::GtEq, lit(0_i64)));
        Ok(Arc::new(FilterExec::try_new(predicate, input)?))
    }

    /// The distinct values of the columns, which the plan has in the order of the schema.
    fn aggregate(
        input: Arc<dyn ExecutionPlan>,
        columns: &[&str],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = input.schema();
        let group_by = |schema: &Schema| -> Result<PhysicalGroupBy> {
            let exprs = columns
                .iter()
                .map(|name| Ok((column(name, schema.index_of(name)?), name.to_string())))
                .collect::<Result<Vec<_>>>()?;
            Ok(PhysicalGroupBy::new_single(exprs))
        };
        let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group_by(&input_schema)?,
            vec![],
            vec![],
            input,
            Arc::clone(&input_schema),
        )?);
        let schema = partial.schema();
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            group_by(&schema)?,
            vec![],
            vec![],
            partial,
            input_schema,
        )?))
    }

    fn optimize_writer_input(
        input: Arc<dyn ExecutionPlan>,
        partition_keys: Vec<Arc<dyn PhysicalExpr>>,
        single_writer_task: bool,
        ordering: Option<LexOrdering>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(WriterInputExec::unresolved(
            input,
            partition_keys,
            TARGET_PARTITIONS,
            single_writer_task,
            ordering,
        ));
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = TARGET_PARTITIONS;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
            plan = rule.optimize(plan, &config)?;
        }
        let mut found = false;
        plan.apply(|node| {
            found |= node.is::<WriterInputExec>();
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(!found, "WriterInputExec must be removed by optimizer");
        Ok(plan)
    }

    /// Returns the number of partitions that the query keeps for a consumer that
    /// prefers its input to be distributed by the column `p`, or nothing
    /// when the rows are distributed by the column.
    fn kept_partitions(input: Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
        let keys = vec![column("p", input.schema().index_of("p")?)];
        let mut plan: Arc<dyn ExecutionPlan> =
            Arc::new(KeyDistributionExec::new(input, keys, TARGET_PARTITIONS));
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = TARGET_PARTITIONS;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
            plan = rule.optimize(plan, &config)?;
        }
        if plan.is::<KeyDistributionExec>() {
            assert_eq!(
                plan.output_partitioning().partition_count(),
                TARGET_PARTITIONS
            );
            Ok(None)
        } else {
            Ok(Some(plan.output_partitioning().partition_count()))
        }
    }

    /// Returns the number of partitions of the plan that the rules optimize for
    /// the input of a Parquet write whose partitions the query defines.
    fn query_partitions(input: Arc<dyn ExecutionPlan>) -> Result<usize> {
        let plan = optimize_writer_input(input, vec![], true, None)?;
        Ok(plan.output_partitioning().partition_count())
    }

    #[test]
    fn test_key_distribution() -> Result<()> {
        assert_eq!(kept_partitions(source(4)?)?, None);
        assert_eq!(kept_partitions(source(32)?)?, None);
        assert_eq!(kept_partitions(projection(source(4)?)?)?, None);
        assert_eq!(kept_partitions(filter(source(4)?)?)?, None);
        assert_eq!(kept_partitions(aggregate(source(4)?, &["p", "o"])?)?, None);
        // A single partition has all rows of every key.
        assert_eq!(kept_partitions(source(1)?)?, Some(1));
        // The groups of the aggregate are distributed by the column.
        assert_eq!(
            kept_partitions(aggregate(source(4)?, &["p"])?)?,
            Some(TARGET_PARTITIONS)
        );
        Ok(())
    }

    #[test]
    fn test_partitions_of_query() -> Result<()> {
        let p = || column("p", 0);
        let o = || column("o", 1);
        let cases = [
            (Partitioning::RoundRobinBatch(3), 3),
            (Partitioning::Hash(vec![o()], 3), 3),
            (Partitioning::Hash(vec![p()], 3), 3),
            (Partitioning::UnknownPartitioning(2), 2),
            (Partitioning::UnknownPartitioning(1), 1),
            (
                Partitioning::RoundRobinBatch(2 * TARGET_PARTITIONS),
                2 * TARGET_PARTITIONS,
            ),
        ];
        for (partitioning, partitions) in cases {
            let name = partitioning.to_string();
            let plan = explicit(partitioning.clone())?;
            assert!(has_query_partitions(&plan), "{name}");
            assert_eq!(query_partitions(plan)?, partitions, "{name}");
            let plan = projection(explicit(partitioning.clone())?)?;
            assert!(has_query_partitions(&plan), "{name}");
            assert_eq!(query_partitions(plan)?, partitions, "{name}");
            let plan = filter(projection(explicit(partitioning.clone())?)?)?;
            assert!(has_query_partitions(&plan), "{name}");
            assert_eq!(query_partitions(plan)?, partitions, "{name}");
            // An aggregate distributes the rows by its groups.
            let plan = aggregate(explicit(partitioning)?, &["p", "o"])?;
            assert!(!has_query_partitions(&plan), "{name}");
        }
        Ok(())
    }

    #[test]
    fn test_broadcast_and_auto_broadcast_joins_preserve_query_partitions() -> Result<()> {
        // Large left input with explicit `repartition(4)` joined against a small right
        // input in `PartitionMode::Auto` (as constructed before `JoinSelection`).
        for join_type in [JoinType::Inner, JoinType::Left] {
            let large = filter(Arc::new(ExplicitRepartitionExec::new(
                source_with_rows(8, 50_000)?,
                Partitioning::RoundRobinBatch(4),
            )))?;
            let small = source_with_rows(1, 5)?;
            let on = vec![(column("p", 0), column("p", 0))];
            let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                large,
                small,
                on,
                None,
                &join_type,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?);
            let optimized =
                optimize_writer_input(Arc::clone(&join), vec![column("p", 0)], true, None)?;
            let text = displayable(optimized.as_ref()).indent(true).to_string();
            assert!(
                !text.contains("KeyDistributionExec"),
                "{join_type:?}:\n{text}"
            );
            assert_eq!(
                optimized.output_partitioning().partition_count(),
                4,
                "{join_type:?}:\n{text}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_coalesce_above_projection_strips_round_robin_and_preserves_sort() -> Result<()> {
        // 4 partitions -> computed projection -> coalesce(10) must yield 4 partitions
        // (not 8 from `TARGET_PARTITIONS`).
        let projected = projection(source(4)?)?;
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            projected,
            Partitioning::UnknownPartitioning(10),
        ));
        let optimized = optimize_writer_input(coalesced, vec![], false, None)?;
        let text = displayable(optimized.as_ref()).indent(true).to_string();
        assert_eq!(
            optimized.output_partitioning().partition_count(),
            4,
            "{text}"
        );
        assert!(!text.contains("RoundRobinBatch"), "{text}");

        // 1 partition -> sortWithinPartitions -> projection -> coalesce(1)
        // with explicit ordering keeps the single sort without adding a second `SortExec`.
        let ord = LexOrdering::new([PhysicalSortExpr::new_default(column("o", 1))])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let sorted: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord.clone(), source(1)?).with_preserve_partitioning(true));
        let projected = projection(sorted)?;
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            projected,
            Partitioning::UnknownPartitioning(1),
        ));
        let optimized = optimize_writer_input(coalesced, vec![], true, Some(ord.clone()))?;
        let text = displayable(optimized.as_ref()).indent(true).to_string();
        assert_eq!(
            optimized.output_partitioning().partition_count(),
            1,
            "{text}"
        );
        assert_eq!(text.matches("SortExec").count(), 1, "{text}");
        assert!(!text.contains("RoundRobinBatch"), "{text}");

        // When `projection(sorted)` hides the sort key `o` (`o + 1 AS o`),
        // `output_ordering()` is `None` (so `WriterInputExec` has `ordering = None`) and
        // `ParquetWriteExec` above (`TestSinkExec`) does not maintain input order. Both
        // projections (below and above `SortExec`) must have their temporary
        // `RoundRobinBatch` stripped while keeping the single `SortExec` on 1 partition.
        let pre_projected = projection(source(1)?)?;
        let sorted_hidden: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord, pre_projected).with_preserve_partitioning(true));
        let post_projected = projection(sorted_hidden)?;
        assert!(post_projected.output_ordering().is_none());
        let coalesced_hidden: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            post_projected,
            Partitioning::UnknownPartitioning(1),
        ));
        let writer_node: Arc<dyn ExecutionPlan> = Arc::new(WriterInputExec::unresolved(
            coalesced_hidden,
            vec![],
            TARGET_PARTITIONS,
            true,
            None,
        ));
        let mut sink_plan: Arc<dyn ExecutionPlan> = Arc::new(TestSinkExec::new(writer_node));
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = TARGET_PARTITIONS;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
            sink_plan = rule.optimize(sink_plan, &config)?;
        }
        let text = displayable(sink_plan.as_ref()).indent(true).to_string();
        assert_eq!(
            sink_plan.output_partitioning().partition_count(),
            1,
            "{text}"
        );
        assert_eq!(text.matches("SortExec").count(), 1, "{text}");
        assert!(!text.contains("RoundRobinBatch"), "{text}");
        Ok(())
    }

    #[test]
    fn test_multi_child_pass_through_operators_preserve_query_partitions() -> Result<()> {
        let rep = |n: usize| -> Result<Arc<dyn ExecutionPlan>> {
            filter(Arc::new(ExplicitRepartitionExec::new(
                source(6)?,
                Partitioning::RoundRobinBatch(n),
            )))
        };
        let small = || source_with_rows(1, 3);

        // CrossJoinExec (streamed right = child 1)
        let cross: Arc<dyn ExecutionPlan> = Arc::new(CrossJoinExec::new(small()?, rep(4)?));
        assert_eq!(query_partitions(cross)?, 4);

        // NestedLoopJoinExec (streamed right = child 1 on Inner / Right / RightSemi / RightAnti)
        for join_type in [
            JoinType::Inner,
            JoinType::Right,
            JoinType::RightSemi,
            JoinType::RightAnti,
        ] {
            let nlj: Arc<dyn ExecutionPlan> = Arc::new(NestedLoopJoinExec::try_new(
                small()?,
                rep(4)?,
                None,
                &join_type,
                None,
            )?);
            assert_eq!(query_partitions(nlj)?, 4, "{join_type:?}");
        }

        // PiecewiseMergeJoinExec (streamed = child 1 on RightSemi / RightAnti)
        for join_type in [JoinType::RightSemi, JoinType::RightAnti] {
            let pwmj: Arc<dyn ExecutionPlan> = Arc::new(PiecewiseMergeJoinExec::try_new(
                small()?,
                rep(4)?,
                (column("o", 1), column("o", 1)),
                Operator::Lt,
                join_type,
                TARGET_PARTITIONS,
            )?);
            assert_eq!(query_partitions(pwmj)?, 4, "{join_type:?}");
        }

        // UnionExec (3 + 2 = 5 partitions when all legs define query partitions;
        // false when a leg has no query partitions)
        let union = UnionExec::try_new(vec![rep(3)?, rep(2)?])?;
        assert!(has_query_partitions(&union));
        assert_eq!(query_partitions(union)?, 5);
        let mixed_union = UnionExec::try_new(vec![rep(3)?, projection(source(2)?)?])?;
        assert!(!has_query_partitions(&mixed_union));

        // ScalarSubqueryExec (main input = child 0)
        let sq_plan: Arc<dyn ExecutionPlan> = Arc::new(PlaceholderRowExec::new(schema()));
        let scalar: Arc<dyn ExecutionPlan> = Arc::new(ScalarSubqueryExec::new(
            rep(4)?,
            vec![ScalarSubqueryLink {
                plan: sq_plan,
                index: SubqueryIndex::new(0),
            }],
            ScalarSubqueryResults::new(1),
        ));
        assert_eq!(query_partitions(scalar)?, 4);

        // MaterializedCteExec (continuation = child 1)
        let buffer = Arc::new(MaterializedCteBuffer::new(0, "cte"));
        let mat_cte: Arc<dyn ExecutionPlan> =
            Arc::new(MaterializedCteExec::new(small()?, rep(4)?, buffer));
        assert_eq!(query_partitions(mat_cte)?, 4);

        // SharedCteExec (main input = child 0)
        let shared_cte = Arc::new(SharedCte::new(
            0,
            "scte".to_string(),
            Partitioning::UnknownPartitioning(1),
        ));
        let shared: Arc<dyn ExecutionPlan> =
            Arc::new(SharedCteExec::new(rep(4)?, vec![(shared_cte, small()?)]));
        assert_eq!(query_partitions(shared)?, 4);

        // BarrierExec (actual plan = last child)
        let barrier: Arc<dyn ExecutionPlan> = Arc::new(BarrierExec::new(
            vec![Arc::new(PlaceholderRowExec::new(schema()))],
            rep(4)?,
        ));
        assert_eq!(query_partitions(barrier)?, 4);

        Ok(())
    }

    #[test]
    fn test_hidden_sort_preserves_partitions_or_single_merged_writer_in_local_mode() -> Result<()> {
        let ord = LexOrdering::new([PhysicalSortExpr::new_default(column("o", 1))])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let drop_sort_key = |input: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ProjectionExec::try_new(
                vec![ProjectionExpr {
                    expr: column("p", 0),
                    alias: "p".to_string(),
                }],
                input,
            )?))
        };
        let optimize_sink = |input: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
            assert!(input.output_ordering().is_none());
            let writer_node: Arc<dyn ExecutionPlan> = Arc::new(WriterInputExec::unresolved(
                input,
                vec![],
                TARGET_PARTITIONS,
                true,
                None,
            ));
            let mut plan: Arc<dyn ExecutionPlan> = Arc::new(TestSinkExec::new(writer_node));
            let mut config = ConfigOptions::default();
            config.execution.target_partitions = TARGET_PARTITIONS;
            config.optimizer.repartition_file_scans = true;
            for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
                plan = rule.optimize(plan, &config)?;
            }
            Ok(plan)
        };

        // 4-partition sortWithinPartitions followed by a column-dropping or computed
        // projection keeps the 4 sorted partitions instead of coalescing unsorted.
        let swp_4: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord.clone(), source(4)?).with_preserve_partitioning(true));
        for hidden in [
            drop_sort_key(Arc::clone(&swp_4))?,
            projection(Arc::clone(&swp_4))?,
        ] {
            let plan = optimize_sink(hidden)?;
            let text = displayable(plan.as_ref()).indent(true).to_string();
            assert_eq!(plan.output_partitioning().partition_count(), 4, "{text}");
            assert_eq!(text.matches("SortExec").count(), 1, "{text}");
            assert!(!text.contains("CoalescePartitionsExec"), "{text}");
            assert!(!text.contains("RoundRobinBatch"), "{text}");
        }

        // Broadcast join -> sortWithinPartitions -> drop sort key keeps 4 sorted partitions.
        let large = source_with_rows(4, 50_000)?;
        let small = source_with_rows(1, 5)?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            large,
            small,
            vec![(column("p", 0), column("p", 0))],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Auto,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let join_ord = LexOrdering::new([PhysicalSortExpr::new_default(column("o", 1))])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let join_swp: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(join_ord, join).with_preserve_partitioning(true));
        let join_plan = optimize_sink(drop_sort_key(join_swp)?)?;
        let join_text = displayable(join_plan.as_ref()).indent(true).to_string();
        assert_eq!(
            join_plan.output_partitioning().partition_count(),
            4,
            "{join_text}"
        );
        assert_eq!(join_text.matches("SortExec").count(), 1, "{join_text}");
        assert!(!join_text.contains("CoalescePartitionsExec"), "{join_text}");
        assert!(!join_text.contains("RoundRobinBatch"), "{join_text}");

        // Global orderBy (both SortExec(preserve_partitioning=false) and SortPreservingMergeExec)
        // followed by a column-dropping projection still writes 1 globally sorted partition.
        let global_sort: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ord.clone(), source(4)?));
        let spm_sort: Arc<dyn ExecutionPlan> =
            Arc::new(SortPreservingMergeExec::new(ord.clone(), swp_4));
        for global in [drop_sort_key(global_sort)?, drop_sort_key(spm_sort)?] {
            let plan = optimize_sink(global)?;
            let text = displayable(plan.as_ref()).indent(true).to_string();
            assert_eq!(plan.output_partitioning().partition_count(), 1, "{text}");
            assert_eq!(text.matches("SortPreservingMergeExec").count(), 1, "{text}");
            assert!(!text.contains("CoalescePartitionsExec"), "{text}");
            assert!(!text.contains("RoundRobinBatch"), "{text}");
        }

        // 1-partition source -> partitioned aggregate -> sortWithinPartitions -> drop sort key:
        // EnsureRequirements expands the aggregate to TARGET_PARTITIONS, and the sorted
        // partitions must not be coalesced unsorted.
        let agg_swp: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord.clone(), aggregate(source(1)?, &["p", "o"])?)
                .with_preserve_partitioning(true),
        );
        let agg_plan = optimize_sink(drop_sort_key(agg_swp)?)?;
        let agg_text = displayable(agg_plan.as_ref()).indent(true).to_string();
        assert_eq!(
            agg_plan.output_partitioning().partition_count(),
            TARGET_PARTITIONS,
            "{agg_text}"
        );
        assert!(!agg_text.contains("CoalescePartitionsExec"), "{agg_text}");

        // 1-partition multi-batch leaf `DataSourceExec` (> batch_size rows) that
        // `EnsureRequirements` splits via `repartition_file_scans = true` keeps its
        // split sorted partitions without inserting an unsorted `CoalescePartitionsExec`.
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..2_000));
        let batch = RecordBatch::try_new(schema(), vec![Arc::clone(&values), values])?;
        let batches = [vec![batch; TARGET_PARTITIONS]];
        let splittable_1part: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&batches, schema(), None)?;
        assert_eq!(splittable_1part.output_partitioning().partition_count(), 1);
        let split_swp: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord, splittable_1part).with_preserve_partitioning(true));
        let split_plan = optimize_sink(drop_sort_key(split_swp)?)?;
        let split_text = displayable(split_plan.as_ref()).indent(true).to_string();
        assert_eq!(
            split_plan.output_partitioning().partition_count(),
            TARGET_PARTITIONS,
            "{split_text}"
        );
        assert_eq!(split_text.matches("SortExec").count(), 1, "{split_text}");
        assert!(
            !split_text.contains("CoalescePartitionsExec"),
            "{split_text}"
        );
        assert!(!split_text.contains("RoundRobinBatch"), "{split_text}");

        Ok(())
    }

    #[test]
    fn test_post_join_selection_sort_and_shared_cte_preservation() -> Result<()> {
        use datafusion::common::Statistics;
        use datafusion::datasource::source::DataSourceExec;
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use sail_function::scalar::math::utils::partition_random::PartitionSeed;
        use sail_physical_plan::coalesce::CoalesceExec;
        use sail_physical_plan::monotonic_id::MonotonicIdExec;
        use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
        use sail_physical_plan::shared_cte::SharedCteScanExec;

        let ord_o = LexOrdering::new([PhysicalSortExpr::new_default(column("o", 1))])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let optimize_sink = |input: Arc<dyn ExecutionPlan>,
                             partition_keys: Vec<Arc<dyn PhysicalExpr>>,
                             single_writer_task: bool|
         -> Result<Arc<dyn ExecutionPlan>> {
            let writer_node: Arc<dyn ExecutionPlan> = Arc::new(WriterInputExec::unresolved(
                input,
                partition_keys,
                TARGET_PARTITIONS,
                single_writer_task,
                None,
            ));
            let mut plan: Arc<dyn ExecutionPlan> = Arc::new(TestSinkExec::new(writer_node));
            let mut config = ConfigOptions::default();
            config.execution.target_partitions = TARGET_PARTITIONS;
            for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
                plan = rule.optimize(plan, &config)?;
            }
            check_plan_tree_sanity(&plan, &config.optimizer)?;
            Ok(plan)
        };
        let sink_ordering = |plan: &Arc<dyn ExecutionPlan>| -> Option<LexOrdering> {
            plan.downcast_ref::<TestSinkExec>()
                .and_then(|s| s.ordering.clone())
        };
        let sink_input_partitions = |plan: &Arc<dyn ExecutionPlan>| -> usize {
            plan.children()[0].output_partitioning().partition_count()
        };

        // 1. Ordered source without query sort does not require a sort.
        let ordered_src_cfg = MemorySourceConfig::try_new(&[vec![], vec![]], schema(), None)?
            .try_with_sort_information(vec![ord_o.clone()])?;
        let ordered_src: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(ordered_src_cfg);
        let ordered_plan = optimize_sink(ordered_src, vec![], true)?;
        assert_eq!(sink_ordering(&ordered_plan), None);
        assert!(
            !displayable(ordered_plan.as_ref())
                .indent(false)
                .to_string()
                .contains("SortPreservingMergeExec")
        );

        // 2. Broadcast LeftSemi (pre-JoinSelection Auto mode) over SWP + MonotonicIdExec /
        //    SeededRandomExec and over orderBy + GlobalLimitExec preserves sort in local mode.
        let large_base = source_with_rows(4, 20_000)?;
        let small = source_with_rows(1, 5)?;
        let swp_large: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord_o.clone(), large_base.clone()).with_preserve_partitioning(true),
        );
        let mut mono_fields = schema().fields().to_vec();
        mono_fields.push(Arc::new(Field::new("mid", DataType::Int64, false)));
        let with_mono: Arc<dyn ExecutionPlan> = Arc::new(MonotonicIdExec::try_new(
            Arc::clone(&swp_large),
            "mid".to_string(),
            Arc::new(Schema::new(mono_fields)),
        )?);
        let mut rand_fields = schema().fields().to_vec();
        rand_fields.push(Arc::new(Field::new("r", DataType::Float64, false)));
        let with_rand: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
            swp_large,
            vec![SeededRandomExprColumn {
                name: "r".to_string(),
                expr: lit(0.5_f64),
                seed: PartitionSeed::Offset,
            }],
            Arc::new(Schema::new(rand_fields)),
        )?);
        let orderby_limit: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
            Arc::new(SortExec::new(ord_o.clone(), large_base)),
            0,
            Some(18_000),
        ));
        for streamed in [with_mono, with_rand, orderby_limit] {
            let semi_join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
                streamed,
                Arc::clone(&small),
                vec![(column("p", 0), column("p", 0))],
                None,
                &JoinType::LeftSemi,
                None,
                PartitionMode::Auto,
                NullEquality::NullEqualsNothing,
                false,
            )?);
            let plan = optimize_sink(semi_join, vec![], true)?;
            let text = displayable(plan.as_ref()).indent(true).to_string();
            assert_eq!(sink_ordering(&plan), Some(ord_o.clone()), "{text}");
            assert!(!text.contains("CoalescePartitionsExec"), "{text}");
        }

        // 3. UnionExec of sorted inputs preserves sort in both plain and partitionBy modes.
        let leg1: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_o.clone(), source(2)?).with_preserve_partitioning(true));
        let leg2: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_o.clone(), source(2)?).with_preserve_partitioning(true));
        let union = UnionExec::try_new(vec![leg1, leg2])?;
        let union_plain = optimize_sink(Arc::clone(&union), vec![], true)?;
        let union_plain_text = displayable(union_plain.as_ref()).indent(true).to_string();
        assert_eq!(
            sink_ordering(&union_plain),
            Some(ord_o.clone()),
            "{union_plain_text}"
        );
        assert!(
            union_plain_text.contains("SortPreservingMergeExec"),
            "{union_plain_text}"
        );
        let union_part = optimize_sink(union, vec![column("p", 0)], true)?;
        assert_eq!(sink_ordering(&union_part), Some(ord_o.clone()));

        // 4. SharedCteScanExec: post-RewriteExplicitRepartition layouts and SORT BY + 1-row
        //    CrossJoin.
        let hash_cte_body: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            source(4)?,
            Partitioning::Hash(vec![column("p", 0)], 3),
        )?);
        let coal2_cte_body: Arc<dyn ExecutionPlan> = Arc::new(CoalesceExec::new(source(4)?, 2));
        let coal1_cte_body: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(source(4)?));
        for (cte_body, expected_parts) in
            [(hash_cte_body, 3), (coal2_cte_body, 2), (coal1_cte_body, 1)]
        {
            let cte = Arc::new(
                SharedCte::new(0, "c".to_string(), cte_body.output_partitioning().clone())
                    .with_plan(Arc::clone(&cte_body)),
            );
            let scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
                cte,
                schema(),
                &Statistics::new_unknown(&schema()),
                None,
            ));
            assert!(has_query_partitions(&scan));
            let plan = optimize_sink(scan, vec![], true)?;
            assert_eq!(sink_input_partitions(&plan), expected_parts);
        }

        // No-op COALESCE(4) on 4-partition CTE body keeps `has_query_partitions == true`
        // via `SharedCte::with_query_partitions(true)` (set by `SharedCtePlanner::add`).
        let mut opt_cte_body: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            source(4)?,
            Partitioning::UnknownPartitioning(4),
        ));
        let mut cte_cfg = ConfigOptions::default();
        cte_cfg.execution.target_partitions = TARGET_PARTITIONS;
        for rule in get_physical_optimizers(PhysicalOptimizerOptions::default()) {
            opt_cte_body = rule.optimize(opt_cte_body, &cte_cfg)?;
        }
        let noop_cte = Arc::new(
            SharedCte::new(
                3,
                "nc".to_string(),
                opt_cte_body.output_partitioning().clone(),
            )
            .with_plan(opt_cte_body)
            .with_query_partitions(true),
        );
        let noop_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            noop_cte,
            schema(),
            &Statistics::new_unknown(&schema()),
            None,
        ));
        assert!(has_query_partitions(&noop_scan));
        let noop_plan = optimize_sink(noop_scan, vec![], true)?;
        assert_eq!(sink_input_partitions(&noop_plan), 4);

        // SharedCteScanExec with SORT BY + CrossJoinExec(1-row Final scalar aggregate)
        let sorted_cte_body: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_o.clone(), source(4)?).with_preserve_partitioning(true));
        let sorted_cte = Arc::new(
            SharedCte::new(
                1,
                "sc".to_string(),
                sorted_cte_body.output_partitioning().clone(),
            )
            .with_plan(sorted_cte_body),
        );
        let sorted_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&sorted_cte),
            schema(),
            &Statistics::new_unknown(&schema()),
            None,
        ));
        let count_fn = Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![lit(1_i64)])
                .schema(schema())
                .alias("cnt")
                .build()?,
        );
        let scalar_partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            vec![count_fn.clone()],
            vec![None],
            source(4)?,
            schema(),
        )?);
        let scalar_final: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            PhysicalGroupBy::new_single(vec![]),
            vec![count_fn],
            vec![None],
            scalar_partial,
            schema(),
        )?);
        // SharedCteScanExec with visible SORT BY + CrossJoinExec(1-row Final scalar aggregate):
        // because `SharedCteScanExec` propagates `EquivalenceProperties`, local mode merges the 4
        // sorted partitions into 1 globally sorted writer via `SortPreservingMergeExec` with zero
        // re-sort and zero `CoalescePartitionsExec`.
        let cross: Arc<dyn ExecutionPlan> = Arc::new(CrossJoinExec::new(
            Arc::clone(&scalar_final),
            Arc::clone(&sorted_scan),
        ));
        let cross_plain = optimize_sink(cross, vec![], true)?;
        let cross_text = displayable(cross_plain.as_ref()).indent(true).to_string();
        assert_eq!(sink_input_partitions(&cross_plain), 1, "{cross_text}");
        assert!(
            cross_text.contains("SortPreservingMergeExec"),
            "{cross_text}"
        );
        assert!(
            !cross_text.contains("CoalescePartitionsExec"),
            "{cross_text}"
        );
        assert!(!cross_text.contains("SortExec"), "{cross_text}");

        // When the CTE sort column `o` is hidden (`projection = [0]`), local mode keeps the 4
        // sorted partitions without coalescing them.
        let hidden_cte_schema =
            Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, false)]));
        let hidden_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            Arc::clone(&sorted_cte),
            hidden_cte_schema,
            &Statistics::new_unknown(&schema()),
            Some(vec![0]),
        ));
        let hidden_cross: Arc<dyn ExecutionPlan> =
            Arc::new(CrossJoinExec::new(scalar_final, hidden_scan));
        let hidden_plain = optimize_sink(hidden_cross, vec![], true)?;
        let hidden_text = displayable(hidden_plain.as_ref()).indent(true).to_string();
        assert_eq!(sink_input_partitions(&hidden_plain), 4, "{hidden_text}");
        assert!(
            !hidden_text.contains("CoalescePartitionsExec"),
            "{hidden_text}"
        );

        // SharedCteScanExec with REPARTITION(3) + SORT BY + partitionBy("p") keeps 3 partitions,
        // records `ordering = Some([o])` on the sink, and passes `check_plan_tree_sanity`.
        let repart_sorted_body: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                ord_o.clone(),
                Arc::new(ExplicitRepartitionExec::new(
                    source(4)?,
                    Partitioning::RoundRobinBatch(3),
                )),
            )
            .with_preserve_partitioning(true),
        );
        let repart_sorted_cte = Arc::new(
            SharedCte::new(
                2,
                "rsc".to_string(),
                repart_sorted_body.output_partitioning().clone(),
            )
            .with_plan(repart_sorted_body),
        );
        let repart_sorted_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            repart_sorted_cte,
            schema(),
            &Statistics::new_unknown(&schema()),
            None,
        ));
        let repart_sorted_part = optimize_sink(repart_sorted_scan, vec![column("p", 0)], true)?;
        assert_eq!(sink_input_partitions(&repart_sorted_part), 3);
        assert_eq!(sink_ordering(&repart_sorted_part), Some(ord_o));

        // 5. Partial-prefix hidden sort (`sortWithinPartitions("p", "o")` -> `p, o + 1 AS o`)
        //    keeps the 4 sorted partitions instead of merging on `p` alone.
        let ord_po = LexOrdering::new([
            PhysicalSortExpr::new_default(column("p", 0)),
            PhysicalSortExpr::new_default(column("o", 1)),
        ])
        .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let swp_po: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_po.clone(), source(4)?).with_preserve_partitioning(true));
        let partial_proj = projection(swp_po)?;
        assert!(partial_proj.output_ordering().is_some());
        let partial_plan = optimize_sink(partial_proj, vec![], true)?;
        let partial_text = displayable(partial_plan.as_ref()).indent(true).to_string();
        assert_eq!(sink_input_partitions(&partial_plan), 4, "{partial_text}");
        assert!(
            !partial_text.contains("SortPreservingMergeExec"),
            "{partial_text}"
        );

        // 6. Explicit repartition(3) + sortWithinPartitions + computed projection + partitionBy
        //    keeps the 3 explicit partitions across `OutputRequirementExec` without reshuffling.
        let repart3_swp: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                ord_po,
                Arc::new(ExplicitRepartitionExec::new(
                    source(4)?,
                    Partitioning::RoundRobinBatch(3),
                )),
            )
            .with_preserve_partitioning(true),
        );
        let repart3_proj_part =
            optimize_sink(projection(repart3_swp)?, vec![column("p", 0)], true)?;
        let repart3_text = displayable(repart3_proj_part.as_ref())
            .indent(true)
            .to_string();
        assert_eq!(
            sink_input_partitions(&repart3_proj_part),
            3,
            "{repart3_text}"
        );
        assert!(
            !repart3_text.contains("RepartitionExec: partitioning=Hash"),
            "{repart3_text}"
        );

        Ok(())
    }

    #[derive(Debug)]
    struct TestSinkExec {
        input: Arc<dyn ExecutionPlan>,
        ordering: Option<LexOrdering>,
        require_ordering: bool,
        properties: Arc<datafusion::physical_plan::PlanProperties>,
    }

    impl TestSinkExec {
        fn new(input: Arc<dyn ExecutionPlan>) -> Self {
            Self::with_ordering(input, None, false)
        }

        fn with_ordering(
            input: Arc<dyn ExecutionPlan>,
            ordering: Option<LexOrdering>,
            require_ordering: bool,
        ) -> Self {
            let count_schema = Arc::new(Schema::new(vec![Field::new(
                "count",
                DataType::UInt64,
                false,
            )]));
            let properties = Arc::new(
                datafusion::physical_plan::PlanProperties::new(
                    datafusion::physical_expr::EquivalenceProperties::new(count_schema),
                    Partitioning::UnknownPartitioning(
                        input.output_partitioning().partition_count().max(1),
                    ),
                    datafusion::physical_plan::execution_plan::EmissionType::Final,
                    datafusion::physical_plan::execution_plan::Boundedness::Bounded,
                )
                .with_evaluation_type(
                    datafusion::physical_plan::execution_plan::EvaluationType::Eager,
                )
                .with_scheduling_type(
                    datafusion::physical_plan::execution_plan::SchedulingType::Cooperative,
                ),
            );
            Self {
                input,
                ordering,
                require_ordering,
                properties,
            }
        }
    }

    impl datafusion::physical_plan::DisplayAs for TestSinkExec {
        fn fmt_as(
            &self,
            _t: datafusion::physical_plan::DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            write!(f, "TestSinkExec")
        }
    }

    impl ExecutionPlan for TestSinkExec {
        fn name(&self) -> &'static str {
            "TestSinkExec"
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            &self.properties
        }

        fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
            if !self.require_ordering || self.input.is::<WriterInputExec>() {
                return vec![None];
            }
            vec![self.ordering.clone().map(Into::into)]
        }

        fn benefits_from_input_partitioning(&self) -> Vec<bool> {
            vec![false]
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.input]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let [input] = children.as_slice() else {
                return Err(internal_datafusion_err!("expected 1 child"));
            };
            let (ordering, require_ordering) = match input.downcast_ref::<WriterInputExec>() {
                Some(writer_input) => (
                    writer_input.file_ordering().cloned(),
                    writer_input.ordering().is_some(),
                ),
                None => (self.ordering.clone(), self.require_ordering),
            };
            Ok(Arc::new(Self::with_ordering(
                Arc::clone(input),
                ordering,
                require_ordering,
            )))
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<datafusion::execution::TaskContext>,
        ) -> Result<datafusion::execution::SendableRecordBatchStream> {
            Err(internal_datafusion_err!("not executed in optimizer test"))
        }
    }
}
