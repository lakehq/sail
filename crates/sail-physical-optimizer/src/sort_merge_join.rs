// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use log::debug;

const SMJ_JOIN_TYPES: [JoinType; 8] = [
    JoinType::Inner,
    JoinType::Left,
    JoinType::Right,
    JoinType::Full,
    JoinType::LeftSemi,
    JoinType::LeftAnti,
    JoinType::RightSemi,
    JoinType::RightAnti,
];

/// Physical optimizer rule that converts partitioned [`HashJoinExec`] nodes whose
/// estimated build-side byte size meets or exceeds `threshold_bytes` into spillable
/// [`SortMergeJoinExec`] nodes.
///
/// This runs after `JoinSelection` (so small broadcast `CollectLeft` joins are untouched
/// and the smaller input has already been placed on the left build side) and before
/// `OffsetSafeRequirements` / `EnsureRequirements` (so required hash repartitioning and
/// `SortExec` operators are inserted automatically).
#[derive(Debug, Clone)]
pub struct SelectLargeSortMergeJoin {
    threshold_bytes: u64,
}

impl SelectLargeSortMergeJoin {
    pub fn new(threshold_bytes: u64) -> Self {
        Self { threshold_bytes }
    }
}

/// Key types supported by DataFusion's `SortMergeJoinExec` runtime comparator
/// (`datafusion_physical_plan::joins::utils::JoinKeyComparator`, backed by
/// `arrow_ord::ord::make_comparator` with float `-0.0` normalization) and `SortExec`.
fn is_smj_supported_key_type(data_type: &DataType) -> bool {
    data_type.is_numeric()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Duration(_)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
        )
}

impl PhysicalOptimizerRule for SelectLargeSortMergeJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Defensive early exits: `target_partitions <= 1` or `!repartition_joins` should
        // already prevent `JoinSelection` from producing `Partitioned` hash joins.
        if self.threshold_bytes == 0
            || config.execution.target_partitions <= 1
            || !config.optimizer.repartition_joins
        {
            return Ok(plan);
        }
        let statistics = StatisticsContext::new_with_registry(crate::sail_statistics_registry());
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            // `join.null_aware` is checked defensively even though null-aware joins currently
            // use `CollectLeft` mode.
            if !matches!(join.partition_mode(), PartitionMode::Partitioned)
                || join.null_aware
                || !SMJ_JOIN_TYPES.contains(join.join_type())
            {
                return Ok(Transformed::no(node));
            }
            let left_schema = join.left().schema();
            let right_schema = join.right().schema();
            let keys_supported = join.on().iter().all(|(l, r)| {
                l.data_type(&left_schema).is_ok_and(|lt| {
                    r.data_type(&right_schema)
                        .is_ok_and(|rt| lt == rt && is_smj_supported_key_type(&lt))
                })
            });
            if !keys_supported {
                return Ok(Transformed::no(node));
            }
            // The left side is assumed to be the build side after `JoinSelection` (which swaps
            // the smaller input to the left for `Partitioned` hash joins when stats are known),
            // so `join.left()` determines the in-memory hash table footprint.
            let Ok(stats) = statistics.compute(join.left().as_ref(), &StatisticsArgs::new()) else {
                return Ok(Transformed::no(node));
            };
            let Some(&left_bytes) = stats.total_byte_size.get_value() else {
                return Ok(Transformed::no(node));
            };
            if u64::try_from(left_bytes).unwrap_or(u64::MAX) < self.threshold_bytes {
                return Ok(Transformed::no(node));
            }
            let sort_options = vec![SortOptions::default(); join.on().len()];
            let smj = SortMergeJoinExec::try_new(
                Arc::clone(join.left()),
                Arc::clone(join.right()),
                join.on().to_vec(),
                join.filter().cloned(),
                *join.join_type(),
                sort_options,
                join.null_equality(),
            )
            .and_then(|smj| match join.projection.as_deref() {
                Some(projection) => smj.with_projection(Some(projection.to_vec())),
                None => Ok(smj),
            });
            match smj {
                Ok(smj) => Ok(Transformed::yes(Arc::new(smj) as Arc<dyn ExecutionPlan>)),
                Err(err) => {
                    debug!(
                        "SelectLargeSortMergeJoin: keeping HashJoinExec because constructing SortMergeJoinExec failed: {err}"
                    );
                    Ok(Transformed::no(node))
                }
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "SelectLargeSortMergeJoin"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::assert_batches_sorted_eq;
    use datafusion::common::stats::Precision;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{JoinSide, NullEquality, Statistics};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, col};
    use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties, collect};

    use super::*;
    use crate::{PhysicalOptimizerOptions, get_physical_optimizers};

    #[derive(Debug)]
    struct StatsExec {
        inner: Arc<dyn ExecutionPlan>,
        bytes: Option<usize>,
    }

    impl DisplayAs for StatsExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            self.inner.fmt_as(t, f)
        }
    }

    impl ExecutionPlan for StatsExec {
        fn name(&self) -> &str {
            "StatsExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.inner.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.inner.execute(partition, context)
        }

        fn partition_statistics(&self, _partition: Option<usize>) -> Result<Arc<Statistics>> {
            let mut stats = Statistics::new_unknown(&self.schema());
            stats.total_byte_size = match self.bytes {
                Some(b) => Precision::Inexact(b),
                None => Precision::Absent,
            };
            Ok(Arc::new(stats))
        }
    }

    fn placeholder_input(
        name: &str,
        key_type: DataType,
        bytes: Option<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{name}_id"), key_type, true),
            Field::new(format!("{name}_val"), DataType::Int64, true),
        ]));
        Arc::new(StatsExec {
            inner: Arc::new(PlaceholderRowExec::new(schema)),
            bytes,
        })
    }

    fn memory_input(batch: &RecordBatch, bytes: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let src = DataSourceExec::from_data_source(MemorySourceConfig::try_new(
            &[vec![batch.clone()]],
            batch.schema(),
            None,
        )?);
        Ok(Arc::new(StatsExec {
            inner: src,
            bytes: Some(bytes),
        }))
    }

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        mode: PartitionMode,
        projection: Option<Vec<usize>>,
        filter: Option<JoinFilter>,
        null_equality: NullEquality,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let left_schema = left.schema();
        let right_schema = right.schema();
        let on = vec![(
            col(left_schema.field(0).name(), &left_schema)?,
            col(right_schema.field(0).name(), &right_schema)?,
        )];
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            filter,
            &join_type,
            projection,
            mode,
            null_equality,
            false,
        )?))
    }

    fn make_filter() -> JoinFilter {
        let filter_schema = Arc::new(Schema::new(vec![
            Field::new("l_val", DataType::Int64, true),
            Field::new("r_val", DataType::Int64, true),
        ]));
        let expr = Arc::new(BinaryExpr::new(
            col("l_val", &filter_schema).unwrap(),
            Operator::Lt,
            col("r_val", &filter_schema).unwrap(),
        ));
        JoinFilter::new(
            expr,
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Right,
                },
            ],
            filter_schema,
        )
    }

    fn test_config() -> ConfigOptions {
        let mut cfg = ConfigOptions::default();
        cfg.execution.target_partitions = 4;
        cfg.optimizer.hash_join_single_partition_threshold = 0;
        cfg.optimizer.hash_join_single_partition_threshold_rows = 0;
        cfg
    }

    fn make_batch(prefix: &str, keys: ArrayRef, vals: &[Option<i64>]) -> Result<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}_id"), keys.data_type().clone(), true),
            Field::new(format!("{prefix}_val"), DataType::Int64, true),
        ]));
        Ok(RecordBatch::try_new(
            schema,
            vec![keys, Arc::new(Int64Array::from(vals.to_vec()))],
        )?)
    }

    fn optimize_with_pipeline(
        mut plan: Arc<dyn ExecutionPlan>,
        options: PhysicalOptimizerOptions,
        cfg: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        for rule in get_physical_optimizers(options) {
            plan = rule.optimize(plan, cfg)?;
        }
        Ok(plan)
    }

    fn optimize_hj_and_smj(
        left_batch: &RecordBatch,
        right_batch: &RecordBatch,
        join_type: JoinType,
        filter: Option<JoinFilter>,
        null_equality: NullEquality,
        cfg: &ConfigOptions,
    ) -> Result<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
        let build = || {
            hash_join(
                memory_input(left_batch, 200_000)?,
                memory_input(right_batch, 500_000)?,
                join_type,
                PartitionMode::Partitioned,
                None,
                filter.clone(),
                null_equality,
            )
        };
        let hj = optimize_with_pipeline(build()?, PhysicalOptimizerOptions::default(), cfg)?;
        let smj = optimize_with_pipeline(
            build()?,
            PhysicalOptimizerOptions {
                sort_merge_join_threshold_bytes: 100_000,
                ..Default::default()
            },
            cfg,
        )?;
        Ok((hj, smj))
    }

    fn placeholder_join(
        left_bytes: Option<usize>,
        mode: PartitionMode,
        join_type: JoinType,
        key_type: DataType,
        projection: Option<Vec<usize>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        hash_join(
            placeholder_input("l", key_type.clone(), left_bytes),
            placeholder_input("r", key_type, Some(500_000)),
            join_type,
            mode,
            projection,
            None,
            NullEquality::NullEqualsNothing,
        )
    }

    fn has_op<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> bool {
        plan.exists(|node| Ok(node.downcast_ref::<T>().is_some()))
            .unwrap()
    }

    fn sorted_formatted_rows(batches: &[RecordBatch]) -> Result<Vec<String>> {
        let mut lines: Vec<String> = pretty_format_batches(batches)?
            .to_string()
            .lines()
            .map(str::to_string)
            .collect();
        lines.sort();
        Ok(lines)
    }

    async fn assert_smj_matches_hj(
        left_batch: &RecordBatch,
        right_batch: &RecordBatch,
        join_type: JoinType,
        filter: Option<JoinFilter>,
        null_equality: NullEquality,
        cfg: &ConfigOptions,
        task_ctx: &Arc<TaskContext>,
        label: &str,
    ) -> Result<(Arc<dyn ExecutionPlan>, Vec<RecordBatch>)> {
        let (hj_plan, smj_plan) = optimize_hj_and_smj(
            left_batch,
            right_batch,
            join_type,
            filter,
            null_equality,
            cfg,
        )?;
        assert_eq!(smj_plan.schema(), hj_plan.schema(), "{label}");
        assert!(has_op::<HashJoinExec>(&hj_plan), "expected HJ for {label}");
        assert!(
            has_op::<SortMergeJoinExec>(&smj_plan),
            "expected SMJ for {label}"
        );
        let hj_batches = collect(hj_plan, Arc::clone(task_ctx)).await?;
        let smj_batches = collect(Arc::clone(&smj_plan), Arc::clone(task_ctx)).await?;
        assert_eq!(
            sorted_formatted_rows(&smj_batches)?,
            sorted_formatted_rows(&hj_batches)?,
            "row mismatch for {label}"
        );
        Ok((smj_plan, smj_batches))
    }

    #[test]
    fn converts_large_and_exact_threshold_and_preserves_projection() -> Result<()> {
        let cfg = test_config();
        let rule = SelectLargeSortMergeJoin::new(100_000);
        for (label, left_bytes, projection, expect_smj) in [
            (
                "above threshold with projection",
                Some(200_000),
                Some(vec![3, 1]),
                true,
            ),
            ("exact boundary", Some(100_000), None, true),
            ("below threshold", Some(99_999), None, false),
        ] {
            let plan = placeholder_join(
                left_bytes,
                PartitionMode::Partitioned,
                JoinType::Inner,
                DataType::Int32,
                projection,
            )?;
            let expected_schema = plan.schema();
            let opt = rule.optimize(plan, &cfg)?;
            assert_eq!(opt.schema(), expected_schema, "{label}");
            assert_eq!(
                opt.downcast_ref::<SortMergeJoinExec>().is_some(),
                expect_smj,
                "{label}"
            );
            assert_eq!(
                opt.downcast_ref::<HashJoinExec>().is_some(),
                !expect_smj,
                "{label}"
            );
        }
        Ok(())
    }

    #[test]
    fn skips_when_disabled_or_config_disallows_repartitioning() -> Result<()> {
        let large = placeholder_join(
            Some(200_000),
            PartitionMode::Partitioned,
            JoinType::Inner,
            DataType::Int32,
            None,
        )?;
        let mut single_part = test_config();
        single_part.execution.target_partitions = 1;
        let mut no_repart = test_config();
        no_repart.optimizer.repartition_joins = false;

        for (label, threshold, cfg) in [
            ("threshold 0", 0, test_config()),
            ("target_partitions <= 1", 100_000, single_part),
            ("repartition_joins = false", 100_000, no_repart),
        ] {
            let opt =
                SelectLargeSortMergeJoin::new(threshold).optimize(Arc::clone(&large), &cfg)?;
            assert!(opt.downcast_ref::<HashJoinExec>().is_some(), "{label}");
        }
        Ok(())
    }

    #[test]
    fn skips_ineligible_joins() -> Result<()> {
        let cfg = test_config();
        let rule = SelectLargeSortMergeJoin::new(100_000);
        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));

        for (label, left_bytes, mode, join_type, key_type) in [
            (
                "CollectLeft broadcast",
                Some(200_000),
                PartitionMode::CollectLeft,
                JoinType::Inner,
                DataType::Int32,
            ),
            (
                "absent total_byte_size",
                None,
                PartitionMode::Partitioned,
                JoinType::Inner,
                DataType::Int32,
            ),
            (
                "unsupported LeftMark",
                Some(200_000),
                PartitionMode::Partitioned,
                JoinType::LeftMark,
                DataType::Int32,
            ),
            (
                "unsupported nested List key",
                Some(200_000),
                PartitionMode::Partitioned,
                JoinType::Inner,
                list_type,
            ),
        ] {
            let plan = placeholder_join(left_bytes, mode, join_type, key_type, None)?;
            assert!(
                rule.optimize(plan, &cfg)?
                    .downcast_ref::<HashJoinExec>()
                    .is_some(),
                "expected HashJoinExec for {label}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn differential_all_supported_join_types_with_nulls_and_filters_match_hash_join()
    -> Result<()> {
        let left_batch = make_batch(
            "l",
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(1),
                Some(2),
                Some(3),
                None,
            ])),
            &[Some(10), Some(50), Some(20), Some(30), Some(99)],
        )?;
        let right_batch = make_batch(
            "r",
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(4), None])),
            &[Some(25), Some(20), Some(40), Some(99)],
        )?;

        let join_filter = make_filter();
        let cfg = test_config();
        let task_ctx = Arc::new(TaskContext::default());

        for join_type in SMJ_JOIN_TYPES {
            for with_filter in [false, true] {
                let (smj_plan, smj_batches) = assert_smj_matches_hj(
                    &left_batch,
                    &right_batch,
                    join_type,
                    with_filter.then(|| join_filter.clone()),
                    NullEquality::NullEqualsNothing,
                    &cfg,
                    &task_ctx,
                    &format!("join_type={join_type:?}, with_filter={with_filter}"),
                )
                .await?;
                if join_type == JoinType::Inner && !with_filter {
                    assert!(has_op::<SortExec>(&smj_plan));
                    assert!(has_op::<RepartitionExec>(&smj_plan));
                    assert_batches_sorted_eq!(
                        [
                            "+------+-------+------+-------+",
                            "| l_id | l_val | r_id | r_val |",
                            "+------+-------+------+-------+",
                            "| 1    | 10    | 1    | 25    |",
                            "| 1    | 50    | 1    | 25    |",
                            "| 2    | 20    | 2    | 20    |",
                            "+------+-------+------+-------+",
                        ],
                        &smj_batches
                    );
                }
            }
        }

        assert_smj_matches_hj(
            &left_batch,
            &right_batch,
            JoinType::Inner,
            None,
            NullEquality::NullEqualsNull,
            &cfg,
            &task_ctx,
            "NullEqualsNull",
        )
        .await?;
        Ok(())
    }
}
