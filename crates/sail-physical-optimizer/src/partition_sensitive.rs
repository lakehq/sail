// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, Partitioning, replace_children_if_necessary,
};
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::partition_layout::{
    has_layout_or_sort_on_spine, is_partition_sensitive, partition_preserving_child,
};
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::tail::TailExec;
use sail_physical_plan::writer_input::{WriterInputExec, WriterInputMode};

/// Preserves explicit query layouts, query sorts, and the input partitions of operators
/// whose output depends on per-partition row grouping and row order (`MonotonicIdExec`,
/// `SparkPartitionIdExec`, `SeededRandomExec`, `TailExec`, `GlobalLimitExec`,
/// `CoalescePartitionsExec`, `DeltaWriterExec`, `IcebergWriterExec`, `WriterInputExec`,
/// and the root plan).
#[derive(Debug, Default)]
pub struct KeepPartitionSensitiveInputs;

impl PhysicalOptimizerRule for KeepPartitionSensitiveInputs {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let root_is_writer_input = plan.is::<WriterInputExec>();
        let plan = plan
            .transform_up(|plan| {
                // Arm A: WriterInputExec
                if let Some(writer) = plan.downcast_ref::<WriterInputExec>() {
                    return match writer.mode() {
                        WriterInputMode::Unresolved { .. }
                        | WriterInputMode::SinglePartition
                        | WriterInputMode::Passthrough => {
                            let input = Arc::clone(writer.input());
                            let has_query_layout_or_sort = if writer.explicit_ordering()
                                && let Some(sort) = input.downcast_ref::<SortExec>()
                            {
                                has_layout_or_sort_on_spine(sort.input())
                            } else {
                                has_layout_or_sort_on_spine(&input)
                            };
                            if has_query_layout_or_sort {
                                Ok(Transformed::yes(strip_round_robin(input)?.data))
                            } else {
                                Ok(Transformed::yes(input))
                            }
                        }
                        WriterInputMode::QueryPartitions => {
                            if writer.ordering().is_some()
                                && let Some(sort) = writer.input().downcast_ref::<SortExec>()
                                && sort.fetch().is_none()
                            {
                                let sort_input = strip_round_robin(Arc::clone(sort.input()))?.data;
                                if (sort.preserve_partitioning()
                                    || sort_input.output_partitioning().partition_count() <= 1)
                                    && sort_input
                                        .equivalence_properties()
                                        .ordering_satisfy(sort.expr().iter().cloned())?
                                {
                                    return Ok(Transformed::yes(sort_input));
                                }
                                return Ok(Transformed::yes(replace_children_if_necessary(
                                    Arc::clone(writer.input()),
                                    vec![sort_input],
                                )?));
                            }
                            let stripped = strip_round_robin(Arc::clone(writer.input()))?;
                            Ok(Transformed::yes(stripped.data))
                        }
                    };
                }

                // Arm B: TailExec and GlobalLimitExec
                if let Some(input) = positional_input(&plan) {
                    let input = Arc::clone(input);
                    let merge =
                        if let Some(coalesce) = input.downcast_ref::<CoalescePartitionsExec>() {
                            Some((coalesce.input(), coalesce.fetch()))
                        } else if plan.is::<TailExec>() {
                            input
                                .downcast_ref::<SortPreservingMergeExec>()
                                .map(|merge| (merge.input(), merge.fetch()))
                        } else {
                            None
                        };
                    let input = match merge {
                        Some((child, fetch)) => {
                            strip_round_robin(Arc::clone(child))?.map_data(|child| {
                                unwrap_or_replace_single_partition(Arc::clone(&input), fetch, child)
                            })?
                        }
                        None => strip_round_robin(input)?,
                    };
                    if !input.transformed {
                        return Ok(Transformed::no(plan));
                    }
                    return Ok(Transformed::yes(replace_children_if_necessary(
                        plan,
                        vec![input.data],
                    )?));
                }

                // Arm C: CoalescePartitionsExec (from LimitPushdown / DataSinkExec / SinglePartition)
                if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>()
                    && has_layout_or_sort_on_spine(coalesce.input())
                {
                    let stripped = strip_round_robin(Arc::clone(coalesce.input()))?;
                    if !stripped.transformed {
                        return Ok(Transformed::no(plan));
                    }
                    let fetch = coalesce.fetch();
                    return Ok(Transformed::yes(unwrap_or_replace_single_partition(
                        plan,
                        fetch,
                        stripped.data,
                    )?));
                }

                // Arm D: DeltaWriterExec and IcebergWriterExec
                if matches!(plan.name(), "DeltaWriterExec" | "IcebergWriterExec")
                    && let [child] = plan.children().as_slice()
                    && sink_has_layout_or_sort(&plan, child)
                {
                    let stripped = strip_round_robin(Arc::clone(child))?;
                    if !stripped.transformed {
                        return Ok(Transformed::no(plan));
                    }
                    return Ok(Transformed::yes(replace_children_if_necessary(
                        plan,
                        vec![stripped.data],
                    )?));
                }

                // Arm E: Partition-sensitive operators (`MonotonicIdExec`, `SparkPartitionIdExec`,
                // `SeededRandomExec`) and adjacent `RoundRobinBatch` coalescing.
                if let Some(input) = round_robin_input(&plan)
                    && let Some(inner) = round_robin_input(input)
                    && is_partition_sensitive(inner)
                {
                    let input = Arc::clone(inner);
                    return Ok(Transformed::yes(replace_children_if_necessary(
                        plan,
                        vec![input],
                    )?));
                }
                if !is_partition_sensitive(&plan) {
                    return Ok(Transformed::no(plan));
                }
                let children = plan.children();
                let [child] = children.as_slice() else {
                    return Ok(Transformed::no(plan));
                };
                let child = strip_round_robin(Arc::clone(child))?;
                if !child.transformed {
                    return Ok(Transformed::no(plan));
                }
                let partitions = plan.output_partitioning().partition_count();
                let ordering = plan.output_ordering().cloned();
                let plan = replace_children_if_necessary(Arc::clone(&plan), vec![child.data])?;
                if plan.output_partitioning().partition_count() == partitions {
                    return Ok(Transformed::yes(plan));
                }
                let repartition: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                    Arc::clone(&plan),
                    Partitioning::RoundRobinBatch(partitions),
                )?);
                if ordering.is_some() && repartition.output_ordering() != ordering.as_ref() {
                    return Ok(Transformed::yes(plan));
                }
                Ok(Transformed::yes(repartition))
            })
            .data()?;

        if !root_is_writer_input && has_layout_or_sort_on_spine(&plan) {
            return Ok(strip_round_robin(plan)?.data);
        }
        Ok(plan)
    }

    fn name(&self) -> &str {
        "KeepPartitionSensitiveInputs"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Returns the input of a `TailExec`, an offset over unordered `CoalescePartitionsExec`,
/// or a `GlobalLimitExec` whose input carries an explicit layout or query sort.
fn positional_input(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    if let Some(tail) = plan.downcast_ref::<TailExec>() {
        return Some(tail.input());
    }
    let limit = plan.downcast_ref::<GlobalLimitExec>()?;
    let is_unordered_offset = limit.skip() > 0 && limit.input().is::<CoalescePartitionsExec>();
    (is_unordered_offset || has_layout_or_sort_on_spine(limit.input())).then(|| limit.input())
}

/// Returns whether a `DeltaWriterExec` or `IcebergWriterExec` child carries an explicit
/// query layout or user sort (skipping a partitioned sink's own partition-grouping
/// `SortExec` so plain partitioned writes retain parallel `RoundRobinBatch` fan-out).
fn sink_has_layout_or_sort(sink: &Arc<dyn ExecutionPlan>, child: &Arc<dyn ExecutionPlan>) -> bool {
    let sink_imposes_ordering = sink
        .required_input_ordering()
        .first()
        .and_then(Option::as_ref)
        .is_some();
    if sink_imposes_ordering && let Some(sort) = child.downcast_ref::<SortExec>() {
        return has_layout_or_sort_on_spine(sort.input());
    }
    has_layout_or_sort_on_spine(child)
}

/// Returns the input of a round-robin repartition that does not preserve the order of rows.
fn round_robin_input(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    let repartition = plan.downcast_ref::<RepartitionExec>()?;
    (matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
        && !repartition.preserve_order())
    .then(|| repartition.input())
}

fn unwrap_or_replace_single_partition(
    plan: Arc<dyn ExecutionPlan>,
    fetch: Option<usize>,
    child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if child.output_partitioning().partition_count() == 1 && fetch.is_none() {
        Ok(child)
    } else {
        replace_children_if_necessary(plan, vec![child])
    }
}

/// Unified removal of optimizer-added `RepartitionExec(RoundRobinBatch)` nodes down to
/// the operator that defines the partitions or global sort merge, descending through
/// partition-preserving operators, non-shuffle `coalesce(n)` nodes, single-partition
/// `CoalescePartitionsExec` / `GlobalLimitExec` pass-throughs, `UnionExec` inputs, and
/// multi-child pass-through joins/subqueries/CTEs/barriers.
fn strip_round_robin(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
        && matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
    {
        return Ok(Transformed::yes(
            strip_round_robin(Arc::clone(repartition.input()))?.data,
        ));
    }
    let unary_passthrough =
        if let Some(repartition) = plan.downcast_ref::<ExplicitRepartitionExec>() {
            matches!(
                plan.output_partitioning(),
                Partitioning::UnknownPartitioning(_)
            )
            .then(|| Arc::clone(repartition.input()))
        } else if let Some(coalesce) = plan.downcast_ref::<CoalesceExec>() {
            Some(Arc::clone(coalesce.input()))
        } else if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>()
            && limit.input().output_partitioning().partition_count() <= 1
        {
            Some(Arc::clone(limit.input()))
        } else {
            None
        };
    if let Some(input) = unary_passthrough {
        let child = strip_round_robin(input)?;
        if !child.transformed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(replace_children_if_necessary(
            plan,
            vec![child.data],
        )?));
    }
    if let Some(coalesce) = plan.downcast_ref::<CoalescePartitionsExec>()
        && coalesce.input().output_partitioning().partition_count() <= 1
    {
        let child = strip_round_robin(Arc::clone(coalesce.input()))?;
        if !child.transformed {
            return Ok(Transformed::no(plan));
        }
        let fetch = coalesce.fetch();
        return Ok(Transformed::yes(unwrap_or_replace_single_partition(
            plan, fetch, child.data,
        )?));
    }
    if let Some(union) = plan.downcast_ref::<UnionExec>() {
        let mut transformed = false;
        let mut inputs = Vec::with_capacity(union.inputs().len());
        for input in union.inputs() {
            let stripped = strip_round_robin(Arc::clone(input))?;
            transformed |= stripped.transformed;
            inputs.push(stripped.data);
        }
        if !transformed {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(replace_children_if_necessary(
            plan, inputs,
        )?));
    }
    if let Some(index) = partition_preserving_child(&plan) {
        let mut children: Vec<Arc<dyn ExecutionPlan>> =
            plan.children().into_iter().cloned().collect();
        if let Some(target) = children.get_mut(index) {
            let stripped = strip_round_robin(Arc::clone(target))?;
            if !stripped.transformed {
                return Ok(Transformed::no(plan));
            }
            *target = stripped.data;
            return Ok(Transformed::yes(replace_children_if_necessary(
                plan, children,
            )?));
        }
    }
    Ok(Transformed::no(plan))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{JoinType, NullEquality, internal_datafusion_err, internal_err};
    use datafusion::execution::{SendableRecordBatchStream, TaskContext};
    use datafusion::physical_expr::expressions::{col, lit};
    use datafusion::physical_expr::{
        Distribution, LexOrdering, OrderingRequirements, PhysicalExpr, PhysicalSortExpr,
    };
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, PlanProperties, displayable};
    use sail_physical_plan::monotonic_id::MonotonicIdExec;

    use super::*;

    #[derive(Debug)]
    struct MockNamedWriterExec {
        name: &'static str,
        input: Arc<dyn ExecutionPlan>,
        required_ord: Option<OrderingRequirements>,
        properties: Arc<PlanProperties>,
    }

    impl MockNamedWriterExec {
        fn new(
            name: &'static str,
            input: Arc<dyn ExecutionPlan>,
            required_ord: Option<OrderingRequirements>,
        ) -> Self {
            let properties = Arc::clone(input.properties());
            Self {
                name,
                input,
                required_ord,
                properties,
            }
        }
    }

    impl DisplayAs for MockNamedWriterExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "{}", self.name)
        }
    }

    impl ExecutionPlan for MockNamedWriterExec {
        fn name(&self) -> &'static str {
            self.name
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn required_input_distribution(&self) -> Vec<Distribution> {
            vec![Distribution::UnspecifiedDistribution]
        }

        fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
            vec![self.required_ord.clone()]
        }

        fn maintains_input_order(&self) -> Vec<bool> {
            vec![true]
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
            mut children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if children.len() != 1 {
                return internal_err!("expected 1 child");
            }
            Ok(Arc::new(Self::new(
                self.name,
                children.remove(0),
                self.required_ord.clone(),
            )))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            self.input.execute(partition, context)
        }
    }

    fn source(partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let inputs = (0..partitions)
            .map(|_| {
                Arc::new(PlaceholderRowExec::new(Arc::clone(&schema))) as Arc<dyn ExecutionPlan>
            })
            .collect::<Vec<_>>();
        UnionExec::try_new(inputs)
    }

    fn round_robin(
        input: Arc<dyn ExecutionPlan>,
        partitions: usize,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(RepartitionExec::try_new(
            input,
            Partitioning::RoundRobinBatch(partitions),
        )?))
    }

    fn filter(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let predicate = Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(
            col("a", &input.schema())?,
            datafusion::logical_expr::Operator::GtEq,
            lit(0_i64),
        ));
        Ok(Arc::new(FilterExec::try_new(predicate, input)?))
    }

    fn monotonic_id(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut fields = input.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("id", DataType::Int64, false)));
        Ok(Arc::new(MonotonicIdExec::try_new(
            input,
            "id".to_string(),
            Arc::new(Schema::new(fields)),
        )?))
    }

    fn hash_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        join_type: JoinType,
        mode: PartitionMode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let on = vec![(col("a", &left.schema())?, col("a", &right.schema())?)];
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &join_type,
            None,
            mode,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    fn optimize(plan: Arc<dyn ExecutionPlan>) -> Result<String> {
        let plan = KeepPartitionSensitiveInputs.optimize(plan, &ConfigOptions::default())?;
        Ok(displayable(plan.as_ref()).indent(false).to_string())
    }

    #[test]
    fn round_robin_repartitions_move_into_the_repartition_above_partition_sensitive_operators()
    -> Result<()> {
        let plan = monotonic_id(filter(round_robin(source(2)?, 4)?)?)?;
        let plan = optimize(round_robin(plan, 8)?)?;
        let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
        assert!(
            lines[0].starts_with(
                "RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=2"
            ),
            "{plan}"
        );
        assert!(lines[1].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[2].starts_with("FilterExec"), "{plan}");
        assert!(lines[3].starts_with("UnionExec"), "{plan}");
        assert_eq!(plan.matches("RepartitionExec").count(), 1, "{plan}");
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_tail_are_removed() -> Result<()> {
        for (partitions, sorted) in [(1, false), (3, false), (1, true), (3, true)] {
            let input = filter(round_robin(source(partitions)?, 10)?)?;
            let (input, merge): (Arc<dyn ExecutionPlan>, _) = if sorted {
                let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(col(
                    "a",
                    &input.schema(),
                )?)])
                .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
                let input =
                    Arc::new(SortExec::new(order.clone(), input).with_preserve_partitioning(true));
                (
                    Arc::new(SortPreservingMergeExec::new(order, input)),
                    "SortPreservingMergeExec",
                )
            } else {
                (
                    Arc::new(CoalescePartitionsExec::new(input)),
                    "CoalescePartitionsExec",
                )
            };
            let plan = optimize(Arc::new(TailExec::new(input, 1)))?;
            let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
            let merged = usize::from(partitions > 1);
            assert!(lines[0].starts_with("TailExec"), "{plan}");
            if partitions > 1 {
                assert!(lines[1].starts_with(merge), "{plan}");
            }
            let below = if sorted { "SortExec" } else { "FilterExec" };
            assert!(lines[1 + merged].starts_with(below), "{plan}");
            assert!(!plan.contains("RepartitionExec"), "{plan}");
        }
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_offset_over_unordered_coalesce_are_removed() -> Result<()> {
        for (partitions, fetch) in [(1, None), (3, None), (1, Some(5)), (3, Some(5))] {
            let input = filter(round_robin(source(partitions)?, 10)?)?;
            let input = CoalescePartitionsExec::new(input).with_fetch(fetch.map(|x| x + 10));
            let plan = optimize(Arc::new(GlobalLimitExec::new(Arc::new(input), 10, fetch)))?;
            let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
            let merged = usize::from(partitions > 1 || fetch.is_some());
            assert!(lines[0].starts_with("GlobalLimitExec: skip=10"), "{plan}");
            if merged == 1 {
                assert!(lines[1].starts_with("CoalescePartitionsExec"), "{plan}");
                assert_eq!(lines[1].contains("fetch=15"), fetch.is_some(), "{plan}");
            }
            assert!(lines[1 + merged].starts_with("FilterExec"), "{plan}");
            assert!(!plan.contains("RepartitionExec"), "{plan}");
        }
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_limit_without_offset_and_sorted_offset_are_kept() -> Result<()>
    {
        let input = filter(round_robin(source(1)?, 10)?)?;
        let input = Arc::new(CoalescePartitionsExec::new(input));
        let plan = optimize(Arc::new(GlobalLimitExec::new(input, 0, Some(5))))?;
        assert!(plan.contains("RoundRobinBatch(10)"), "{plan}");

        let input = filter(round_robin(source(1)?, 10)?)?;
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(col(
            "a",
            &input.schema(),
        )?)])
        .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let input = Arc::new(SortExec::new(order.clone(), input).with_preserve_partitioning(true));
        let input = Arc::new(SortPreservingMergeExec::new(order, input));
        let plan = optimize(Arc::new(GlobalLimitExec::new(input, 10, None)))?;
        assert!(plan.contains("RoundRobinBatch(10)"), "{plan}");
        Ok(())
    }

    #[test]
    fn stacked_partition_sensitive_operators_share_the_input_partitions() -> Result<()> {
        let plan = monotonic_id(filter(round_robin(source(1)?, 4)?)?)?;
        let plan = optimize(monotonic_id(filter(plan)?)?)?;
        let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
        assert!(
            lines[0].starts_with(
                "RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=1"
            ),
            "{plan}"
        );
        assert!(lines[1].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[2].starts_with("FilterExec"), "{plan}");
        assert!(lines[3].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[4].starts_with("FilterExec"), "{plan}");
        assert!(lines[5].starts_with("PlaceholderRowExec"), "{plan}");
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_between_partition_sensitive_operators_are_moved() -> Result<()> {
        let plan = monotonic_id(filter(source(2)?)?)?;
        let plan = optimize(monotonic_id(filter(round_robin(plan, 10)?)?)?)?;
        let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
        assert!(
            lines[0].starts_with(
                "RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=2"
            ),
            "{plan}"
        );
        assert!(lines[1].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[2].starts_with("FilterExec"), "{plan}");
        assert!(lines[3].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[4].starts_with("FilterExec"), "{plan}");
        assert!(lines[5].starts_with("UnionExec"), "{plan}");
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_sorts_within_partitions_are_removed() -> Result<()> {
        let input = filter(round_robin(source(3)?, 10)?)?;
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(col(
            "a",
            &input.schema(),
        )?)])
        .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let sort = Arc::new(SortExec::new(order.clone(), input).with_preserve_partitioning(true));
        let plan = monotonic_id(sort)?;
        let plan = optimize(Arc::new(SortPreservingMergeExec::new(order, plan)))?;
        let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
        assert!(lines[0].starts_with("SortPreservingMergeExec"), "{plan}");
        assert!(lines[1].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[2].starts_with("SortExec"), "{plan}");
        assert!(lines[3].starts_with("FilterExec"), "{plan}");
        assert!(lines[4].starts_with("UnionExec"), "{plan}");
        assert!(!plan.contains("RoundRobinBatch"), "{plan}");
        Ok(())
    }

    #[test]
    fn hash_repartitions_are_kept() -> Result<()> {
        let input = source(2)?;
        let key = col("a", &input.schema())?;
        let hash = Arc::new(RepartitionExec::try_new(
            input,
            Partitioning::Hash(vec![key], 4),
        )?);
        let plan = optimize(monotonic_id(filter(hash)?)?)?;
        let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
        assert!(lines[0].starts_with("MonotonicIdExec"), "{plan}");
        assert!(
            lines[2].starts_with("RepartitionExec: partitioning=Hash"),
            "{plan}"
        );
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_the_probe_side_of_collect_left_joins_are_removed()
    -> Result<()> {
        for join_type in [
            JoinType::Inner,
            JoinType::Right,
            JoinType::RightSemi,
            JoinType::RightAnti,
            JoinType::RightMark,
        ] {
            let probe = filter(round_robin(source(2)?, 4)?)?;
            let join = hash_join(source(1)?, probe, join_type, PartitionMode::CollectLeft)?;
            let plan = optimize(monotonic_id(join)?)?;
            let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
            assert!(
                lines[0].starts_with(
                    "RepartitionExec: partitioning=RoundRobinBatch(4), input_partitions=2"
                ),
                "{plan}"
            );
            assert!(lines[1].starts_with("MonotonicIdExec"), "{plan}");
            assert!(
                lines[2].starts_with("HashJoinExec: mode=CollectLeft"),
                "{plan}"
            );
            assert!(lines[3].starts_with("PlaceholderRowExec"), "{plan}");
            assert!(lines[4].starts_with("FilterExec"), "{plan}");
            assert!(lines[5].starts_with("UnionExec"), "{plan}");
            assert_eq!(plan.matches("RepartitionExec").count(), 1, "{plan}");
        }
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_joins_that_do_not_keep_the_probe_order_are_kept() -> Result<()>
    {
        for (join_type, mode) in [
            (JoinType::Left, PartitionMode::CollectLeft),
            (JoinType::Full, PartitionMode::CollectLeft),
            (JoinType::Inner, PartitionMode::Partitioned),
        ] {
            let build = round_robin(source(2)?, 4)?;
            let probe = filter(round_robin(source(2)?, 4)?)?;
            let join = hash_join(build, probe, join_type, mode)?;
            let plan = optimize(monotonic_id(join)?)?;
            let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
            assert!(lines[0].starts_with("MonotonicIdExec"), "{plan}");
            assert!(lines[1].starts_with("HashJoinExec"), "{plan}");
            assert_eq!(plan.matches("RoundRobinBatch(4)").count(), 2, "{plan}");
        }
        Ok(())
    }

    #[test]
    fn round_robin_repartitions_below_the_build_side_of_collect_left_joins_are_kept() -> Result<()>
    {
        let build = round_robin(source(2)?, 4)?;
        let join = hash_join(
            build,
            source(2)?,
            JoinType::Inner,
            PartitionMode::CollectLeft,
        )?;
        let plan = optimize(monotonic_id(join)?)?;
        let lines = plan.lines().map(str::trim_start).collect::<Vec<_>>();
        assert!(lines[0].starts_with("MonotonicIdExec"), "{plan}");
        assert!(lines[1].starts_with("HashJoinExec"), "{plan}");
        assert_eq!(plan.matches("RoundRobinBatch(4)").count(), 1, "{plan}");
        Ok(())
    }

    #[test]
    fn delta_and_iceberg_writers_strip_round_robin_above_explicit_layout_only() -> Result<()> {
        for writer_name in ["DeltaWriterExec", "IcebergWriterExec"] {
            // 1. Explicit coalesce(2) -> RoundRobinBatch(4) -> FilterExec -> writer keeps 2 partitions.
            let coal: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
                source(4)?,
                Partitioning::UnknownPartitioning(2),
            ));
            let fanned = filter(round_robin(coal, 4)?)?;
            let sink: Arc<dyn ExecutionPlan> =
                Arc::new(MockNamedWriterExec::new(writer_name, fanned, None));
            let opt = KeepPartitionSensitiveInputs.optimize(sink, &ConfigOptions::default())?;
            assert_eq!(
                opt.children()[0].output_partitioning().partition_count(),
                2,
                "{writer_name}"
            );

            // 2. Partitioned Delta writer imposing its own partition-grouping `SortExec`:
            //    plain write keeps `RoundRobinBatch(4)`, while explicit `coalesce(2)` strips it.
            let base = source(1)?;
            let ord = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &base.schema())?)])
                .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
            let plain_part_sort: Arc<dyn ExecutionPlan> = Arc::new(
                SortExec::new(ord.clone(), filter(round_robin(base, 4)?)?)
                    .with_preserve_partitioning(true),
            );
            let plain_sink: Arc<dyn ExecutionPlan> = Arc::new(MockNamedWriterExec::new(
                writer_name,
                plain_part_sort,
                Some(ord.clone().into()),
            ));
            let opt_plain =
                KeepPartitionSensitiveInputs.optimize(plain_sink, &ConfigOptions::default())?;
            assert_eq!(
                opt_plain.children()[0]
                    .output_partitioning()
                    .partition_count(),
                4,
                "{writer_name} plain partitioned write must keep RoundRobinBatch(4)"
            );

            let coal2: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
                source(4)?,
                Partitioning::UnknownPartitioning(2),
            ));
            let coal_part_sort: Arc<dyn ExecutionPlan> = Arc::new(
                SortExec::new(ord.clone(), filter(round_robin(coal2, 4)?)?)
                    .with_preserve_partitioning(true),
            );
            let coal_sink: Arc<dyn ExecutionPlan> = Arc::new(MockNamedWriterExec::new(
                writer_name,
                coal_part_sort,
                Some(ord.into()),
            ));
            let opt_coal =
                KeepPartitionSensitiveInputs.optimize(coal_sink, &ConfigOptions::default())?;
            assert_eq!(
                opt_coal.children()[0]
                    .output_partitioning()
                    .partition_count(),
                2,
                "{writer_name} coalesce(2) partitioned write must strip RoundRobinBatch(4)"
            );
        }
        Ok(())
    }

    #[test]
    fn passthrough_writer_with_explicit_sorting_columns_keeps_parallel_round_robin() -> Result<()> {
        let base = source(1)?;
        let ord = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &base.schema())?)])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let sink_sorted: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord.clone(), filter(round_robin(base, 4)?)?)
                .with_preserve_partitioning(true),
        );
        // Simulate cluster `Passthrough` resolved with explicit `sorting_columns`.
        let writer = WriterInputExec::unresolved(sink_sorted, vec![], 4, false, Some(ord.clone()))
            .resolve()?;
        let opt = KeepPartitionSensitiveInputs.optimize(writer, &ConfigOptions::default())?;
        assert_eq!(opt.output_partitioning().partition_count(), 4);

        // When an explicit `coalesce(2)` sits below the sink-imposed `SortExec`, strip `RoundRobinBatch(4)`.
        let coal2: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            source(4)?,
            Partitioning::UnknownPartitioning(2),
        ));
        let coal_sorted: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(ord.clone(), filter(round_robin(coal2, 4)?)?)
                .with_preserve_partitioning(true),
        );
        let coal_writer =
            WriterInputExec::unresolved(coal_sorted, vec![], 4, false, Some(ord)).resolve()?;
        let opt_coal =
            KeepPartitionSensitiveInputs.optimize(coal_writer, &ConfigOptions::default())?;
        assert_eq!(opt_coal.output_partitioning().partition_count(), 2);
        Ok(())
    }

    #[test]
    fn shared_cte_scan_preserves_parallelism_on_incidental_ordering_and_strips_on_hidden_sort()
    -> Result<()> {
        use datafusion::common::Statistics;
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
        use sail_physical_plan::shared_cte::{SharedCte, SharedCteScanExec};

        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let ord_a = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &schema)?)])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;

        // 1. An ordered leaf with no explicit sort/layout (`has_layout_or_sort == false`)
        //    must retain `RoundRobinBatch(4)` fan-out above `SharedCteScanExec`.
        #[derive(Debug)]
        struct OrderedLeafExec(Arc<PlanProperties>);
        impl DisplayAs for OrderedLeafExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "OrderedLeafExec")
            }
        }
        impl ExecutionPlan for OrderedLeafExec {
            fn name(&self) -> &'static str {
                "OrderedLeafExec"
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

        let mut eq = EquivalenceProperties::new(Arc::clone(&schema));
        eq.add_ordering(ord_a.clone());
        let leaf: Arc<dyn ExecutionPlan> =
            Arc::new(OrderedLeafExec(Arc::new(PlanProperties::new(
                eq,
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ))));
        let ordered_cte = Arc::new(
            SharedCte::new(
                0,
                "incidental".to_string(),
                Partitioning::UnknownPartitioning(1),
            )
            .with_plan(leaf),
        );
        let ordered_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            ordered_cte,
            Arc::clone(&schema),
            &Statistics::new_unknown(&schema),
            None,
        ));
        assert!(ordered_scan.output_ordering().is_some());
        let fanned = filter(round_robin(ordered_scan, 4)?)?;
        let opt_fanned =
            KeepPartitionSensitiveInputs.optimize(fanned, &ConfigOptions::default())?;
        assert_eq!(opt_fanned.output_partitioning().partition_count(), 4);

        // 2. A hidden-sort CTE (`Projection([a]) -> SortExec([b])`) has `output_ordering() == None`,
        //    yet `has_layout_or_sort() == true`, so `RoundRobinBatch(4)` above it is stripped.
        let base_ab: Arc<dyn ExecutionPlan> =
            Arc::new(PlaceholderRowExec::new(Arc::clone(&schema)));
        let ord_b = LexOrdering::new([PhysicalSortExpr::new_default(col("b", &schema)?)])
            .ok_or_else(|| internal_datafusion_err!("empty ordering"))?;
        let sorted: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(ord_b, base_ab).with_preserve_partitioning(true));
        let proj_a: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(col("a", &schema)?, "a".to_string())],
            sorted,
        )?);
        let hidden_schema = proj_a.schema();
        let hidden_cte = Arc::new(
            SharedCte::new(
                1,
                "hidden_sort".to_string(),
                Partitioning::UnknownPartitioning(1),
            )
            .with_plan(proj_a),
        );
        let hidden_scan: Arc<dyn ExecutionPlan> = Arc::new(SharedCteScanExec::new(
            hidden_cte,
            Arc::clone(&hidden_schema),
            &Statistics::new_unknown(&hidden_schema),
            None,
        ));
        assert!(hidden_scan.output_ordering().is_none());
        let fanned_hidden = filter(round_robin(hidden_scan, 4)?)?;
        let opt_hidden =
            KeepPartitionSensitiveInputs.optimize(fanned_hidden, &ConfigOptions::default())?;
        assert_eq!(opt_hidden.output_partitioning().partition_count(), 1);
        Ok(())
    }
}
