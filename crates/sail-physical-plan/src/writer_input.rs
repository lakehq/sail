// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::JoinType;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{Column, cast as cast_expr};
use datafusion::physical_expr::{Distribution, LexOrdering, OrderingRequirements, PhysicalExpr};
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::async_func::AsyncFuncExec;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode, PiecewiseMergeJoinExec,
};
use datafusion::physical_plan::materialized_cte::MaterializedCteExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::{Result, Statistics, internal_err};
use sail_common_datafusion::data_type::{contains_dictionary, without_dictionaries};

use crate::barrier::BarrierExec;
use crate::coalesce::CoalesceExec;
use crate::identity_generate::IdentityGenerateExec;
use crate::key_distribution::KeyDistributionExec;
use crate::map_partitions::MapPartitionsExec;
use crate::monotonic_id::MonotonicIdExec;
use crate::range_repartition::RangeRepartitionExec;
use crate::repartition::ExplicitRepartitionExec;
use crate::seeded_random::SeededRandomExec;
use crate::shared_cte::{SharedCteExec, SharedCteScanExec};
use crate::spark_partition_id::SparkPartitionIdExec;

/// Returns whether the output of the operator depends on which partition each row is in
/// and on the order of rows within that partition.
pub fn is_partition_sensitive(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<SeededRandomExec>()
        || plan.is::<MonotonicIdExec>()
        || plan.is::<SparkPartitionIdExec>()
}

/// Returns whether the unary plan computes each output partition from the input
/// partition of the same index, so that each row stays in its partition.
pub fn keeps_rows_in_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<FilterExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || plan.is::<BufferExec>()
        || plan.is::<AsyncFuncExec>()
        || plan.is::<UnnestExec>()
        || plan.is::<MapPartitionsExec>()
        || plan.is::<IdentityGenerateExec>()
        || plan.is::<OutputRequirementExec>()
        || plan
            .downcast_ref::<SortExec>()
            .is_some_and(SortExec::preserve_partitioning)
        || is_partition_sensitive(plan)
}

/// Returns the child index whose partitions are preserved one-to-one by `plan`,
/// if `plan` passes that child's partitions through without reshuffling.
pub fn query_partition_child(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return (*join.partition_mode() == PartitionMode::CollectLeft
            && plan
                .maintains_input_order()
                .get(1)
                .copied()
                .unwrap_or(false))
        .then_some(1);
    }
    if plan.is::<CrossJoinExec>() {
        return Some(1);
    }
    if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
        return (!matches!(
            join.join_type(),
            JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::Full
        ))
        .then_some(1);
    }
    if let Some(join) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
        return matches!(
            join.join_type(),
            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
        )
        .then_some(1);
    }
    if plan.is::<ScalarSubqueryExec>() || plan.is::<SharedCteExec>() {
        return Some(0);
    }
    if plan.is::<MaterializedCteExec>() {
        return Some(1);
    }
    if plan.is::<BarrierExec>() {
        return plan.children().len().checked_sub(1);
    }
    (plan.children().len() == 1 && keeps_rows_in_partitions(plan)).then_some(0)
}

/// Returns whether the partitions of the plan are defined by the query with a
/// repartition, a repartition by range, or a coalesce.
///
/// This is evaluated after join selection (so broadcast joins have `CollectLeft`
/// with the streamed input on the right) and before `EnsureRequirements` adds
/// round-robin repartitions.
pub fn has_query_partitions(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut plan = plan;
    loop {
        if plan.is::<ExplicitRepartitionExec>()
            || plan.is::<RangeRepartitionExec>()
            || plan.is::<CoalesceExec>()
        {
            return true;
        }
        if let Some(scan) = plan.downcast_ref::<SharedCteScanExec>() {
            return scan.cte().has_query_partitions();
        }
        if let Some(union) = plan.downcast_ref::<UnionExec>() {
            return !union.inputs().is_empty() && union.inputs().iter().all(has_query_partitions);
        }
        let children = plan.children();
        match query_partition_child(plan).and_then(|i| children.get(i).copied()) {
            Some(child) => plan = child,
            None => return false,
        }
    }
}

/// Returns the data type with the value type in place of each dictionary at any
/// depth, if replacing dictionaries changes the type and Arrow casts to it.
fn plain_type(data_type: &DataType) -> Option<DataType> {
    if !contains_dictionary(data_type) {
        return None;
    }
    let plain = without_dictionaries(data_type);
    (plain != *data_type && can_cast_types(data_type, &plain)).then_some(plain)
}

/// Returns the plan whose columns have dictionary values in place of dictionaries,
/// or the plan itself if none of its columns is converted.
///
/// Sorts and merges across batches (`SortExec`, `SortPreservingMergeExec`, and the
/// partitioned writer's sort) combine dictionary arrays and can overflow narrow
/// dictionary key types (`Int8`, `UInt8`, `Int16`). Replacing dictionaries with
/// their value types avoids key overflow while preserving column names and order.
fn without_dictionary_columns(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let fields = schema.fields();
    if !fields.iter().any(|x| plain_type(x.data_type()).is_some()) {
        return Ok(input);
    }
    let columns = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            let column = match plain_type(field.data_type()) {
                Some(data_type) => cast_expr(column, &schema, data_type)?,
                None => column,
            };
            Ok((column, field.name().clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(ProjectionExec::try_new(columns, input)?))
}

/// Post-join-selection sort state of a writer input plan.
#[derive(Debug, Clone)]
pub struct QuerySort {
    /// Surviving leading prefix of the query sort in `input`'s schema, if non-empty.
    pub surviving: Option<LexOrdering>,
    /// Whether every non-constant sort expression from the query sort survived into `input`.
    pub full_survived: bool,
    /// Whether `input.equivalence_properties()` already satisfies `surviving`.
    pub in_eq_props: bool,
    /// Whether the upstream sort is already guarded by `OutputRequirementExec` or a finalized CTE.
    pub guarded: bool,
}

/// How [`WriterInputExec`] shapes the input of a Parquet write across physical optimization.
#[derive(Debug, Clone)]
pub enum WriterInputMode {
    /// Initial state created before join selection and filter pushdown.
    Unresolved {
        partition_keys: Vec<Arc<dyn PhysicalExpr>>,
        target_partitions: usize,
        single_writer_task: bool,
        explicit_ordering: bool,
    },
    /// Keep the partitions defined by the query and remove optimizer round-robins below.
    QueryPartitions,
    /// Require a single input partition for a single local writer task.
    SinglePartition,
    /// Keep the resolved child plan until `KeepPartitionSensitiveInputs` removes the marker.
    Passthrough,
}

fn satisfies_ordering(plan: &Arc<dyn ExecutionPlan>, ordering: Option<&LexOrdering>) -> bool {
    ordering.is_some_and(|ord| {
        plan.equivalence_properties()
            .ordering_satisfy(ord.iter().cloned())
            .unwrap_or(false)
    })
}

fn initial_input_ordering(plan: &Arc<dyn ExecutionPlan>) -> Option<LexOrdering> {
    let mut current = plan;
    loop {
        if current.is::<SortExec>() || current.is::<SortPreservingMergeExec>() {
            return plan.output_ordering().cloned();
        }
        match current.children().as_slice() {
            [child] if current.maintains_input_order() == [true] => current = child,
            _ => return None,
        }
    }
}

/// Auxiliary physical plan node that resolves and enforces the input layout and
/// intra-file sort ordering of a Parquet write after join selection, then removes
/// itself before execution and serialization.
#[derive(Debug, Clone)]
pub struct WriterInputExec {
    input: Arc<dyn ExecutionPlan>,
    mode: WriterInputMode,
    ordering: Option<OrderingRequirements>,
    file_ordering: Option<LexOrdering>,
    properties: Arc<PlanProperties>,
}

impl WriterInputExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        mode: WriterInputMode,
        ordering: Option<OrderingRequirements>,
        file_ordering: Option<LexOrdering>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            input.equivalence_properties().clone(),
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        ));
        Self {
            input,
            mode,
            ordering,
            file_ordering,
            properties,
        }
    }

    pub fn unresolved(
        input: Arc<dyn ExecutionPlan>,
        partition_keys: Vec<Arc<dyn PhysicalExpr>>,
        target_partitions: usize,
        single_writer_task: bool,
        file_ordering: Option<LexOrdering>,
    ) -> Self {
        let explicit_ordering = file_ordering.is_some();
        let file_ordering = file_ordering.or_else(|| initial_input_ordering(&input));
        let ordering = file_ordering.clone().map(Into::into);
        Self::new(
            input,
            WriterInputMode::Unresolved {
                partition_keys,
                target_partitions,
                single_writer_task,
                explicit_ordering,
            },
            ordering,
            file_ordering,
        )
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn mode(&self) -> &WriterInputMode {
        &self.mode
    }

    pub fn ordering(&self) -> Option<&OrderingRequirements> {
        self.ordering.as_ref()
    }

    pub fn file_ordering(&self) -> Option<&LexOrdering> {
        self.file_ordering.as_ref()
    }

    /// Resolves an [`WriterInputMode::Unresolved`] node without analyzing an implicit
    /// query sort (used when an explicit sink ordering is set or in layout-only tests).
    pub fn resolve(&self) -> Result<Arc<dyn ExecutionPlan>> {
        self.resolve_with_sort(Arc::clone(&self.input), None)
    }

    /// Resolves an [`WriterInputMode::Unresolved`] node using the post-join-selection
    /// `analyzed_input` and its optional `query_sort`.
    pub fn resolve_with_sort(
        &self,
        analyzed_input: Arc<dyn ExecutionPlan>,
        query_sort: Option<QuerySort>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let WriterInputMode::Unresolved {
            partition_keys,
            target_partitions,
            single_writer_task,
            explicit_ordering,
        } = &self.mode
        else {
            return Ok(Arc::new(self.clone()));
        };

        let explicit_sort = (*explicit_ordering)
            .then(|| self.file_ordering.clone())
            .flatten();
        let query_sort = match explicit_sort {
            Some(ord) => Some(QuerySort {
                surviving: Some(ord),
                full_survived: true,
                in_eq_props: true,
                guarded: false,
            }),
            None => query_sort,
        };

        if has_query_partitions(&analyzed_input) {
            let needs_plain_dicts = !partition_keys.is_empty()
                || (*explicit_ordering
                    && query_sort.as_ref().is_some_and(|s| s.surviving.is_some()));
            let input = if needs_plain_dicts {
                without_dictionary_columns(analyzed_input)?
            } else {
                analyzed_input
            };
            let (req, file_ord) = match query_sort {
                Some(sort) => {
                    let enforce_in_eq = *explicit_ordering
                        || if sort.full_survived && !sort.guarded {
                            sort.in_eq_props
                        } else {
                            sort.in_eq_props && satisfies_ordering(&input, sort.surviving.as_ref())
                        };
                    let req = sort
                        .surviving
                        .clone()
                        .filter(|_| enforce_in_eq)
                        .map(Into::into);
                    (req, sort.surviving)
                }
                None => (None, None),
            };
            Ok(Arc::new(Self::new(
                input,
                WriterInputMode::QueryPartitions,
                req,
                file_ord,
            )))
        } else if !partition_keys.is_empty() {
            let dist: Arc<dyn ExecutionPlan> = Arc::new(KeyDistributionExec::new(
                analyzed_input,
                partition_keys.clone(),
                *target_partitions,
            ));
            let input = without_dictionary_columns(dist)?;
            let file_ord = query_sort.and_then(|sort| sort.surviving);
            let req = file_ord.clone().map(Into::into);
            Ok(Arc::new(Self::new(
                input,
                WriterInputMode::Passthrough,
                req,
                file_ord,
            )))
        } else if !explicit_ordering
            && query_sort
                .as_ref()
                .is_some_and(|sort| !sort.full_survived || !sort.in_eq_props)
        {
            Ok(Arc::new(Self::new(
                analyzed_input,
                WriterInputMode::QueryPartitions,
                None,
                None,
            )))
        } else {
            let file_ord = query_sort.and_then(|sort| sort.surviving);
            let req = file_ord.clone().map(Into::into);
            let mode = if *single_writer_task {
                WriterInputMode::SinglePartition
            } else {
                WriterInputMode::Passthrough
            };
            let input = if req.is_some() && (*single_writer_task || *explicit_ordering) {
                without_dictionary_columns(analyzed_input)?
            } else {
                analyzed_input
            };
            Ok(Arc::new(Self::new(input, mode, req, file_ord)))
        }
    }
}

impl DisplayAs for WriterInputExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", Self::static_name())
    }
}

impl ExecutionPlan for WriterInputExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        match self.mode {
            WriterInputMode::SinglePartition => vec![Distribution::SinglePartition],
            WriterInputMode::Unresolved { .. }
            | WriterInputMode::QueryPartitions
            | WriterInputMode::Passthrough => {
                vec![Distribution::UnspecifiedDistribution]
            }
        }
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.ordering.clone()]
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

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        match input_stats {
            [stats] => Ok(Arc::clone(stats)),
            _ => internal_err!("{} must have exactly one child", self.name()),
        }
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
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.mode.clone(),
            self.ordering.clone(),
            self.file_ordering.clone(),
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{Field, Fields, Schema, UnionFields, UnionMode};
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::lit;
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;

    fn dict_utf8() -> DataType {
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
    }

    fn sort_on_col0(name: &str) -> Result<LexOrdering> {
        LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new(name, 0)),
            SortOptions::default(),
        )])
        .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected non-empty ordering"))
    }

    fn downcast_writer_input(plan: &Arc<dyn ExecutionPlan>) -> Result<&WriterInputExec> {
        plan.downcast_ref::<WriterInputExec>()
            .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected WriterInputExec"))
    }

    #[test]
    fn explicit_sort_strips_dictionary_columns_across_all_modes() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("x", dict_utf8(), true)]));
        let ordering = sort_on_col0("x")?;

        // 1. SinglePartition (`local` plain write)
        let local_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let local_exec =
            WriterInputExec::unresolved(local_input, vec![], 4, true, Some(ordering.clone()))
                .resolve()?;
        let local_writer = downcast_writer_input(&local_exec)?;
        assert!(matches!(
            local_writer.mode(),
            WriterInputMode::SinglePartition
        ));
        assert!(local_writer.input().is::<ProjectionExec>());
        assert_eq!(local_exec.schema().field(0).data_type(), &DataType::Utf8);

        // 2. Passthrough (`local-cluster` plain write)
        let cluster_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let cluster_exec =
            WriterInputExec::unresolved(cluster_input, vec![], 4, false, Some(ordering.clone()))
                .resolve()?;
        let cluster_writer = downcast_writer_input(&cluster_exec)?;
        assert!(matches!(
            cluster_writer.mode(),
            WriterInputMode::Passthrough
        ));
        assert!(cluster_writer.input().is::<ProjectionExec>());
        assert_eq!(cluster_exec.schema().field(0).data_type(), &DataType::Utf8);

        // 3. QueryPartitions (`repartition` / `coalesce` write)
        let repart_input: Arc<dyn ExecutionPlan> =
            Arc::new(CoalesceExec::new(Arc::new(EmptyExec::new(schema)), 2));
        let repart_exec =
            WriterInputExec::unresolved(repart_input, vec![], 4, false, Some(ordering))
                .resolve()?;
        let repart_writer = downcast_writer_input(&repart_exec)?;
        assert!(matches!(
            repart_writer.mode(),
            WriterInputMode::QueryPartitions
        ));
        assert!(repart_writer.input().is::<ProjectionExec>());
        assert_eq!(repart_exec.schema().field(0).data_type(), &DataType::Utf8);
        Ok(())
    }

    #[test]
    fn explicit_sort_strips_already_ordered_single_partition_filter_across_all_modes() -> Result<()>
    {
        let schema = Arc::new(Schema::new(vec![Field::new("x", dict_utf8(), true)]));
        let ordering = sort_on_col0("x")?;

        let make_filtered_sorted =
            |base: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
                let sorted: Arc<dyn ExecutionPlan> = Arc::new(
                    SortExec::new(ordering.clone(), base).with_preserve_partitioning(true),
                );
                Ok(Arc::new(FilterExec::try_new(lit(true), sorted)?))
            };

        // SinglePartition: 1-partition ordered FilterExec must still strip dictionaries before
        // EnforceDistribution can insert RoundRobinBatch + SortExec/SortPreservingMergeExec.
        let single_in = make_filtered_sorted(Arc::new(EmptyExec::new(Arc::clone(&schema))))?;
        assert!(satisfies_ordering(&single_in, Some(&ordering)));
        let single_exec =
            WriterInputExec::unresolved(single_in, vec![], 4, true, Some(ordering.clone()))
                .resolve()?;
        let single_writer = downcast_writer_input(&single_exec)?;
        assert!(matches!(
            single_writer.mode(),
            WriterInputMode::SinglePartition
        ));
        assert!(single_writer.input().is::<ProjectionExec>());
        assert_eq!(single_exec.schema().field(0).data_type(), &DataType::Utf8);

        // Passthrough: 1-partition ordered FilterExec with explicit sortBy must strip dictionaries.
        let passthrough_in = make_filtered_sorted(Arc::new(EmptyExec::new(Arc::clone(&schema))))?;
        assert!(satisfies_ordering(&passthrough_in, Some(&ordering)));
        let passthrough_exec =
            WriterInputExec::unresolved(passthrough_in, vec![], 4, false, Some(ordering.clone()))
                .resolve()?;
        let passthrough_writer = downcast_writer_input(&passthrough_exec)?;
        assert!(matches!(
            passthrough_writer.mode(),
            WriterInputMode::Passthrough
        ));
        assert!(passthrough_writer.input().is::<ProjectionExec>());
        assert_eq!(
            passthrough_exec.schema().field(0).data_type(),
            &DataType::Utf8
        );

        // QueryPartitions: 1-partition ordered FilterExec over CoalesceExec with explicit sortBy.
        let query_in = make_filtered_sorted(Arc::new(CoalesceExec::new(
            Arc::new(EmptyExec::new(schema)),
            1,
        )))?;
        assert!(satisfies_ordering(&query_in, Some(&ordering)));
        let query_exec =
            WriterInputExec::unresolved(query_in, vec![], 4, false, Some(ordering)).resolve()?;
        let query_writer = downcast_writer_input(&query_exec)?;
        assert!(matches!(
            query_writer.mode(),
            WriterInputMode::QueryPartitions
        ));
        assert!(query_writer.input().is::<ProjectionExec>());
        assert_eq!(query_exec.schema().field(0).data_type(), &DataType::Utf8);
        Ok(())
    }

    #[test]
    fn query_partitions_with_partition_keys_strips_dicts_before_ordering_satisfy() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", dict_utf8(), true),
            Field::new("p", DataType::Int32, false),
        ]));
        let ordering = sort_on_col0("x")?;
        let input: Arc<dyn ExecutionPlan> = Arc::new(
            SortExec::new(
                ordering.clone(),
                Arc::new(CoalesceExec::new(Arc::new(EmptyExec::new(schema)), 2)),
            )
            .with_preserve_partitioning(true),
        );
        assert!(satisfies_ordering(&input, Some(&ordering)));

        let partition_keys: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("p", 1))];
        let unresolved =
            WriterInputExec::unresolved(Arc::clone(&input), partition_keys, 4, false, None);
        let query_sort = QuerySort {
            surviving: Some(ordering.clone()),
            full_survived: true,
            in_eq_props: true,
            guarded: true,
        };
        let resolved = unresolved.resolve_with_sort(input, Some(query_sort))?;
        let writer = downcast_writer_input(&resolved)?;
        assert!(matches!(writer.mode(), WriterInputMode::QueryPartitions));
        assert!(writer.input().is::<ProjectionExec>());
        assert_eq!(resolved.schema().field(0).data_type(), &DataType::Utf8);
        // Cast projection clears dictionary ordering before `ordering_satisfy`, so `req` stays None.
        assert!(writer.ordering().is_none());
        assert_eq!(writer.file_ordering(), Some(&ordering));
        Ok(())
    }

    #[test]
    fn non_dictionary_explicit_sort_adds_no_projection() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Utf8, true),
        ]));
        let ordering = sort_on_col0("x")?;

        let single = WriterInputExec::unresolved(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            vec![],
            4,
            true,
            Some(ordering.clone()),
        )
        .resolve()?;
        assert!(
            !downcast_writer_input(&single)?
                .input()
                .is::<ProjectionExec>()
        );

        let passthrough = WriterInputExec::unresolved(
            Arc::new(EmptyExec::new(Arc::clone(&schema))),
            vec![],
            4,
            false,
            Some(ordering.clone()),
        )
        .resolve()?;
        assert!(
            !downcast_writer_input(&passthrough)?
                .input()
                .is::<ProjectionExec>()
        );

        let query = WriterInputExec::unresolved(
            Arc::new(CoalesceExec::new(Arc::new(EmptyExec::new(schema)), 2)),
            vec![],
            4,
            false,
            Some(ordering),
        )
        .resolve()?;
        assert!(
            !downcast_writer_input(&query)?
                .input()
                .is::<ProjectionExec>()
        );
        Ok(())
    }

    #[test]
    fn union_with_dictionary_does_not_insert_noop_projection() -> Result<()> {
        let union_type = DataType::Union(
            UnionFields::from_fields(vec![
                Field::new("d", dict_utf8(), true),
                Field::new("i", DataType::Int32, true),
            ]),
            UnionMode::Sparse,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("u", union_type.clone(), true),
        ]));
        let ordering = sort_on_col0("k")?;
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let resolved =
            WriterInputExec::unresolved(input, vec![], 4, false, Some(ordering)).resolve()?;
        let writer = downcast_writer_input(&resolved)?;
        assert!(!writer.input().is::<ProjectionExec>());
        assert_eq!(resolved.schema().field(1).data_type(), &union_type);
        Ok(())
    }

    #[test]
    fn nested_dictionaries_in_struct_list_and_map_are_stripped() -> Result<()> {
        let struct_type = DataType::Struct(Fields::from(vec![Field::new("s", dict_utf8(), true)]));
        let list_type = DataType::List(Arc::new(Field::new("item", dict_utf8(), true)));
        let map_entries = Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", dict_utf8(), false),
                Field::new("value", dict_utf8(), true),
            ])),
            false,
        );
        let map_type = DataType::Map(Arc::new(map_entries), false);
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("st", struct_type, true),
            Field::new("ls", list_type, true),
            Field::new("mp", map_type, true),
        ]));
        let ordering = sort_on_col0("k")?;
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let resolved =
            WriterInputExec::unresolved(input, vec![], 4, false, Some(ordering)).resolve()?;
        let writer = downcast_writer_input(&resolved)?;
        assert!(writer.input().is::<ProjectionExec>());
        assert!(!contains_dictionary(resolved.schema().field(1).data_type()));
        assert!(!contains_dictionary(resolved.schema().field(2).data_type()));
        assert!(!contains_dictionary(resolved.schema().field(3).data_type()));
        Ok(())
    }
}
