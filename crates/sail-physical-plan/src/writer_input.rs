// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::JoinType;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{Column, cast as cast_expr};
use datafusion::physical_expr::{Distribution, OrderingRequirements, PhysicalExpr};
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
use crate::shared_cte::SharedCteExec;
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
/// depth, if the data type contains a dictionary and Arrow casts to that type.
fn plain_type(data_type: &DataType) -> Option<DataType> {
    if !contains_dictionary(data_type) {
        return None;
    }
    let plain = without_dictionaries(data_type);
    can_cast_types(data_type, &plain).then_some(plain)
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

/// How [`WriterInputExec`] shapes the input of a Parquet write across physical optimization.
#[derive(Debug, Clone)]
pub enum WriterInputMode {
    /// Initial state created before join selection and filter pushdown.
    Unresolved {
        partition_keys: Vec<Arc<dyn PhysicalExpr>>,
        target_partitions: usize,
        single_writer_task: bool,
    },
    /// Keep the partitions defined by the query and remove optimizer round-robins below.
    QueryPartitions,
    /// Require a single input partition for a single local writer task.
    SinglePartition {
        /// Remove optimizer round-robins below `CoalescePartitionsExec` when an upstream
        /// sort's ordering is hidden from `EquivalenceProperties` by a projection.
        preserve_order: bool,
    },
}

/// Auxiliary physical plan node that resolves and enforces the input layout of a
/// Parquet write during physical optimization, then removes itself before execution
/// and serialization.
///
/// 1. Before `EnsureRequirements` (after `JoinSelection` and `FilterPushdown`),
///    `ResolveWriterInputs` inspects the optimized join topology with [`has_query_partitions`]:
///    - Query defines partitions -> [`WriterInputMode::QueryPartitions`] (with dictionary
///      columns unpacked when `partition_keys` is non-empty).
///    - Otherwise, `partition_keys` non-empty -> [`KeyDistributionExec`] + dictionary
///      columns unpacked.
///    - Otherwise, `single_writer_task` -> [`WriterInputMode::SinglePartition`] (with
///      dictionary columns unpacked when `ordering` is present so `SortPreservingMergeExec`
///      cannot overflow narrow dictionary keys), or [`WriterInputMode::QueryPartitions`]
///      when a hidden multi-partition sort cannot be merge-sorted into one partition.
///    - Otherwise (plain cluster write) -> unchanged `input`.
/// 2. `EnsureRequirements` enforces `SinglePartition` (via `CoalescePartitionsExec` or
///    `SortPreservingMergeExec`) and any `ordering`.
/// 3. `KeepPartitionSensitiveInputs` strips optimizer-added round-robin repartitions
///    below `QueryPartitions` and removes [`WriterInputExec`].
#[derive(Debug, Clone)]
pub struct WriterInputExec {
    input: Arc<dyn ExecutionPlan>,
    mode: WriterInputMode,
    ordering: Option<OrderingRequirements>,
    properties: Arc<PlanProperties>,
}

impl WriterInputExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        mode: WriterInputMode,
        ordering: Option<OrderingRequirements>,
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
            properties,
        }
    }

    pub fn unresolved(
        input: Arc<dyn ExecutionPlan>,
        partition_keys: Vec<Arc<dyn PhysicalExpr>>,
        target_partitions: usize,
        single_writer_task: bool,
        ordering: Option<OrderingRequirements>,
    ) -> Self {
        Self::new(
            input,
            WriterInputMode::Unresolved {
                partition_keys,
                target_partitions,
                single_writer_task,
            },
            ordering,
        )
    }

    pub fn query_partitions(
        input: Arc<dyn ExecutionPlan>,
        ordering: Option<OrderingRequirements>,
    ) -> Self {
        Self::new(input, WriterInputMode::QueryPartitions, ordering)
    }

    fn single_partition(
        input: Arc<dyn ExecutionPlan>,
        ordering: Option<OrderingRequirements>,
    ) -> Self {
        Self::new(
            input,
            WriterInputMode::SinglePartition {
                preserve_order: false,
            },
            ordering,
        )
    }

    pub fn single_partition_ordered(
        input: Arc<dyn ExecutionPlan>,
        ordering: Option<OrderingRequirements>,
    ) -> Self {
        Self::new(
            input,
            WriterInputMode::SinglePartition {
                preserve_order: true,
            },
            ordering,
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

    /// Resolves an [`WriterInputMode::Unresolved`] node into its post-join-selection
    /// physical plan before `EnsureRequirements` runs.
    pub fn resolve(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let WriterInputMode::Unresolved {
            partition_keys,
            target_partitions,
            single_writer_task,
        } = &self.mode
        else {
            return Ok(Arc::new(self.clone()));
        };
        let input = Arc::clone(&self.input);
        if has_query_partitions(&input) {
            let input = if partition_keys.is_empty() {
                input
            } else {
                without_dictionary_columns(input)?
            };
            Ok(Arc::new(Self::query_partitions(
                input,
                self.ordering.clone(),
            )))
        } else if !partition_keys.is_empty() {
            let dist = Arc::new(KeyDistributionExec::new(
                input,
                partition_keys.clone(),
                *target_partitions,
            ));
            without_dictionary_columns(dist)
        } else if *single_writer_task {
            let input = if self.ordering.is_some() {
                without_dictionary_columns(input)?
            } else {
                input
            };
            Ok(Arc::new(Self::single_partition(
                input,
                self.ordering.clone(),
            )))
        } else {
            Ok(input)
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
            WriterInputMode::SinglePartition { .. } => vec![Distribution::SinglePartition],
            WriterInputMode::Unresolved { .. } | WriterInputMode::QueryPartitions => {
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
