// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Distribution, LexOrdering, OrderingRequirements, PhysicalExpr};
use datafusion::physical_plan::sorts::sort::SortExec as DfSortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec as DfSortPreservingMergeExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion_common::{Result, Statistics, internal_err};

use crate::key_distribution::KeyDistributionExec;
use crate::partition_layout::has_query_partitions;
use crate::sorts::sort::SortExec;
use crate::sorts::sort_preserving_merge::SortPreservingMergeExec;

/// Post-join-selection sort state of a plan subtree.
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

/// How [`WriterInputExec`] shapes the input of a file write across physical optimization.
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
    SinglePartition,
    /// Keep the resolved child plan until `KeepPartitionSensitiveInputs` removes the marker.
    Passthrough,
}

fn initial_input_ordering(plan: &Arc<dyn ExecutionPlan>) -> Option<LexOrdering> {
    let mut current = plan;
    loop {
        if current.is::<SortExec>()
            || current.is::<DfSortExec>()
            || current.is::<SortPreservingMergeExec>()
            || current.is::<DfSortPreservingMergeExec>()
        {
            return plan.output_ordering().cloned();
        }
        match current.children().as_slice() {
            [child] if current.maintains_input_order() == [true] => current = child,
            _ => return None,
        }
    }
}

/// Auxiliary physical plan node that resolves and enforces the input layout and
/// intra-file sort ordering of a file write after join selection, then removes
/// itself before execution and serialization.
#[derive(Debug, Clone)]
pub struct WriterInputExec {
    input: Arc<dyn ExecutionPlan>,
    mode: WriterInputMode,
    ordering: Option<OrderingRequirements>,
    file_ordering: Option<LexOrdering>,
    explicit_ordering: bool,
    properties: Arc<PlanProperties>,
}

impl WriterInputExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        mode: WriterInputMode,
        ordering: Option<OrderingRequirements>,
        file_ordering: Option<LexOrdering>,
        explicit_ordering: bool,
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
            explicit_ordering,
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
            },
            ordering,
            file_ordering,
            explicit_ordering,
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

    pub fn explicit_ordering(&self) -> bool {
        self.explicit_ordering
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
        } = &self.mode
        else {
            return Ok(Arc::new(self.clone()));
        };

        let explicit_ordering = self.explicit_ordering;
        let explicit_sort = explicit_ordering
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
            let (req, file_ord) = match query_sort {
                Some(sort) => {
                    let enforce_in_eq = explicit_ordering
                        || if sort.full_survived && !sort.guarded {
                            sort.in_eq_props
                        } else {
                            sort.in_eq_props
                                && sort.surviving.as_ref().is_some_and(|ord| {
                                    analyzed_input
                                        .equivalence_properties()
                                        .ordering_satisfy(ord.iter().cloned())
                                        .unwrap_or(false)
                                })
                        };
                    let req = if enforce_in_eq {
                        sort.surviving.clone().map(Into::into)
                    } else {
                        None
                    };
                    (req, sort.surviving)
                }
                None => (None, None),
            };
            Ok(Arc::new(Self::new(
                analyzed_input,
                WriterInputMode::QueryPartitions,
                req,
                file_ord,
                explicit_ordering,
            )))
        } else if !partition_keys.is_empty() {
            let input: Arc<dyn ExecutionPlan> = Arc::new(KeyDistributionExec::new(
                analyzed_input,
                partition_keys.clone(),
                *target_partitions,
            ));
            let file_ord = query_sort.and_then(|sort| sort.surviving);
            let req = file_ord.clone().map(Into::into);
            Ok(Arc::new(Self::new(
                input,
                WriterInputMode::Passthrough,
                req,
                file_ord,
                explicit_ordering,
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
                explicit_ordering,
            )))
        } else {
            let file_ord = query_sort.and_then(|sort| sort.surviving);
            let req = file_ord.clone().map(Into::into);
            if *single_writer_task {
                Ok(Arc::new(Self::new(
                    analyzed_input,
                    WriterInputMode::SinglePartition,
                    req,
                    file_ord,
                    explicit_ordering,
                )))
            } else {
                Ok(Arc::new(Self::new(
                    analyzed_input,
                    WriterInputMode::Passthrough,
                    req,
                    file_ord,
                    explicit_ordering,
                )))
            }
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
            self.explicit_ordering,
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
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::empty::EmptyExec;

    use super::*;
    use crate::coalesce::CoalesceExec;

    #[test]
    fn explicit_sort_preserves_dictionary_columns_across_all_modes() -> Result<()> {
        let dict_type = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let schema = Arc::new(Schema::new(vec![Field::new("x", dict_type.clone(), true)]));
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new(
            Arc::new(Column::new("x", 0)),
            SortOptions::default(),
        )])
        .ok_or_else(|| {
            datafusion_common::internal_datafusion_err!("expected non-empty ordering")
        })?;

        // 1. SinglePartition (`local` plain write)
        let local_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let local_exec =
            WriterInputExec::unresolved(local_input, vec![], 4, true, Some(ordering.clone()))
                .resolve()?;
        assert_eq!(local_exec.schema().field(0).data_type(), &dict_type);

        // 2. Passthrough (`local-cluster` plain write)
        let cluster_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let cluster_exec =
            WriterInputExec::unresolved(cluster_input, vec![], 4, false, Some(ordering.clone()))
                .resolve()?;
        assert_eq!(cluster_exec.schema().field(0).data_type(), &dict_type);

        // 3. QueryPartitions (`repartition` / `coalesce` write)
        let repart_input: Arc<dyn ExecutionPlan> =
            Arc::new(CoalesceExec::new(Arc::new(EmptyExec::new(schema)), 2));
        let repart_exec =
            WriterInputExec::unresolved(repart_input, vec![], 4, false, Some(ordering))
                .resolve()?;
        assert_eq!(repart_exec.schema().field(0).data_type(), &dict_type);
        Ok(())
    }
}
