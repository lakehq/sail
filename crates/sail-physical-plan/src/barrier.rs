// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::{Result, exec_err};
use futures::{StreamExt, TryStreamExt};

/// A physical plan node that enforces a barrier between preconditions and the actual plan.
///
/// This node has `n` children (`n >= 1`), where the first `n - 1` children (possibly none)
/// are preconditions and the last child is the actual plan.
///
/// When `execute(partition, context)` is called, it lazily starts and exhausts each precondition
/// child sequentially before executing and returning partition `partition` of the actual plan
/// (reading partition `0` whenever a precondition has a single broadcast partition). In local
/// execution, `resolve_range_partitions` also drains preconditions before running downstream
/// `RangeRepartitionExec` samples. This guarantees that the side effects of the preconditions
/// (e.g. catalog commands or file deletions) are complete before any part of the actual plan runs.
///
/// **Partition matching**: The `EnforceBarrierPartitioning` physical optimizer rule pushes
/// `ScalarSubqueryExec` below `BarrierExec` and wraps preconditions with `RepartitionExec`
/// (round-robin) or `CoalescePartitionsExec` to match the partition count of the actual plan in
/// local execution.
///
/// **Distributed execution**: In distributed processing, `JobGraph` materializes each precondition
/// as a stage barrier so dependent stages in `BarrierExec::plan()` (and subsequent preconditions)
/// are not scheduled until the precondition stage succeeds, and multi-partition barrier stages
/// drain 1-partition broadcast preconditions on every partition.
#[derive(Debug, Clone)]
pub struct BarrierExec {
    preconditions: Vec<Arc<dyn ExecutionPlan>>,
    plan: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl BarrierExec {
    pub fn new(preconditions: Vec<Arc<dyn ExecutionPlan>>, plan: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::new(plan.properties().as_ref().clone());
        Self {
            preconditions,
            plan,
            properties,
        }
    }

    pub fn preconditions(&self) -> &[Arc<dyn ExecutionPlan>] {
        &self.preconditions
    }

    pub fn plan(&self) -> &Arc<dyn ExecutionPlan> {
        &self.plan
    }
}

impl DisplayAs for BarrierExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "BarrierExec")
    }
}

impl ExecutionPlan for BarrierExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        // Never repartition children based on input partitioning heuristics;
        // partition alignment is handled explicitly by `EnforceBarrierPartitioning`.
        vec![false; self.children().len()]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.preconditions
            .iter()
            .chain(std::iter::once(&self.plan))
            .collect()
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
        let plan = children.pop().ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(format!(
                "{} requires at least 1 child (the actual plan)",
                self.name()
            ))
        })?;
        Ok(Arc::new(Self::new(children, plan)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let num_partitions = self.properties.output_partitioning().partition_count();
        if partition >= num_partitions {
            return exec_err!(
                "{}: partition index {} out of range ({})",
                self.name(),
                partition,
                num_partitions
            );
        }
        let preconditions = self.preconditions.clone();
        let plan = self.plan.clone();
        let schema = self.schema();
        let outer = futures::stream::once(async move {
            for precondition in preconditions {
                let precondition_partitions = precondition
                    .properties()
                    .output_partitioning()
                    .partition_count();
                let precondition_partition = if precondition_partitions == 1 {
                    0
                } else if partition < precondition_partitions {
                    partition
                } else {
                    return exec_err!(
                        "{}: precondition partition index {} out of range ({})",
                        Self::static_name(),
                        partition,
                        precondition_partitions
                    );
                };
                let mut stream = precondition.execute(precondition_partition, context.clone())?;
                while let Some(batch) = stream.next().await {
                    // Discard the batch; we only care about side effects.
                    batch?;
                }
            }
            plan.execute(partition, context)
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, outer)))
    }
}
