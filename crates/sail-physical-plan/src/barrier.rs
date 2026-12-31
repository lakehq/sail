// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, collect,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use futures::{StreamExt, TryStreamExt};
use sail_catalog::command::CatalogCommand;
use sail_common_datafusion::catalog::iceberg::CreatedIcebergTable;
use sail_common_datafusion::extension::task_context_with_extension;

use crate::catalog_command::CatalogCommandExec;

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

    fn prepare_create(&self, context: &mut Arc<TaskContext>) -> Result<Option<ConditionalCreate>> {
        for precondition in &self.preconditions {
            if precondition.exists(|node| {
                let Some(exec) = node.downcast_ref::<CatalogCommandExec>() else {
                    return Ok(false);
                };
                let (options, conditional) = match exec.command() {
                    CatalogCommand::CreateTableForConditionalWrite { options, .. } => {
                        (options, true)
                    }
                    CatalogCommand::CreateTable { options, .. } => (options, false),
                    _ => return Ok(false),
                };
                // Both job preparation and direct execution may visit the same barrier.
                if options.is_write_precondition
                    && options.format.eq_ignore_ascii_case("iceberg")
                    && context
                        .session_config()
                        .get_extension::<CreatedIcebergTable>()
                        .is_none()
                {
                    *context = task_context_with_extension(
                        context,
                        Arc::new(CreatedIcebergTable::default()),
                    );
                }
                Ok(conditional)
            })? {
                if self.preconditions.len() != 1
                    || self.properties.output_partitioning().partition_count() != 1
                {
                    return internal_err!("conditional CTAS requires a single create and commit");
                }
                return Ok(Some(ConditionalCreate(precondition.clone())));
            }
        }
        Ok(None)
    }
}

/// Execute a conditional CTAS precondition once on the driver before workers can
/// write files or local range sampling can drain and discard the create result.
pub struct ConditionalCreate(Arc<dyn ExecutionPlan>);

impl ConditionalCreate {
    pub fn extract(
        plan: Arc<dyn ExecutionPlan>,
        context: &mut Arc<TaskContext>,
    ) -> Result<(Arc<dyn ExecutionPlan>, Option<Self>)> {
        let mut create = None;
        let plan = plan
            .transform_up(|node| {
                if let Some(barrier) = node.downcast_ref::<BarrierExec>()
                    && let Some(condition) = barrier.prepare_create(context)?
                {
                    if create.replace(condition).is_some() {
                        return internal_err!("multiple conditional CTAS operations in one plan");
                    }
                    return Ok(Transformed::yes(barrier.plan.clone()));
                }
                Ok(Transformed::no(node))
            })
            .data()?;
        Ok((plan, create))
    }

    pub async fn resolve(
        self,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.execute(context).await? {
            Ok(plan)
        } else {
            Ok(Arc::new(EmptyExec::new(plan.schema())))
        }
    }

    /// Returns whether this job created the table and should proceed with its write.
    pub async fn execute(self, context: Arc<TaskContext>) -> Result<bool> {
        let batches = collect(self.0, context).await?;
        if let [batch] = batches.as_slice()
            && batch.num_rows() == 1
            && let [column] = batch.columns()
            && let ScalarValue::Boolean(Some(created)) =
                ScalarValue::try_from_array(column.as_ref(), 0)?
        {
            return Ok(created);
        }
        internal_err!("conditional table creation must return one boolean")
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
        mut context: Arc<TaskContext>,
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
        let conditional_create = self.prepare_create(&mut context)?;
        let preconditions = self.preconditions.clone();
        let plan = self.plan.clone();
        let schema = self.schema();
        let outer = futures::stream::once(async move {
            if let Some(create) = conditional_create {
                return create
                    .resolve(plan, context.clone())
                    .await?
                    .execute(partition, context);
            }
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
