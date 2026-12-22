// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use datafusion::arrow::array::StringArray;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_backend::arrow::relation_schema_to_arrow;
use sail_plan_backend::datafusion::build_execution_plan;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::job::JobService;
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::graph::PlanRoot;
use sail_plan_core::graph::deferred::Deferred;

use crate::compile::{analyze_spec, compile_spec};
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::explain::explain_plan;

/// Runs analysis on `plan` and returns its Arrow output schema without executing or pinning leases.
pub async fn analyze_schema(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<ArrowSchema>> {
    let (analyzed, _origins) = analyze_spec(context, configuration, plan).await?;
    let graph = analyzed.graph();
    match graph.root() {
        PlanRoot::Relation(relation_id) => {
            let relation = graph.relation(relation_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "invalid analyzed root relation {}",
                    relation_id.0
                ))
            })?;
            let Deferred::Ready(relation_schema) = &relation.schema else {
                return Err(PlanServiceError::InvalidInput(
                    "analyzed root relation schema is not ready".to_string(),
                ));
            };
            Ok(Arc::new(relation_schema_to_arrow(
                graph.symbols(),
                graph.types(),
                relation_schema,
            )?))
        }
        PlanRoot::Command(_) => Ok(Arc::new(ArrowSchema::empty())),
    }
}

/// Compiles `plan` through the unified engine, admits it in the backend, and builds a DataFusion
/// `ExecutionPlan`.
pub async fn build_physical_plan(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
    if let spec::Plan::Command(command) = plan
        && let spec::CommandNode::Explain { mode, input } = &command.node
    {
        let text = explain_plan(context, configuration, kernels, input, mode.clone()).await?;
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "plan",
            ArrowDataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![text]))])
            .map_err(PlanBackendError::from)?;
        return Ok(context.read_batch(batch)?.create_physical_plan().await?);
    }
    let compiled = compile_spec(context, configuration, kernels, plan).await?;
    let state = context.state();
    let execution_plan = build_execution_plan(&compiled.admitted, &state).await?;
    Ok(execution_plan)
}

/// Compiles and executes `plan`, dispatching through `JobService` when installed on the session
/// or executing directly via DataFusion otherwise.
pub async fn execute_plan(
    context: &SessionContext,
    configuration: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let execution_plan = build_physical_plan(context, configuration, kernels, plan).await?;
    if let Ok(job_service) = context.extension::<JobService>() {
        Ok(job_service
            .runner()
            .execute(context, execution_plan)
            .await?)
    } else {
        Ok(execute_stream(execution_plan, context.task_ctx())?)
    }
}
