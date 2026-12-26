// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::StringArray;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_physical_optimizer::get_required_physical_optimizers;
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_to_arrow};
use sail_plan_backend::datafusion::{
    build_execution_plan_for_optimization, finalize_execution_plan_output,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::graph::{CommandKind, Deferred, PlanGraph, PlanRoot};

use crate::compile::{
    analyze_spec_with_operation, compile_graph_with_operation, compile_spec_with_operation,
};
use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::explain::explain_plan_with_operation;
use crate::migration::TranslationAttachments;
use crate::operation::PlanningOperation;

/// Runs analysis inside `op` and returns the Arrow output schema without executing or pinning leases.
pub async fn analyze_schema_with_operation(
    op: &mut PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
    let (analyzed, _origins) = analyze_spec_with_operation(op, plan).await?;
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
                graph.data_types(),
                relation_schema,
            )?))
        }
        PlanRoot::Command(command_id) => {
            let command = graph.command(command_id).ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "invalid analyzed root command {}",
                    command_id.0
                ))
            })?;
            match &command.kind {
                CommandKind::ShowString { .. } => Ok(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("show_string", arrow_schema::DataType::Utf8, false),
                ]))),
                CommandKind::HtmlString { .. } => Ok(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("html_string", arrow_schema::DataType::Utf8, false),
                ]))),
                CommandKind::Action { .. } => match &command.schema {
                    Deferred::Ready(schema) => Ok(Arc::new(schema_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        schema,
                    )?)),
                    Deferred::Pending(_) => Ok(Arc::new(arrow_schema::Schema::empty())),
                },
                CommandKind::Explain { .. } | CommandKind::Noop => {
                    Ok(Arc::new(arrow_schema::Schema::empty()))
                }
            }
        }
    }
}

/// Runs analysis on `plan` and returns its Arrow output schema without executing or pinning leases.
pub async fn analyze_schema(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
    let mut op = PlanningOperation::new(context, config, kernels);
    let result = analyze_schema_with_operation(&mut op, plan).await;
    drop(op);
    result
}

/// Compiles `plan` inside `op`, admits it in the backend, and builds a DataFusion `ExecutionPlan`.
pub async fn build_physical_plan_with_operation(
    op: PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
    let context = op.context.clone();
    if let spec::Plan::Command(command) = plan
        && let spec::CommandNode::Explain { mode, input } = &command.node
    {
        let text = explain_plan_with_operation(op, input, mode.clone()).await?;
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "plan",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![text]))])
            .map_err(PlanBackendError::from)?;
        return Ok(context.read_batch(batch)?.create_physical_plan().await?);
    }
    let compiled = compile_spec_with_operation(op, plan).await?;
    let state = context.state();
    let (execution_plan, exit_schema) = build_execution_plan_for_optimization(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &state,
    )
    .await?;
    let execution_plan = optimize_physical_plan(execution_plan, &state)?;
    let execution_plan = finalize_execution_plan_output(
        &compiled.plan,
        compiled.output_schema().as_ref(),
        execution_plan,
        exit_schema.as_deref(),
    )?;
    Ok(execution_plan)
}

/// Compiles `plan` through the unified engine, admits it in the backend, and builds a DataFusion
/// `ExecutionPlan`.
pub async fn build_physical_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
    let op = PlanningOperation::new(context, config, kernels);
    build_physical_plan_with_operation(op, plan).await
}

/// Applies the full session physical optimizer pipeline while preserving the `LakeProcedureExec`
/// root bypass.
pub(crate) fn optimize_physical_plan(
    mut plan: Arc<dyn ExecutionPlan>,
    state: &SessionState,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    if plan.is::<sail_physical_plan::lake_procedure::LakeProcedureExec>() {
        return Ok(plan);
    }
    let config = state.config_options().as_ref();
    for rule in state.physical_optimizers() {
        plan = rule.optimize(plan, config)?;
    }
    Ok(plan)
}

/// Applies only the physical optimizer passes required for execution correctness
/// (distribution, sorting, writer input resolution, explicit repartition elimination,
/// and input file metadata propagation).
pub(crate) fn optimize_required_physical_plan(
    mut plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    for rule in get_required_physical_optimizers() {
        plan = rule.optimize(plan, config)?;
    }
    Ok(plan)
}

/// Returns `true` when `plan` is a driver-only unified command node that mutates or inspects
/// driver-local session or catalog state and must execute directly on the driver.
pub fn is_driver_local_command_plan(plan: &Arc<dyn ExecutionPlan>) -> bool {
    crate::services::is_driver_local_command_plan(plan)
}

/// Compiles and executes an already-constructed portable `PlanGraph` inside `op` (used by
/// scoped host requests such as distinct pivot-value discovery).
pub(crate) async fn execute_graph_with_operation(
    op: PlanningOperation,
    attachments: &mut TranslationAttachments,
    graph: PlanGraph,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let context = op.context.clone();
    let compiled = compile_graph_with_operation(op, attachments, OriginMap::new(), graph).await?;
    let state = context.state();
    let (execution_plan, exit_schema) = build_execution_plan_for_optimization(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &state,
    )
    .await?;
    let execution_plan = optimize_physical_plan(execution_plan, &state)?;
    let execution_plan = finalize_execution_plan_output(
        &compiled.plan,
        compiled.output_schema().as_ref(),
        execution_plan,
        exit_schema.as_deref(),
    )?;
    if !is_driver_local_command_plan(&execution_plan)
        && let Ok(job_service) = context.extension::<JobService>()
    {
        Ok(job_service
            .runner()
            .execute(&context, execution_plan)
            .await?)
    } else {
        Ok(execute_stream(execution_plan, context.task_ctx())?)
    }
}

/// Compiles and executes `plan` inside an existing `PlanningOperation`.
pub async fn execute_plan_with_operation(
    op: PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let context = op.context.clone();
    let execution_plan = build_physical_plan_with_operation(op, plan).await?;
    if !is_driver_local_command_plan(&execution_plan)
        && let Ok(job_service) = context.extension::<JobService>()
    {
        Ok(job_service
            .runner()
            .execute(&context, execution_plan)
            .await?)
    } else {
        Ok(execute_stream(execution_plan, context.task_ctx())?)
    }
}

/// Compiles and executes `plan`, dispatching through `JobService` when installed on the session
/// or executing directly via DataFusion otherwise.
pub async fn execute_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let op = PlanningOperation::new(context, config, kernels);
    execute_plan_with_operation(op, plan).await
}
