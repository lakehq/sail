// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::StringArray;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionContext;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_physical_optimizer::get_required_physical_optimizers;
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_to_arrow};
use sail_plan_backend::datafusion::{
    build_execution_plan_for_optimization, finalize_execution_plan_output,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{CommandKind, Deferred, PlanGraph, PlanRoot, TaskPlacement};
use sail_plan_engine::schedule::AnalyzedPlan;

use crate::compile::{
    CompiledPlan, PlanningMetrics, StepObserver, analyze_with_origins_and_metrics,
    compile_graph_with_operation, compile_graph_with_operation_observed,
};
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::explain::explain_graph_with_operation;
use crate::operation::PlanningOperation;

/// Executable DataFusion physical plan paired with its authoritative portable `TaskPlacement`
/// selected during physical planning.
pub struct BuiltExecutionPlan {
    pub plan: Arc<dyn ExecutionPlan>,
    pub placement: TaskPlacement,
}

impl BuiltExecutionPlan {
    /// Returns `true` when physical planning placed this plan on the driver.
    pub fn is_driver(&self) -> bool {
        matches!(self.placement, TaskPlacement::Driver)
    }
}

/// Computes the Arrow output schema of an already-analyzed `AnalyzedPlan`.
pub fn analyzed_plan_output_schema(
    analyzed: &AnalyzedPlan,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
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
                CommandKind::Explain { .. } => Ok(Arc::new(arrow_schema::Schema::new(vec![
                    arrow_schema::Field::new("plan", arrow_schema::DataType::Utf8, false),
                ]))),
                CommandKind::Noop => Ok(Arc::new(arrow_schema::Schema::empty())),
                CommandKind::Dml(_)
                | CommandKind::Session(_)
                | CommandKind::Catalog(_)
                | CommandKind::Write(_)
                | CommandKind::Procedure(_)
                | CommandKind::Maintenance(_) => match &command.schema {
                    Deferred::Ready(schema) => Ok(Arc::new(schema_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        schema,
                    )?)),
                    Deferred::Pending(_) => Ok(Arc::new(arrow_schema::Schema::empty())),
                },
            }
        }
    }
}

/// Runs analysis on a portable `PlanGraph` inside `op` and returns its Arrow output schema
/// without executing or pinning leases.
pub async fn analyze_graph_schema_with_origins(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    graph: PlanGraph,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
    let mut metrics = PlanningMetrics::default();
    let analyzed = analyze_with_origins_and_metrics(op, origins, graph, &mut metrics).await?;
    analyzed_plan_output_schema(&analyzed)
}

/// Runs analysis on a portable `PlanGraph` inside `op` and returns its Arrow output schema.
pub async fn analyze_graph_schema(
    op: &mut PlanningOperation,
    graph: PlanGraph,
) -> PlanServiceResult<Arc<arrow_schema::Schema>> {
    let mut origins = OriginMap::new();
    analyze_graph_schema_with_origins(op, &mut origins, graph).await
}

/// Builds an executable DataFusion `BuiltExecutionPlan` from an already-compiled `CompiledPlan`,
/// keeping backend lowering and DataFusion physical optimization distinct from the unified
/// planning schedule.
pub async fn build(
    context: &SessionContext,
    compiled: &CompiledPlan,
) -> PlanServiceResult<BuiltExecutionPlan> {
    if let PlanRoot::Command(cmd_id) = compiled.graph().root()
        && let Some(cmd) = compiled.graph().command(cmd_id)
        && let CommandKind::Explain { mode, target } = cmd.kind
    {
        return crate::explain::build_compiled_explain_execution_plan(
            context, compiled, mode, target,
        )
        .await;
    }
    let placement = compiled.plan.root_placement();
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
    Ok(BuiltExecutionPlan {
        plan: execution_plan,
        placement,
    })
}

/// Compiles a native `PlanGraph` inside `op` (handling native `CommandKind::Explain` without
/// executing side effects) and builds a `BuiltExecutionPlan`.
pub async fn build_graph_with_operation(
    op: PlanningOperation,
    origins: OriginMap,
    mut graph: PlanGraph,
) -> PlanServiceResult<BuiltExecutionPlan> {
    let context = op.context.clone();
    if let PlanRoot::Command(cmd_id) = graph.root()
        && let Some(cmd) = graph.command(cmd_id)
        && let CommandKind::Explain { mode, target } = cmd.kind
    {
        match target {
            PlanRoot::Relation(rel_id) => {
                graph
                    .set_relation_root(rel_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
            }
            PlanRoot::Command(inner_cmd_id) => {
                graph
                    .set_command_root(inner_cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
            }
        }
        let target_graph = graph
            .compact()
            .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
        let text = explain_graph_with_operation(op, origins, target_graph, mode).await?;
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "plan",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![text]))])
            .map_err(PlanBackendError::from)?;
        let exec = context.read_batch(batch)?.create_physical_plan().await?;
        return Ok(BuiltExecutionPlan {
            plan: exec,
            placement: TaskPlacement::Driver,
        });
    }
    let compiled = compile_graph_with_operation(op, origins, graph).await?;
    build(&context, &compiled).await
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

/// Applies only the physical optimizer passes required for execution correctness.
pub(crate) fn optimize_required_physical_plan(
    mut plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    for rule in get_required_physical_optimizers() {
        plan = rule.optimize(plan, config)?;
    }
    Ok(plan)
}

/// Centralized execution router honoring the authoritative `TaskPlacement` selected during
/// physical planning. Driver-placed plans execute directly on the driver. Worker-placed
/// plans dispatch through `JobService` when installed on the session.
pub async fn execute_built_plan(
    context: &SessionContext,
    built: BuiltExecutionPlan,
) -> PlanServiceResult<SendableRecordBatchStream> {
    match built.placement {
        TaskPlacement::Driver => Ok(execute_stream(built.plan, context.task_ctx())?),
        TaskPlacement::Worker => {
            if let Ok(job_service) = context.extension::<JobService>() {
                Ok(job_service.runner().execute(context, built.plan).await?)
            } else {
                Ok(execute_stream(built.plan, context.task_ctx())?)
            }
        }
    }
}

/// Compiles, builds, and executes a portable `PlanGraph` inside `op`.
pub async fn execute_graph_with_operation(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let context = op.context.clone();
    let built = build_graph_with_operation(op, origins, graph).await?;
    execute_built_plan(&context, built).await
}

/// Compiles and executes an already-constructed portable `PlanGraph` inside `op`, accumulating
/// external request metrics into `metrics` and optionally forwarding observed child steps tagged
/// with `scope_override`.
pub(crate) async fn execute_graph_with_operation_observed(
    op: PlanningOperation,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
    scope_override: Option<sail_plan_engine::runtime::ScopeId>,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let context = op.context.clone();
    let compiled = compile_graph_with_operation_observed(
        op,
        OriginMap::new(),
        graph,
        metrics,
        scope_override,
        observer,
    )
    .await?;
    let built = build(&context, &compiled).await?;
    execute_built_plan(&context, built).await
}

/// Compiles and executes an already-constructed portable `PlanGraph` inside `op`, accumulating
/// external request metrics into `metrics`.
pub async fn execute_graph_with_operation_metrics(
    op: PlanningOperation,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<SendableRecordBatchStream> {
    execute_graph_with_operation_observed(op, graph, metrics, None, None).await
}
