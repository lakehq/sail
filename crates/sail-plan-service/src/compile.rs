// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_plan_backend::arrow::require_symbol;
use sail_plan_backend::datafusion::compute_plan_output_schema;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    ExecutionLease, FunctionKernels, ReachableResources, build_binding_key,
    parse_leased_function_id,
};
use sail_plan_core::graph::{
    AlterTableOpCmd, CallArgument, CatalogCommand, CommandId, CommandKind, DataType, Deferred,
    DmlCommand, ExplainModeCmd, Expression, ExpressionFragment, ExpressionId, ExpressionKind,
    FunctionSyntax, InsertModeCmd, Origin, PlanContext, PlanGraph, PlanRoot, RelationId,
    RelationKind, SaveTypeCmd, TableSaveMethodCmd, TimeUnit, TimestampZone, TypedValue, Value,
    WriteCommand, WriteToModeCmd,
};
use sail_plan_engine::runtime::{Request, RequestPayload, Response, ResponsePayload};
use sail_plan_engine::schedule::{
    AnalyzedPlan, PhysicalPlan, PlanningOutput, PlanningProgress, PlanningStep, ScheduleMode,
    advance, resume, start, start_from_analyzed, start_from_analyzed_observable, start_observable,
};

use crate::diagnostics::{OriginMap, StructuredDiagnostic};
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::{
    bind_function_request, discover_function_request, plan_scan_read_request,
    resolve_pivot_request, resolve_source_request,
};

/// External request counts observed during a single `PlanningOperation`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanningMetrics {
    pub source_requests: usize,
    pub discovery_requests: usize,
    pub pivot_requests: usize,
    pub function_bind_requests: usize,
    pub scan_read_requests: usize,
}

/// Observation options controlling which read-only graph snapshots are captured during
/// single-operation compilation for EXPLAIN or tracing.
#[derive(Debug, Clone, Copy, Default)]
pub struct ExplainObservationOptions {
    pub capture_input: bool,
    pub capture_analyzed: bool,
    pub record_steps: bool,
}

impl ExplainObservationOptions {
    pub fn for_mode(mode: ExplainModeCmd) -> Self {
        match mode {
            ExplainModeCmd::Unspecified | ExplainModeCmd::Simple | ExplainModeCmd::Codegen => {
                Self::default()
            }
            ExplainModeCmd::Extended
            | ExplainModeCmd::Cost
            | ExplainModeCmd::Formatted
            | ExplainModeCmd::Analyze => Self {
                capture_input: false,
                capture_analyzed: true,
                record_steps: false,
            },
            ExplainModeCmd::Verbose => Self {
                capture_input: true,
                capture_analyzed: true,
                record_steps: true,
            },
        }
    }

    pub fn any(self) -> bool {
        self.capture_input || self.capture_analyzed || self.record_steps
    }
}

/// Read-only planning snapshots captured strictly when requested by an `Explain` root or
/// explicit observed compilation. Ordinary non-explain executions keep this `None` with zero
/// snapshot overhead.
#[derive(Debug, Clone, Default)]
pub struct ExplainObservations {
    pub input_graph: Option<String>,
    pub analyzed_graph: Option<String>,
    pub steps: Vec<(PlanningStep, String)>,
}

/// Output of compiling a plan through one observable `PlanningOperation`.
pub struct ObservedCompiledPlan {
    pub compiled: CompiledPlan,
    pub input_graph: Option<String>,
    pub analyzed_graph: Option<String>,
    pub steps: Vec<(PlanningStep, String)>,
    pub metrics: PlanningMetrics,
}

/// Result of compiling a query plan through the unified engine into an opaque `PhysicalPlan`
/// paired with its `ExecutionLease` and `FunctionKernels`.
pub struct CompiledPlan {
    pub plan: PhysicalPlan,
    pub lease: ExecutionLease,
    pub kernels: Arc<dyn FunctionKernels>,
    pub output_schema: Arc<arrow_schema::Schema>,
    pub origins: OriginMap,
    pub(crate) observations: Option<ExplainObservations>,
}

impl CompiledPlan {
    pub fn graph(&self) -> &PlanGraph {
        self.plan.graph()
    }

    pub fn lease(&self) -> &ExecutionLease {
        &self.lease
    }

    pub fn kernels(&self) -> &dyn FunctionKernels {
        self.kernels.as_ref()
    }

    pub fn output_schema(&self) -> &Arc<arrow_schema::Schema> {
        &self.output_schema
    }

    pub fn observations(&self) -> Option<&ExplainObservations> {
        self.observations.as_ref()
    }
}

pub(crate) fn explain_root_mode(graph: &PlanGraph) -> Option<(ExplainModeCmd, PlanRoot)> {
    let PlanRoot::Command(cmd_id) = graph.root() else {
        return None;
    };
    let command = graph.command(cmd_id)?;
    let CommandKind::Explain { mode, target } = command.kind else {
        return None;
    };
    Some((mode, target))
}

fn render_explain_target_tree(graph: &PlanGraph) -> String {
    match explain_root_mode(graph) {
        Some((_, target)) => crate::explain::format_root_tree(graph, target),
        None => crate::explain::format_graph_tree(graph),
    }
}

/// Prepares a portable `PlanGraph` once inside `op` (qualifying `saveAsTable` write targets
/// against the operation snapshot and resolving standalone `DEFAULT` values in `InsertInto`
/// inputs) so `analyze` and `compile` share one canonical native entry path.
async fn prepare_graph_for_operation(
    op: &mut PlanningOperation,
    mut graph: PlanGraph,
) -> PlanServiceResult<PlanGraph> {
    qualify_write_target_in_graph(op, &mut graph).await?;
    if graph
        .expressions()
        .iter()
        .any(|e| matches!(e.kind, ExpressionKind::DefaultColumnValue))
    {
        graph = resolve_insert_defaults_in_graph(op, graph).await?;
    }
    Ok(graph)
}

/// Returns the effective command root, looking through a wrapping `CommandKind::Explain`
/// whose target is another command.
fn effective_command_root(graph: &PlanGraph) -> Option<CommandId> {
    let PlanRoot::Command(command_id) = graph.root() else {
        return None;
    };
    if let Some(command) = graph.command(command_id)
        && let CommandKind::Explain {
            target: PlanRoot::Command(inner_id),
            ..
        } = command.kind
    {
        return Some(inner_id);
    }
    Some(command_id)
}

/// Finalizes a `Compile` output into a `CompiledPlan` through one shared command-builder
/// finalization, resource-collection, lease-transfer, and output-schema computation path.
async fn finalize_compiled_plan(
    mut op: PlanningOperation,
    origins: OriginMap,
    output: PlanningOutput,
    observations: Option<ExplainObservations>,
) -> PlanServiceResult<CompiledPlan> {
    let plan: PhysicalPlan = match output {
        PlanningOutput::Physical(plan) => plan,
        PlanningOutput::Analyzed(_) => {
            return Err(PlanServiceError::InvalidInput(
                "expected physical plan output from Compile schedule".to_string(),
            ));
        }
    };
    if let Some(command_id) = effective_command_root(plan.graph())
        && let Some(command) = plan.graph().command(command_id)
    {
        match &command.kind {
            CommandKind::Dml(
                DmlCommand::Delete { .. } | DmlCommand::Update { .. } | DmlCommand::Merge { .. },
            ) => {
                crate::services::dml::finalize_native_dml_builder(&mut op, &plan, command_id)
                    .await?;
            }
            CommandKind::Procedure(_) => {
                crate::services::procedure::finalize_native_procedure_builder(
                    &mut op, &plan, command_id,
                )
                .await?;
            }
            CommandKind::Catalog(
                CatalogCommand::CreateView { .. }
                | CatalogCommand::CreateTemporaryView { .. }
                | CatalogCommand::CloneTable { .. }
                | CatalogCommand::ShowPartitions { .. }
                | CatalogCommand::DescribeTable { .. }
                | CatalogCommand::TruncateTable { .. }
                | CatalogCommand::AlterTable {
                    operation: AlterTableOpCmd::AddCheckConstraint { .. },
                    ..
                },
            )
            | CommandKind::Write(
                WriteCommand::WriteTo {
                    mode: WriteToModeCmd::Overwrite { .. },
                    ..
                }
                | WriteCommand::InsertInto { .. },
            ) => {
                crate::services::command::finalize_native_command_builder(
                    &mut op, &plan, command_id,
                )
                .await?;
            }
            _ => {}
        }
    }
    let reachable = collect_reachable_resources(plan.graph())?;
    let lease = op.registry.into_execution_lease(&reachable)?;
    let output_schema = compute_plan_output_schema(&plan, &lease)?;
    Ok(CompiledPlan {
        plan,
        lease,
        kernels: op.kernels,
        output_schema,
        origins,
        observations,
    })
}

/// Runs the analysis-only schedule on a portable `PlanGraph` inside `op`, retaining pinned
/// operation resources so the returned `AnalyzedPlan` can be passed to `optimize` under the
/// same `PlanningOperation`.
pub async fn analyze(
    op: &mut PlanningOperation,
    graph: PlanGraph,
) -> PlanServiceResult<AnalyzedPlan> {
    let mut metrics = PlanningMetrics::default();
    let mut origins = OriginMap::new();
    analyze_with_origins_and_metrics(op, &mut origins, graph, &mut metrics).await
}

/// Runs the analysis-only schedule on a portable `PlanGraph` inside `op` with explicit source
/// origins and request metrics.
pub async fn analyze_with_origins_and_metrics(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<AnalyzedPlan> {
    let graph = prepare_graph_for_operation(op, graph).await?;
    let explain_opts = explain_root_mode(&graph)
        .map(|(mode, _)| ExplainObservationOptions::for_mode(mode))
        .unwrap_or_default();
    let input_graph = explain_opts
        .capture_input
        .then(|| render_explain_target_tree(&graph));
    let mut steps: Vec<(PlanningStep, String)> = Vec::new();
    let output = if explain_opts.record_steps {
        let mut step_cb = |step: &PlanningStep, current_graph: &PlanGraph| {
            steps.push((step.clone(), render_explain_target_tree(current_graph)));
        };
        drive_schedule_observed(
            op,
            origins,
            ScheduleMode::Analyze,
            graph,
            metrics,
            None,
            Some(&mut step_cb),
        )
        .await?
    } else {
        drive_schedule_observed(
            op,
            origins,
            ScheduleMode::Analyze,
            graph,
            metrics,
            None,
            None,
        )
        .await?
    };
    match output {
        PlanningOutput::Analyzed(analyzed) => {
            if explain_opts.any() {
                let analyzed_graph = explain_opts
                    .capture_analyzed
                    .then(|| render_explain_target_tree(analyzed.graph()));
                op.pending_explain_observations = Some(ExplainObservations {
                    input_graph,
                    analyzed_graph,
                    steps,
                });
            }
            Ok(analyzed)
        }
        PlanningOutput::Physical(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Continues optimization and physical planning from an already-analyzed `AnalyzedPlan` under
/// the same `PlanningOperation`, retaining pinned resources, scope, and origins without
/// repeating analysis or pivot reads.
pub async fn optimize(
    op: PlanningOperation,
    analyzed: AnalyzedPlan,
) -> PlanServiceResult<CompiledPlan> {
    let mut metrics = PlanningMetrics::default();
    optimize_with_origins_and_metrics(op, OriginMap::new(), analyzed, &mut metrics).await
}

/// Continues optimization and physical planning from an `AnalyzedPlan` with explicit origins
/// and request metrics.
pub async fn optimize_with_origins_and_metrics(
    mut op: PlanningOperation,
    mut origins: OriginMap,
    analyzed: AnalyzedPlan,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<CompiledPlan> {
    let explain_opts = explain_root_mode(analyzed.graph())
        .map(|(mode, _)| ExplainObservationOptions::for_mode(mode))
        .unwrap_or_default();
    let mut prior = op.pending_explain_observations.take();
    if explain_opts.capture_analyzed {
        let obs = prior.get_or_insert_with(ExplainObservations::default);
        if obs.analyzed_graph.is_none() {
            obs.analyzed_graph = Some(render_explain_target_tree(analyzed.graph()));
        }
    }
    let output = if explain_opts.record_steps {
        let obs = prior.get_or_insert_with(ExplainObservations::default);
        let progress = start_from_analyzed_observable(analyzed);
        let mut step_cb = |step: &PlanningStep, current_graph: &PlanGraph| {
            obs.steps
                .push((step.clone(), render_explain_target_tree(current_graph)));
        };
        drive_progress_observed(
            &mut op,
            &mut origins,
            progress,
            metrics,
            None,
            Some(&mut step_cb),
        )
        .await?
    } else {
        let progress = start_from_analyzed(analyzed);
        drive_progress_observed(&mut op, &mut origins, progress, metrics, None, None).await?
    };
    finalize_compiled_plan(op, origins, output, prior).await
}

/// Continues observable optimization and physical planning from an `AnalyzedPlan`, driving the
/// exact same schedule as ordinary `optimize`.
pub async fn optimize_observed_with_operation<F>(
    mut op: PlanningOperation,
    mut origins: OriginMap,
    analyzed: AnalyzedPlan,
    options: ExplainObservationOptions,
    mut render_graph: F,
) -> PlanServiceResult<ObservedCompiledPlan>
where
    F: FnMut(&PlanGraph) -> String + Send,
{
    let analyzed_graph = options
        .capture_analyzed
        .then(|| render_graph(analyzed.graph()));
    let mut steps: Vec<(PlanningStep, String)> = Vec::new();
    let mut metrics = PlanningMetrics::default();
    let mut step_cb = |step: &PlanningStep, current_graph: &PlanGraph| {
        if options.record_steps {
            steps.push((step.clone(), render_graph(current_graph)));
        }
    };
    let progress = if options.record_steps {
        start_from_analyzed_observable(analyzed)
    } else {
        start_from_analyzed(analyzed)
    };
    let observer: Option<StepObserver<'_, '_>> = if options.record_steps {
        Some(&mut step_cb)
    } else {
        None
    };
    let output = drive_progress_observed(
        &mut op,
        &mut origins,
        progress,
        &mut metrics,
        None,
        observer,
    )
    .await?;
    let obs = options.any().then(|| ExplainObservations {
        input_graph: None,
        analyzed_graph: analyzed_graph.clone(),
        steps: steps.clone(),
    });
    let compiled = finalize_compiled_plan(op, origins, output, obs).await?;
    Ok(ObservedCompiledPlan {
        compiled,
        input_graph: None,
        analyzed_graph,
        steps,
        metrics,
    })
}

/// Convenience entry point compiling a portable `PlanGraph` end-to-end inside `op` through the
/// single unified schedule.
pub async fn compile(op: PlanningOperation, graph: PlanGraph) -> PlanServiceResult<CompiledPlan> {
    compile_graph_with_operation(op, OriginMap::new(), graph).await
}

/// Compiles a portable `PlanGraph` inside `op` with optional read-only step observation.
pub async fn compile_observed_with_operation<F>(
    mut op: PlanningOperation,
    mut origins: OriginMap,
    graph: PlanGraph,
    options: ExplainObservationOptions,
    mut render_graph: F,
) -> PlanServiceResult<ObservedCompiledPlan>
where
    F: FnMut(&PlanGraph) -> String + Send,
{
    let graph = prepare_graph_for_operation(&mut op, graph).await?;
    let input_graph = options.capture_input.then(|| render_graph(&graph));
    let observable = options.capture_analyzed || options.record_steps;
    let mut analyzed_graph: Option<String> = None;
    let mut steps: Vec<(PlanningStep, String)> = Vec::new();
    let mut metrics = PlanningMetrics::default();
    let mut step_cb = |step: &PlanningStep, current_graph: &PlanGraph| {
        if options.capture_analyzed && step.rule == "CheckTypes" && step.scope.0 == 0 {
            analyzed_graph = Some(render_graph(current_graph));
        }
        if options.record_steps {
            steps.push((step.clone(), render_graph(current_graph)));
        }
    };
    let observer: Option<StepObserver<'_, '_>> = if observable { Some(&mut step_cb) } else { None };
    let output = drive_schedule_observed(
        &mut op,
        &mut origins,
        ScheduleMode::Compile,
        graph,
        &mut metrics,
        None,
        observer,
    )
    .await?;
    let obs = options.any().then(|| ExplainObservations {
        input_graph: input_graph.clone(),
        analyzed_graph: analyzed_graph.clone(),
        steps: steps.clone(),
    });
    let compiled = finalize_compiled_plan(op, origins, output, obs).await?;
    Ok(ObservedCompiledPlan {
        compiled,
        input_graph,
        analyzed_graph,
        steps,
        metrics,
    })
}

/// Runs the analysis-only schedule on an already-constructed portable `PlanGraph` inside `op`.
pub(crate) async fn analyze_graph_with_operation(
    op: &mut PlanningOperation,
    graph: PlanGraph,
) -> PlanServiceResult<AnalyzedPlan> {
    let mut metrics = PlanningMetrics::default();
    analyze_graph_with_operation_metrics(op, graph, &mut metrics).await
}

pub(crate) type StepObserver<'a, 'b> = &'a mut (dyn FnMut(&PlanningStep, &PlanGraph) + Send + 'b);

/// Runs the analysis-only schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics` and optionally forwarding child steps to
/// `observer` tagged with `scope_override`.
pub(crate) async fn analyze_graph_with_operation_observed(
    op: &mut PlanningOperation,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
    scope_override: Option<sail_plan_engine::runtime::ScopeId>,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<AnalyzedPlan> {
    let mut origins = OriginMap::new();
    let output = drive_schedule_observed(
        op,
        &mut origins,
        ScheduleMode::Analyze,
        graph,
        metrics,
        scope_override,
        observer,
    )
    .await?;
    match output {
        PlanningOutput::Analyzed(analyzed) => Ok(analyzed),
        PlanningOutput::Physical(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Runs the analysis-only schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics`.
pub(crate) async fn analyze_graph_with_operation_metrics(
    op: &mut PlanningOperation,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<AnalyzedPlan> {
    analyze_graph_with_operation_observed(op, graph, metrics, None, None).await
}

/// Runs the full compilation schedule on an already-constructed portable `PlanGraph` inside `op`.
pub async fn compile_graph_with_operation(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
) -> PlanServiceResult<CompiledPlan> {
    let mut metrics = PlanningMetrics::default();
    compile_graph_with_operation_metrics(op, origins, graph, &mut metrics).await
}

/// Runs the full compilation schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics` and optionally forwarding child steps to
/// `observer` tagged with `scope_override`.
pub(crate) async fn compile_graph_with_operation_observed(
    mut op: PlanningOperation,
    mut origins: OriginMap,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
    scope_override: Option<sail_plan_engine::runtime::ScopeId>,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<CompiledPlan> {
    let graph = prepare_graph_for_operation(&mut op, graph).await?;
    if observer.is_none()
        && let Some((mode, _)) = explain_root_mode(&graph)
    {
        let explain_opts = ExplainObservationOptions::for_mode(mode);
        if explain_opts.any() {
            let input_graph = explain_opts
                .capture_input
                .then(|| render_explain_target_tree(&graph));
            let mut analyzed_graph: Option<String> = None;
            let mut steps: Vec<(PlanningStep, String)> = Vec::new();
            let mut step_cb = |step: &PlanningStep, current_graph: &PlanGraph| {
                if explain_opts.capture_analyzed && step.rule == "CheckTypes" && step.scope.0 == 0 {
                    analyzed_graph = Some(render_explain_target_tree(current_graph));
                }
                if explain_opts.record_steps {
                    steps.push((step.clone(), render_explain_target_tree(current_graph)));
                }
            };
            let output = drive_schedule_observed(
                &mut op,
                &mut origins,
                ScheduleMode::Compile,
                graph,
                metrics,
                scope_override,
                Some(&mut step_cb),
            )
            .await?;
            let observations = Some(ExplainObservations {
                input_graph,
                analyzed_graph,
                steps,
            });
            return finalize_compiled_plan(op, origins, output, observations).await;
        }
    }
    let output = drive_schedule_observed(
        &mut op,
        &mut origins,
        ScheduleMode::Compile,
        graph,
        metrics,
        scope_override,
        observer,
    )
    .await?;
    finalize_compiled_plan(op, origins, output, None).await
}

/// Runs the full compilation schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics`.
pub async fn compile_graph_with_operation_metrics(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<CompiledPlan> {
    compile_graph_with_operation_observed(op, origins, graph, metrics, None, None).await
}

fn drive_schedule_observed<'a, 'b>(
    op: &'a mut PlanningOperation,
    origins: &'a mut OriginMap,
    mode: ScheduleMode,
    graph: PlanGraph,
    metrics: &'a mut PlanningMetrics,
    scope_override: Option<sail_plan_engine::runtime::ScopeId>,
    observer: Option<StepObserver<'a, 'b>>,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = PlanServiceResult<PlanningOutput>> + Send + 'a>,
> {
    let check_constraint_name = if let PlanRoot::Command(cmd_id) = graph.root()
        && let Some(cmd) = graph.command(cmd_id)
        && let CommandKind::Catalog(CatalogCommand::AlterTable {
            operation: AlterTableOpCmd::AddCheckConstraint { name, .. },
            ..
        }) = &cmd.kind
    {
        graph.symbols().get(*name).map(ToString::to_string)
    } else {
        None
    };
    let progress = if observer.is_some() {
        start_observable(mode, graph)
    } else {
        start(mode, graph)
    };
    let fut = drive_progress_observed(op, origins, progress, metrics, scope_override, observer);
    if let Some(constraint_name) = check_constraint_name {
        Box::pin(async move {
            fut.await.map_err(|err| {
                let msg = err.to_string();
                if msg.contains("[DELTA_") {
                    err
                } else {
                    PlanServiceError::InvalidInput(format!(
                        "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{constraint_name}`: {msg}"
                    ))
                }
            })
        })
    } else {
        fut
    }
}

fn drive_progress_observed<'a, 'b>(
    op: &'a mut PlanningOperation,
    origins: &'a mut OriginMap,
    mut progress: PlanningProgress,
    metrics: &'a mut PlanningMetrics,
    scope_override: Option<sail_plan_engine::runtime::ScopeId>,
    mut observer: Option<StepObserver<'a, 'b>>,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = PlanServiceResult<PlanningOutput>> + Send + 'a>,
> {
    Box::pin(async move {
        let mut last_rule: Option<String> = None;
        loop {
            match progress {
                PlanningProgress::Advanced { state, step } => {
                    last_rule = Some(format!("{:?}", step.rule));
                    if let Some(cb) = observer.as_deref_mut() {
                        let effective_step = match scope_override {
                            Some(parent_scope) if step.scope.0 == 0 => PlanningStep {
                                scope: parent_scope,
                                rule: step.rule,
                            },
                            _ => step,
                        };
                        cb(&effective_step, state.graph());
                    }
                    progress = advance(state);
                }
                PlanningProgress::Suspended {
                    state,
                    requests,
                    retired_scopes,
                } => {
                    for scope in retired_scopes {
                        op.retire_scope(scope.0);
                    }
                    let responses = fulfill_requests(
                        op,
                        origins,
                        requests,
                        metrics,
                        last_rule.as_deref(),
                        observer.as_deref_mut(),
                    )
                    .await?;
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(output) => return Ok(output),
                PlanningProgress::Failed(error) => {
                    let mut diag = StructuredDiagnostic::from_plan_error(error, origins);
                    if let Some(rule) = last_rule.as_deref() {
                        diag = diag.with_scope(format!("rule:{rule}"));
                    }
                    return Err(PlanServiceError::from_structured_diagnostic(diag));
                }
            }
        }
    })
}

fn enrich_function_service_error(
    err: PlanServiceError,
    origin: Origin,
    name: &[String],
    arg_types: Vec<String>,
    origins: &OriginMap,
    active_rule: Option<&str>,
) -> PlanServiceError {
    use sail_plan_backend::error::PlanBackendError;
    use sail_plan_core::error::PlanError;

    let default_plan_err = match &err {
        PlanServiceError::Planning { error, .. } => *error,
        PlanServiceError::Backend(PlanBackendError::Plan(e)) => *e,
        PlanServiceError::Backend(
            PlanBackendError::InvalidArgument(_) | PlanBackendError::MissingArgument(_),
        ) => PlanError::InvalidArity { origin },
        PlanServiceError::Backend(PlanBackendError::SchemaMismatch(_)) => {
            PlanError::TypeMismatch { origin }
        }
        PlanServiceError::Backend(
            PlanBackendError::MissingBinding(_)
            | PlanBackendError::MissingKernel { .. }
            | PlanBackendError::Analysis(_)
            | PlanBackendError::Unsupported(_),
        ) => PlanError::UnresolvedFunction { origin },
        PlanServiceError::InvalidInput(msg)
            if msg.contains("arity")
                || msg.contains("argument")
                || msg.contains("WRONG_NUM_ARGS") =>
        {
            PlanError::InvalidArity { origin }
        }
        PlanServiceError::InvalidInput(msg)
            if msg.contains("type") || msg.contains("DATATYPE_MISMATCH") =>
        {
            PlanError::TypeMismatch { origin }
        }
        PlanServiceError::InvalidInput(_) | PlanServiceError::Unsupported(_) => {
            PlanError::UnresolvedFunction { origin }
        }
        _ => return err,
    };
    let detail = err.to_string();
    let mut diag = StructuredDiagnostic::from_plan_error(default_plan_err, origins);
    if !name.is_empty() {
        diag = diag.with_identifier(name.join("."));
    }
    if !arg_types.is_empty() {
        diag = diag.with_data_types(arg_types);
    }
    if !detail.is_empty() && !matches!(err, PlanServiceError::Planning { .. }) {
        diag = diag.with_argument("detail", detail);
    }
    if let Some(rule) = active_rule {
        diag = diag.with_scope(format!("rule:{rule}"));
    }
    PlanServiceError::from_structured_diagnostic(diag)
}

async fn fulfill_requests(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    requests: Vec<Request>,
    metrics: &mut PlanningMetrics,
    active_rule: Option<&str>,
    mut observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<Vec<Response>> {
    // Validate native DML targets and policy before resolving target/source scan relations in the
    // same batch so invalid DML targets (e.g., views or disallowed store assignment policy) report
    // their expected diagnostics immediately.
    let mut order: Vec<usize> = (0..requests.len()).collect();
    order.sort_by_key(|&idx| {
        let is_dml = matches!(
            &requests[idx].payload,
            RequestPayload::ResolveSource(req)
                if matches!(
                    &req.syntax,
                    sail_plan_engine::runtime::SourceLookupSyntax::Command { command_fragment }
                        if matches!(
                            command_fragment.root(),
                            PlanRoot::Command(cmd_id)
                                if matches!(
                                    command_fragment.command(cmd_id).map(|c| &c.kind),
                                    Some(CommandKind::Dml(_))
                                )
                        )
                )
        );
        !is_dml
    });
    let mut ordered_responses: Vec<Option<Response>> = (0..requests.len()).map(|_| None).collect();
    for idx in order {
        let request = &requests[idx];
        let payload = match &request.payload {
            RequestPayload::ResolveSource(source_request) => {
                metrics.source_requests += 1;
                let resolved =
                    resolve_source_request(op, origins, request.scope.0, source_request).await?;
                ResponsePayload::SourceResolved(resolved)
            }
            RequestPayload::DiscoverFunction(discover_request) => {
                metrics.discovery_requests += 1;
                let capabilities = discover_function_request(
                    &op.context,
                    op.kernels.as_ref(),
                    &mut op.catalog_state,
                    discover_request,
                )
                .map_err(|err| {
                    enrich_function_service_error(
                        err,
                        discover_request.origin,
                        &discover_request.name,
                        Vec::new(),
                        origins,
                        active_rule,
                    )
                })?;
                ResponsePayload::FunctionDiscovered(capabilities)
            }
            RequestPayload::ResolvePivot(pivot_request) => {
                metrics.pivot_requests += 1;
                let resolved = resolve_pivot_request(
                    op,
                    request.scope,
                    pivot_request,
                    metrics,
                    observer.as_deref_mut(),
                )
                .await?;
                ResponsePayload::PivotResolved(resolved)
            }
            RequestPayload::BindFunction(function_request) => {
                metrics.function_bind_requests += 1;
                let bound = bind_function_request(
                    &op.context,
                    &op.config,
                    &op.eval_context,
                    op.kernels.as_ref(),
                    &op.catalog_state,
                    &mut op.registry,
                    request.scope.0,
                    function_request,
                )
                .map_err(|err| {
                    let arg_types = function_request
                        .arguments
                        .iter()
                        .map(|arg| {
                            function_request
                                .data_types
                                .get(arg.field.data_type.0 as usize)
                                .map(|dt| format!("{dt:?}"))
                                .unwrap_or_else(|| "Unknown".to_string())
                        })
                        .collect();
                    enrich_function_service_error(
                        err,
                        function_request.origin,
                        &function_request.name,
                        arg_types,
                        origins,
                        active_rule,
                    )
                })?;
                ResponsePayload::FunctionBound(bound)
            }
            RequestPayload::PlanScanRead(read_request) => {
                metrics.scan_read_requests += 1;
                let planned =
                    plan_scan_read_request(&op.registry, op.kernels.as_ref(), read_request)?;
                ResponsePayload::ScanReadPlanned(planned)
            }
        };
        ordered_responses[idx] = Some(Response {
            id: request.id,
            operation_id: request.operation_id,
            scope: request.scope,
            kind: request.kind,
            payload,
        });
    }
    Ok(ordered_responses.into_iter().flatten().collect())
}

pub fn collect_reachable_resources(graph: &PlanGraph) -> PlanServiceResult<ReachableResources> {
    let mut reachable = ReachableResources::default();
    let effective_cmd = effective_command_root(graph);
    let skip_body_relations = effective_cmd.is_some_and(|cmd_id| {
        matches!(
            graph.command(cmd_id).map(|c| &c.kind),
            Some(CommandKind::Catalog(
                CatalogCommand::CreateView { .. }
                    | CatalogCommand::CreateTemporaryView { .. }
                    | CatalogCommand::DescribeQuery { .. },
            ))
        )
    });
    if !skip_body_relations {
        for (i, is_reachable) in graph.reachable_relations().into_iter().enumerate() {
            if !is_reachable {
                continue;
            }
            let rel_id = RelationId(i as u32);
            let Some(relation) = graph.relation(rel_id) else {
                continue;
            };
            match &relation.kind {
                RelationKind::Scan(scan) => {
                    if let Deferred::Ready(source_id) = scan.source
                        && let Deferred::Ready(snapshot_id) = scan.snapshot
                    {
                        reachable
                            .sources
                            .insert(build_binding_key(graph, source_id, snapshot_id)?);
                    }
                }
                RelationKind::LocalRelation(local) => {
                    let binding_id = require_symbol(graph.symbols(), local.binding_id)?;
                    reachable.local_relations.insert(binding_id);
                }
                RelationKind::Extension(ext) => {
                    reachable.site_builders.insert(ext.site.0);
                }
                _ => {}
            }
        }
    }
    for (i, is_reachable) in graph.reachable_commands().into_iter().enumerate() {
        if !is_reachable {
            continue;
        }
        if let Some(command) = graph.command(CommandId(i as u32))
            && let Some(site) = command.site()
        {
            reachable.site_builders.insert(site.0);
        }
    }
    if !skip_body_relations {
        for (i, is_reachable) in graph.reachable_expressions().into_iter().enumerate() {
            if !is_reachable {
                continue;
            }
            let Some(expression) = graph.expression(ExpressionId(i as u32)) else {
                continue;
            };
            if let ExpressionKind::FunctionCall(call) = &expression.kind
                && let Deferred::Ready(function_id) = call.function
                && let Some(definition) = graph.resources().function(function_id)
            {
                let primitive_name = require_symbol(graph.symbols(), definition.primitive.name)?;
                if let Some(bound_id) = parse_leased_function_id(&primitive_name) {
                    reachable.bound_functions.insert(bound_id);
                }
            }
        }
    }
    Ok(reachable)
}

/// Resolves the target table name of `saveAsTable` writes against the session catalog and
/// database captured in `op.eval_context`, before source resolution can trigger mid-statement
/// database changes.
async fn qualify_write_target_in_graph(
    op: &PlanningOperation,
    graph: &mut PlanGraph,
) -> PlanServiceResult<()> {
    let Some(cmd_id) = effective_command_root(graph) else {
        return Ok(());
    };
    let table_parts = match graph.command(cmd_id).map(|c| &c.kind) {
        Some(CommandKind::Write(WriteCommand::Write {
            save_type:
                SaveTypeCmd::Table {
                    table,
                    save_method: TableSaveMethodCmd::SaveAsTable,
                },
            ..
        })) => {
            let mut parts = Vec::with_capacity(table.len());
            for &sym in table {
                parts.push(require_symbol(graph.symbols(), sym)?);
            }
            parts
        }
        _ => return Ok(()),
    };
    let Ok(manager) = sail_common_datafusion::extension::SessionExtensionAccessor::extension::<
        sail_catalog::manager::CatalogManager,
    >(&op.context) else {
        return Ok(());
    };
    let is_path_table = manager
        .delta_table_path(&table_parts)
        .await
        .ok()
        .flatten()
        .is_some()
        || (table_parts.len() == 2
            && sail_common_datafusion::extension::SessionExtensionAccessor::extension::<
                sail_common_datafusion::datasource::DataSourceRegistry,
            >(&op.context)
            .ok()
            .and_then(|reg| {
                reg.get_lake_source(&table_parts[0].to_ascii_lowercase())
                    .ok()
            })
            .is_some());
    if is_path_table {
        return Ok(());
    }
    let Some(fqn) = op
        .eval_context
        .qualify_object_name(&table_parts)
        .or_else(|| {
            manager
                .resolve_fully_qualified_object_name(&table_parts)
                .ok()
        })
    else {
        return Ok(());
    };
    let mut fqn_syms = Vec::with_capacity(fqn.len());
    for part in &fqn {
        fqn_syms.push(graph.intern_symbol(part).map_err(PlanBackendError::from)?);
    }
    if let Some(cmd) = graph.command_mut(cmd_id)
        && let CommandKind::Write(WriteCommand::Write {
            save_type: SaveTypeCmd::Table { ref mut table, .. },
            ..
        }) = cmd.kind
    {
        *table = fqn_syms;
    }
    Ok(())
}

/// Resolves `ExpressionKind::DefaultColumnValue` nodes directly inside a native `PlanGraph`
/// for `WriteCommand::InsertInto` against target table column defaults using the operation
/// snapshot.
async fn resolve_insert_defaults_in_graph(
    op: &mut PlanningOperation,
    mut graph: PlanGraph,
) -> PlanServiceResult<PlanGraph> {
    let Some(cmd_id) = effective_command_root(&graph) else {
        return Ok(graph);
    };
    let (table_parts, mode_columns, static_partition_cols, start_rel) =
        match graph.command(cmd_id).map(|c| &c.kind) {
            Some(CommandKind::Write(WriteCommand::InsertInto {
                input,
                table,
                mode,
                partition,
                ..
            })) => {
                let mut parts = Vec::with_capacity(table.len());
                for &sym in table {
                    parts.push(require_symbol(graph.symbols(), sym)?);
                }
                let mode_cols = match mode {
                    InsertModeCmd::InsertByColumns { columns, .. } => {
                        let mut cols = Vec::with_capacity(columns.len());
                        for &c in columns {
                            cols.push(require_symbol(graph.symbols(), c)?);
                        }
                        Some(cols)
                    }
                    _ => None,
                };
                let mut static_parts = Vec::new();
                for item in partition {
                    if item.value.is_some() {
                        static_parts.push(require_symbol(graph.symbols(), item.column)?);
                    }
                }
                (parts, mode_cols, static_parts, *input)
            }
            _ => return Ok(graph),
        };
    let qualified_parts = op
        .eval_context
        .qualify_object_name(&table_parts)
        .unwrap_or(table_parts);
    let target_columns =
        crate::services::lookup_insert_target_columns(&op.context, &op.config, &qualified_parts)
            .await;

    let mut stack = vec![start_rel];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let kind_snapshot = graph.relation(rel_id).map(|r| r.kind.clone());
        let Some(kind) = kind_snapshot else {
            continue;
        };
        match kind {
            RelationKind::Values(mut values) => {
                let mut modified = false;
                for row in &mut values.rows {
                    for (slot_idx, expr_id) in row.iter_mut().enumerate() {
                        if graph_expr_contains_default(&graph, *expr_id) {
                            if !graph_expr_is_standalone_default(&graph, *expr_id) {
                                return Err(PlanServiceError::InvalidInput(
                                    "DEFAULT must be a standalone INSERT value".to_string(),
                                ));
                            }
                            let target = map_slot_to_target_column(
                                slot_idx,
                                &target_columns,
                                mode_columns.as_deref(),
                                &static_partition_cols,
                                op.config.case_sensitive,
                            );
                            let new_expr_id =
                                resolve_target_default_into_graph(op, &mut graph, target)?;
                            *expr_id = new_expr_id;
                            modified = true;
                        }
                    }
                }
                if modified && let Some(rel) = graph.relation_mut(rel_id) {
                    rel.kind = RelationKind::Values(values);
                }
            }
            RelationKind::Project(mut project) => {
                let mut modified = false;
                for (slot_idx, item) in project.items.iter_mut().enumerate() {
                    if let sail_plan_core::graph::SelectItem::Expression { expression, .. } = item
                        && graph_expr_contains_default(&graph, *expression)
                    {
                        if !graph_expr_is_standalone_default(&graph, *expression) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT must be a standalone INSERT value".to_string(),
                            ));
                        }
                        let target = map_slot_to_target_column(
                            slot_idx,
                            &target_columns,
                            mode_columns.as_deref(),
                            &static_partition_cols,
                            op.config.case_sensitive,
                        );
                        let new_expr_id =
                            resolve_target_default_into_graph(op, &mut graph, target)?;
                        *expression = replace_standalone_default_in_graph(
                            &mut graph,
                            *expression,
                            new_expr_id,
                        )?;
                        modified = true;
                    }
                }
                if modified && let Some(rel) = graph.relation_mut(rel_id) {
                    rel.kind = RelationKind::Project(project.clone());
                }
                stack.push(project.input);
            }
            RelationKind::SubqueryAlias(s) => stack.push(s.input),
            RelationKind::Limit(l) => stack.push(l.input),
            RelationKind::Sort(s) => stack.push(s.input),
            RelationKind::Filter(f) => stack.push(f.input),
            RelationKind::SetOperation(s) => {
                stack.push(s.left);
                stack.push(s.right);
            }
            _ => {}
        }
    }
    Ok(graph)
}

fn graph_expr_contains_default(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
            return true;
        }
        expr.push_children(&mut stack);
    }
    false
}

fn graph_expr_is_standalone_default(graph: &PlanGraph, mut cur: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return false;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(cur) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::DefaultColumnValue => return true,
            ExpressionKind::Alias(a) => cur = a.expression,
            ExpressionKind::Cast(c) => cur = c.expression,
            _ => return false,
        }
    }
}

fn replace_standalone_default_in_graph(
    graph: &mut PlanGraph,
    root: ExpressionId,
    replacement: ExpressionId,
) -> PlanServiceResult<ExpressionId> {
    let Some(expr) = graph.expression(root).cloned() else {
        return Ok(replacement);
    };
    match expr.kind {
        ExpressionKind::DefaultColumnValue => Ok(replacement),
        ExpressionKind::Alias(mut a) => {
            a.expression = replace_standalone_default_in_graph(graph, a.expression, replacement)?;
            Ok(graph
                .add_expression(Expression::new(ExpressionKind::Alias(a), expr.origin))
                .map_err(PlanBackendError::from)?)
        }
        ExpressionKind::Cast(mut c) => {
            c.expression = replace_standalone_default_in_graph(graph, c.expression, replacement)?;
            Ok(graph
                .add_expression(Expression::new(ExpressionKind::Cast(c), expr.origin))
                .map_err(PlanBackendError::from)?)
        }
        _ => Ok(replacement),
    }
}

/// Adds a portable `Expression` representing `value` directly into `graph` without depending
/// on Sail spec types.
pub(crate) fn scalar_value_to_graph_expr(
    graph: &mut PlanGraph,
    value: &datafusion_common::ScalarValue,
) -> PlanServiceResult<ExpressionId> {
    use datafusion::arrow::array::Array;
    use datafusion_common::ScalarValue;

    let add_lit =
        |g: &mut PlanGraph, dt: DataType, val: Option<Value>| -> PlanServiceResult<ExpressionId> {
            let data_type = g.add_data_type(dt).map_err(PlanBackendError::from)?;
            let val_id = val
                .map(|v| g.add_value(v).map_err(PlanBackendError::from))
                .transpose()?;
            Ok(g.add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type,
                    value: val_id,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?)
        };

    if value.is_null() {
        return add_lit(graph, DataType::Null, None);
    }
    match value {
        ScalarValue::Boolean(v) => add_lit(graph, DataType::Boolean, v.map(Value::Boolean)),
        ScalarValue::Int8(v) => add_lit(graph, DataType::Int8, v.map(Value::Int8)),
        ScalarValue::Int16(v) => add_lit(graph, DataType::Int16, v.map(Value::Int16)),
        ScalarValue::Int32(v) => add_lit(graph, DataType::Int32, v.map(Value::Int32)),
        ScalarValue::Int64(v) => add_lit(graph, DataType::Int64, v.map(Value::Int64)),
        ScalarValue::UInt8(v) => add_lit(graph, DataType::UInt8, v.map(Value::UInt8)),
        ScalarValue::UInt16(v) => add_lit(graph, DataType::UInt16, v.map(Value::UInt16)),
        ScalarValue::UInt32(v) => add_lit(graph, DataType::UInt32, v.map(Value::UInt32)),
        ScalarValue::UInt64(v) => add_lit(graph, DataType::UInt64, v.map(Value::UInt64)),
        ScalarValue::Float32(v) => add_lit(
            graph,
            DataType::Float32,
            v.map(|f| Value::Float32Bits(f.to_bits())),
        ),
        ScalarValue::Float64(v) => add_lit(
            graph,
            DataType::Float64,
            v.map(|f| Value::Float64Bits(f.to_bits())),
        ),
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            let sym = v
                .as_deref()
                .map(|s| graph.intern_symbol(s).map_err(PlanBackendError::from))
                .transpose()?;
            add_lit(graph, DataType::Utf8, sym.map(Value::Utf8))
        }
        ScalarValue::Binary(v)
        | ScalarValue::LargeBinary(v)
        | ScalarValue::BinaryView(v)
        | ScalarValue::FixedSizeBinary(_, v) => {
            add_lit(graph, DataType::Binary, v.clone().map(Value::Binary))
        }
        ScalarValue::Date32(v) => add_lit(graph, DataType::Date32, v.map(Value::Date32)),
        ScalarValue::Date64(v) => add_lit(graph, DataType::Date64, v.map(Value::Date64)),
        ScalarValue::TimestampMicrosecond(v, tz) => {
            let zone = if tz.is_some() {
                TimestampZone::Local
            } else {
                TimestampZone::None
            };
            add_lit(
                graph,
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone,
                },
                v.map(Value::Timestamp),
            )
        }
        ScalarValue::Decimal128(v, precision, scale) => add_lit(
            graph,
            DataType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            v.map(Value::Decimal128),
        ),
        ScalarValue::Struct(struct_arr) => {
            let mut arguments = Vec::with_capacity(struct_arr.num_columns() * 2);
            for (field, col) in struct_arr.fields().iter().zip(struct_arr.columns().iter()) {
                let name_sym = graph
                    .intern_symbol(field.name())
                    .map_err(PlanBackendError::from)?;
                let name_expr = add_lit(graph, DataType::Utf8, Some(Value::Utf8(name_sym)))?;
                arguments.push(CallArgument {
                    name: None,
                    expression: name_expr,
                });
                let elem_scalar = ScalarValue::try_from_array(col.as_ref(), 0)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let elem_expr = scalar_value_to_graph_expr(graph, &elem_scalar)?;
                arguments.push(CallArgument {
                    name: None,
                    expression: elem_expr,
                });
            }
            let fn_sym = graph
                .intern_symbol("named_struct")
                .map_err(PlanBackendError::from)?;
            let site = graph.allocate_site_id().map_err(PlanBackendError::from)?;
            Ok(graph
                .add_expression(Expression::new(
                    ExpressionKind::FunctionCall(sail_plan_core::graph::FunctionCall {
                        site,
                        function: Deferred::Pending(FunctionSyntax {
                            name: vec![fn_sym],
                            inline_id: None,
                            inline_is_aggregate: false,
                            is_distinct: false,
                            is_user_defined: false,
                            is_internal: Some(true),
                            ignore_nulls: None,
                            filter: None,
                            order_by: Vec::new(),
                            capabilities: Deferred::Pending(()),
                        }),
                        arguments,
                        argument_constants: Vec::new(),
                        is_distinct: false,
                        ignore_nulls: None,
                        filter: None,
                        order_by: Vec::new(),
                    }),
                    Origin::none(),
                ))
                .map_err(PlanBackendError::from)?)
        }
        ScalarValue::List(list_arr) => {
            let values = list_arr.value(0);
            let mut arguments = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                let elem_scalar = ScalarValue::try_from_array(values.as_ref(), i)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let elem_expr = scalar_value_to_graph_expr(graph, &elem_scalar)?;
                arguments.push(CallArgument {
                    name: None,
                    expression: elem_expr,
                });
            }
            let fn_sym = graph
                .intern_symbol("array")
                .map_err(PlanBackendError::from)?;
            let site = graph.allocate_site_id().map_err(PlanBackendError::from)?;
            Ok(graph
                .add_expression(Expression::new(
                    ExpressionKind::FunctionCall(sail_plan_core::graph::FunctionCall {
                        site,
                        function: Deferred::Pending(FunctionSyntax {
                            name: vec![fn_sym],
                            inline_id: None,
                            inline_is_aggregate: false,
                            is_distinct: false,
                            is_user_defined: false,
                            is_internal: Some(true),
                            ignore_nulls: None,
                            filter: None,
                            order_by: Vec::new(),
                            capabilities: Deferred::Pending(()),
                        }),
                        arguments,
                        argument_constants: Vec::new(),
                        is_distinct: false,
                        ignore_nulls: None,
                        filter: None,
                        order_by: Vec::new(),
                    }),
                    Origin::none(),
                ))
                .map_err(PlanBackendError::from)?)
        }
        _ => Err(PlanServiceError::Unsupported(format!(
            "unsupported typed default literal: {value:?}"
        ))),
    }
}

/// Converts a `ScalarValue` into a standalone portable `ExpressionFragment`.
pub(crate) fn scalar_value_to_graph_fragment(
    value: &datafusion_common::ScalarValue,
    plan_context: PlanContext,
) -> PlanServiceResult<ExpressionFragment> {
    let mut graph = PlanGraph::from_empty(plan_context, true, Origin::none());
    let expr_id = scalar_value_to_graph_expr(&mut graph, value)?;
    Ok(graph
        .extract_expression_fragment(&[expr_id], None, Vec::new())
        .map_err(PlanBackendError::from)?)
}

fn resolve_target_default_into_graph(
    op: &mut PlanningOperation,
    graph: &mut PlanGraph,
    col: Option<&sail_common_datafusion::catalog::TableColumnStatus>,
) -> PlanServiceResult<ExpressionId> {
    let Some(col) = col else {
        let null_dt = graph
            .add_data_type(DataType::Null)
            .map_err(PlanBackendError::from)?;
        return Ok(graph
            .add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: null_dt,
                    value: None,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?);
    };
    let features =
        sail_common_datafusion::column_features::ColumnFeatures::from_metadata_map(&col.metadata);
    if let Ok(Some(default_val)) = features.current_default_value() {
        return scalar_value_to_graph_expr(graph, &default_val);
    }
    if let Some(default_sql) = &col.default {
        let frontend = op.sql_frontend.clone().ok_or_else(|| {
            PlanServiceError::Unsupported(
                "persisted column DEFAULT expression requires a SqlFrontend".to_string(),
            )
        })?;
        let fragment = frontend
            .translate_sql_expr(default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to parse DEFAULT expression '{default_sql}' for column '{}': {e}",
                    col.name
                ))
            })?;
        let roots = graph
            .import_expression_fragment(&fragment, &[], None)
            .map_err(PlanBackendError::from)?;
        roots.into_iter().next().ok_or_else(|| {
            PlanServiceError::InvalidInput("empty default expression fragment".to_string())
        })
    } else {
        let null_dt = graph
            .add_data_type(DataType::Null)
            .map_err(PlanBackendError::from)?;
        Ok(graph
            .add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: null_dt,
                    value: None,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?)
    }
}

fn map_slot_to_target_column<'a>(
    slot_idx: usize,
    target_columns: &'a [sail_common_datafusion::catalog::TableColumnStatus],
    mode_columns: Option<&[String]>,
    static_partition_cols: &[String],
    case_sensitive: bool,
) -> Option<&'a sail_common_datafusion::catalog::TableColumnStatus> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            sail_common::utils::string::spark_case_insensitive_name_eq(left, right)
        }
    };
    if let Some(columns) = mode_columns {
        let col_name = columns.get(slot_idx)?;
        return target_columns
            .iter()
            .find(|c| names_equal(&c.name, col_name));
    }
    let non_static: Vec<&sail_common_datafusion::catalog::TableColumnStatus> = target_columns
        .iter()
        .filter(|c| {
            !static_partition_cols
                .iter()
                .any(|p| names_equal(&c.name, p))
        })
        .collect();
    non_static.get(slot_idx).copied()
}
