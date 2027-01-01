// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::pin::Pin;

use sail_plan_backend::arrow::require_symbol;
use sail_plan_backend::datafusion::compute_plan_output_schema;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    ReachableResources, build_binding_key, parse_leased_function_id,
};
use sail_plan_core::error::PlanError;
use sail_plan_core::graph::{
    CommandId, CommandKind, Deferred, DynamicExpressionStatus, ExplainMode, ExpressionId,
    ExpressionKind, Origin, PlanGraph, PlanRoot, RelationId, RelationKind,
};
use sail_plan_engine::runtime::{Request, RequestPayload, Response, ResponsePayload, ScopeId};
use sail_plan_engine::schedule::{
    AnalyzedPlan, PhysicalPlan, PlanningOutput, PlanningProgress, PlanningStep, ScheduleMode,
    advance, resume, start, start_from_analyzed, start_from_analyzed_observable, start_observable,
};

use crate::compile::{
    CompiledPlan, ExplainObservationOptions, ExplainObservations, ObservedCompiledPlan,
    PlanningMetrics,
};
use crate::diagnostics::{OriginMap, StructuredDiagnostic};
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::explain::{format_graph_tree, format_root_tree};
use crate::operation::PlanningOperation;
use crate::services::command::{
    analyze as analyze_command_request, prepare as prepare_command_request,
};
use crate::services::{
    bind_function_request, discover_function_request, plan_scan_read_request,
    resolve_pivot_request, resolve_source_request,
};

pub(crate) type StepObserver<'a, 'b> = &'a mut (dyn FnMut(&PlanningStep, &PlanGraph) + Send + 'b);

/// Convenience entry point compiling a portable `PlanGraph` end-to-end inside `op` through the
/// single unified schedule.
pub async fn compile(op: PlanningOperation, graph: PlanGraph) -> PlanServiceResult<CompiledPlan> {
    compile_graph_with_operation(op, OriginMap::new(), graph).await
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
/// accumulating external request metrics into `metrics`.
pub async fn compile_graph_with_operation_metrics(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<CompiledPlan> {
    compile_graph_with_operation_observed(op, origins, graph, metrics, None, None).await
}

/// Runs the full compilation schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics` and optionally forwarding child steps to
/// `observer` tagged with `scope_override`.
pub(crate) async fn compile_graph_with_operation_observed(
    mut op: PlanningOperation,
    mut origins: OriginMap,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
    scope_override: Option<ScopeId>,
    observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<CompiledPlan> {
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

/// Runs the analysis-only schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics` and optionally forwarding child steps to
/// `observer` tagged with `scope_override`.
pub(crate) async fn analyze_graph_with_operation_observed(
    op: &mut PlanningOperation,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
    scope_override: Option<ScopeId>,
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

/// Collects host resources reachable from the executable roots, planned executable input slots,
/// active command sites, and active expression implementations of `graph`.
pub fn collect_reachable_resources(graph: &PlanGraph) -> PlanServiceResult<ReachableResources> {
    let mut reachable = ReachableResources::default();
    let mut rel_visited = vec![false; graph.relations().len()];
    let mut cmd_visited = vec![false; graph.commands().len()];
    let mut expr_visited = vec![false; graph.expressions().len()];
    let mut rel_stack: Vec<RelationId> = Vec::new();
    let mut cmd_stack: Vec<CommandId> = Vec::new();
    let mut expr_stack: Vec<ExpressionId> = Vec::new();

    match graph.root() {
        PlanRoot::Relation(rel_id) => rel_stack.push(rel_id),
        PlanRoot::Command(cmd_id) => cmd_stack.push(cmd_id),
    }

    while !cmd_stack.is_empty() || !rel_stack.is_empty() || !expr_stack.is_empty() {
        while let Some(cmd_id) = cmd_stack.pop() {
            let idx = cmd_id.0 as usize;
            if idx >= cmd_visited.len() || cmd_visited[idx] {
                continue;
            }
            cmd_visited[idx] = true;
            let Some(command) = graph.command(cmd_id) else {
                continue;
            };
            if let CommandKind::Explain(explain) = &command.kind {
                match explain.target {
                    PlanRoot::Relation(rel_id) => rel_stack.push(rel_id),
                    PlanRoot::Command(inner_id) => cmd_stack.push(inner_id),
                }
                continue;
            }
            if command.skipped {
                continue;
            }
            if let Some(site) = command.site() {
                reachable.site_builders.insert(site.0);
            }
            command.push_executable_relations(&mut rel_stack);
            command.kind.push_all_expressions(&mut expr_stack);
            for dyn_expr in &command.dynamic_expressions {
                if !matches!(dyn_expr.status, DynamicExpressionStatus::Failed) {
                    expr_stack.push(dyn_expr.expression);
                }
            }
        }

        while let Some(rel_id) = rel_stack.pop() {
            let idx = rel_id.0 as usize;
            if idx >= rel_visited.len() || rel_visited[idx] {
                continue;
            }
            rel_visited[idx] = true;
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
            relation.kind.push_inputs(&mut rel_stack);
            relation.kind.push_root_expressions(&mut expr_stack);
        }

        while let Some(expr_id) = expr_stack.pop() {
            let idx = expr_id.0 as usize;
            if idx >= expr_visited.len() || expr_visited[idx] {
                continue;
            }
            expr_visited[idx] = true;
            let Some(expression) = graph.expression(expr_id) else {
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
            expression.push_children(&mut expr_stack);
            expression.push_subquery_relations(&mut rel_stack);
        }
    }

    Ok(reachable)
}

pub(crate) fn explain_root_mode(graph: &PlanGraph) -> Option<(ExplainMode, PlanRoot)> {
    let PlanRoot::Command(cmd_id) = graph.root() else {
        return None;
    };
    let command = graph.command(cmd_id)?;
    let CommandKind::Explain(explain) = &command.kind else {
        return None;
    };
    Some((explain.mode, explain.target))
}

pub(crate) fn drive_schedule_observed<'a, 'b>(
    op: &'a mut PlanningOperation,
    origins: &'a mut OriginMap,
    mode: ScheduleMode,
    graph: PlanGraph,
    metrics: &'a mut PlanningMetrics,
    scope_override: Option<ScopeId>,
    observer: Option<StepObserver<'a, 'b>>,
) -> Pin<Box<dyn Future<Output = PlanServiceResult<PlanningOutput>> + Send + 'a>> {
    if op.catalog_state.creating_persistent_view().is_none()
        && let PlanRoot::Command(cmd_id) = graph.root()
        && let Some(cmd) = graph.command(cmd_id)
        && let CommandKind::Catalog(sail_plan_core::graph::CatalogCommand::CreateView(c)) =
            &cmd.kind
    {
        let raw_parts: Vec<String> = c
            .view
            .parts()
            .iter()
            .filter_map(|s| graph.symbols().get(*s).map(ToString::to_string))
            .collect();
        let qualified = op
            .eval_context
            .qualify_object_name(&raw_parts)
            .unwrap_or(raw_parts);
        let view_name = qualified.join(".");
        if crate::services::command::catalog::view::relation_contains_with_relations(
            &graph, c.input,
        ) {
            return Box::pin(async move {
                Err(PlanServiceError::DataFusion(
                    datafusion_common::DataFusionError::Plan(format!(
                        "Cannot create view {view_name} that references a temporary relation parameter"
                    )),
                ))
            });
        }
        op.catalog_state
            .set_creating_persistent_view(Some(view_name));
    }
    let progress = if observer.is_some() {
        start_observable(mode, graph)
    } else {
        start(mode, graph)
    };
    drive_progress_observed(op, origins, progress, metrics, scope_override, observer)
}

fn render_explain_target_tree(graph: &PlanGraph) -> String {
    match explain_root_mode(graph) {
        Some((_, target)) => format_root_tree(graph, target),
        None => format_graph_tree(graph),
    }
}

async fn finalize_compiled_plan(
    op: PlanningOperation,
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

fn drive_progress_observed<'a, 'b>(
    op: &'a mut PlanningOperation,
    origins: &'a mut OriginMap,
    mut progress: PlanningProgress,
    metrics: &'a mut PlanningMetrics,
    scope_override: Option<ScopeId>,
    mut observer: Option<StepObserver<'a, 'b>>,
) -> Pin<Box<dyn Future<Output = PlanServiceResult<PlanningOutput>> + Send + 'a>> {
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

async fn fulfill_requests(
    op: &mut PlanningOperation,
    origins: &mut OriginMap,
    requests: Vec<Request>,
    metrics: &mut PlanningMetrics,
    active_rule: Option<&str>,
    mut observer: Option<StepObserver<'_, '_>>,
) -> PlanServiceResult<Vec<Response>> {
    let mut responses = Vec::with_capacity(requests.len());
    for request in &requests {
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
            RequestPayload::AnalyzeCommand(analysis_request) => {
                metrics.command_analysis_requests += 1;
                let analyzed =
                    analyze_command_request(op, request.scope.0, analysis_request).await?;
                ResponsePayload::CommandAnalyzed(analyzed)
            }
            RequestPayload::PlanScanRead(read_request) => {
                metrics.scan_read_requests += 1;
                let planned =
                    plan_scan_read_request(&op.registry, op.kernels.as_ref(), read_request)?;
                ResponsePayload::ScanReadPlanned(planned)
            }
            RequestPayload::PrepareCommand(prepare_request) => {
                metrics.command_prepare_requests += 1;
                let prepared =
                    prepare_command_request(op, request.scope.0, prepare_request).await?;
                ResponsePayload::CommandPrepared(prepared)
            }
        };
        responses.push(Response {
            id: request.id,
            operation_id: request.operation_id,
            scope: request.scope,
            kind: request.kind,
            payload,
        });
    }
    Ok(responses)
}

fn enrich_function_service_error(
    err: PlanServiceError,
    origin: Origin,
    name: &[String],
    arg_types: Vec<String>,
    origins: &OriginMap,
    active_rule: Option<&str>,
) -> PlanServiceError {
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
