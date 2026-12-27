// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_plan_backend::arrow::require_symbol;
use sail_plan_backend::datafusion::compute_plan_output_schema;
use sail_plan_backend::registry::{
    ExecutionLease, FunctionKernels, ReachableResources, ResourceRegistry, build_binding_key,
    parse_leased_function_id,
};
use sail_plan_core::graph::{
    CommandKind, Deferred, DmlCommand, ExpressionId, ExpressionKind, PlanGraph, PlanRoot,
    RelationId, RelationKind,
};
use sail_plan_engine::runtime::{Request, RequestPayload, Response, ResponsePayload};
use sail_plan_engine::schedule::{
    AnalyzedPlan, PhysicalPlan, PlanningOutput, PlanningProgress, PlanningStep, ScheduleMode,
    advance, resume, start, start_observable,
};

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate_plan_for_operation;
use crate::operation::{EvaluationContext, PlanningOperation};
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
}

/// Prepares a `spec::Plan` once inside `op` (write target qualification, INSERT default
/// substitution, and translation into `PlanGraph`) so both analysis and compilation share one
/// entry path.
async fn prepare_spec_for_operation(
    op: &mut PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    let qualified_plan = qualify_write_target_in_plan(&op.context, &op.eval_context, plan).await;
    let effective_plan = qualified_plan.as_ref().unwrap_or(plan);
    let resolved_plan =
        resolve_insert_defaults_in_plan(&op.context, &op.config, &op.eval_context, effective_plan)
            .await?;
    let effective_plan = resolved_plan.as_ref().unwrap_or(effective_plan);
    translate_plan_for_operation(effective_plan, op.plan_context(), &mut op.catalog_state)
}

/// Finalizes a `Compile` output into a `CompiledPlan` through one shared resource-collection,
/// lease-transfer, and output-schema computation path.
async fn finalize_compiled_plan(
    mut op: PlanningOperation,
    origins: OriginMap,
    output: PlanningOutput,
) -> PlanServiceResult<CompiledPlan> {
    let plan: PhysicalPlan = match output {
        PlanningOutput::Physical(plan) => plan,
        PlanningOutput::Analyzed(_) => {
            return Err(PlanServiceError::InvalidInput(
                "expected physical plan output from Compile schedule".to_string(),
            ));
        }
    };
    if let PlanRoot::Command(command_id) = plan.graph().root()
        && let Some(command) = plan.graph().command(command_id)
        && let CommandKind::Dml(
            DmlCommand::Delete { .. } | DmlCommand::Update { .. } | DmlCommand::Merge { .. },
        ) = &command.kind
    {
        crate::services::dml::finalize_native_dml_builder(&mut op, &plan, command_id).await?;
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
    })
}

/// Runs the analysis-only schedule inside an existing `PlanningOperation`, retaining pinned
/// resources inside `op.registry`.
pub async fn analyze_spec_with_operation(
    op: &mut PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    let (graph, origins) = prepare_spec_for_operation(op, plan).await?;
    let output = drive_schedule(op, &origins, ScheduleMode::Analyze, graph).await?;
    match output {
        PlanningOutput::Analyzed(analyzed) => Ok((analyzed, origins)),
        PlanningOutput::Physical(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Runs the analysis-only schedule on an already-constructed portable `PlanGraph` inside `op`.
pub(crate) async fn analyze_graph_with_operation(
    op: &mut PlanningOperation,
    graph: PlanGraph,
) -> PlanServiceResult<AnalyzedPlan> {
    let mut metrics = PlanningMetrics::default();
    analyze_graph_with_operation_metrics(op, graph, &mut metrics).await
}

/// Runs the analysis-only schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics`.
pub(crate) async fn analyze_graph_with_operation_metrics(
    op: &mut PlanningOperation,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<AnalyzedPlan> {
    let origins = OriginMap::new();
    let output = drive_schedule_observed(
        op,
        &origins,
        ScheduleMode::Analyze,
        false,
        graph,
        metrics,
        &mut |_, _| {},
    )
    .await?;
    match output {
        PlanningOutput::Analyzed(analyzed) => Ok(analyzed),
        PlanningOutput::Physical(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Runs the analysis-only schedule on `plan`, returning the analyzed plan, origin map, and
/// live `ResourceRegistry` containing pinned providers.
pub(crate) async fn analyze_spec_with_registry(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap, ResourceRegistry)> {
    let mut op = PlanningOperation::new(context, config, kernels);
    let (analyzed, origins) = analyze_spec_with_operation(&mut op, plan).await?;
    Ok((analyzed, origins, op.registry))
}

/// Runs the analysis-only schedule on `plan`, releasing all provisional resources on completion.
pub async fn analyze_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    let mut op = PlanningOperation::new(context, config, kernels);
    let result = analyze_spec_with_operation(&mut op, plan).await;
    // Release all provisional resources for portable analysis results.
    drop(op);
    result
}

/// Runs the full compilation schedule inside `op` and builds an `ExecutionLease` for reachable
/// bindings.
pub async fn compile_spec_with_operation(
    op: PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    Ok(compile_spec_observed_with_operation(
        op,
        plan,
        ExplainObservationOptions::default(),
        crate::explain::format_graph_tree,
    )
    .await?
    .compiled)
}

/// Runs the full compilation schedule inside one `PlanningOperation`, optionally capturing
/// read-only intermediate views (`input`, `analyzed`, and per-rule `PlanningStep`s) without
/// duplicating analysis or external host requests.
pub async fn compile_spec_observed_with_operation<F>(
    mut op: PlanningOperation,
    plan: &spec::Plan,
    options: ExplainObservationOptions,
    mut render_graph: F,
) -> PlanServiceResult<ObservedCompiledPlan>
where
    F: FnMut(&PlanGraph) -> String + Send,
{
    let (graph, origins) = prepare_spec_for_operation(&mut op, plan).await?;
    let input_graph = options.capture_input.then(|| render_graph(&graph));
    let observable = options.capture_analyzed || options.record_steps;
    let mut analyzed_graph: Option<String> = None;
    let mut steps: Vec<(PlanningStep, String)> = Vec::new();
    let mut metrics = PlanningMetrics::default();
    let output = drive_schedule_observed(
        &mut op,
        &origins,
        ScheduleMode::Compile,
        observable,
        graph,
        &mut metrics,
        &mut |step, current_graph| {
            if options.capture_analyzed && step.rule == "CheckTypes" {
                analyzed_graph = Some(render_graph(current_graph));
            }
            if options.record_steps {
                steps.push((step.clone(), render_graph(current_graph)));
            }
        },
    )
    .await?;
    let compiled = finalize_compiled_plan(op, origins, output).await?;
    Ok(ObservedCompiledPlan {
        compiled,
        input_graph,
        analyzed_graph,
        steps,
        metrics,
    })
}

/// Runs the full compilation schedule on an already-constructed portable `PlanGraph` inside `op`.
pub(crate) async fn compile_graph_with_operation(
    op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
) -> PlanServiceResult<CompiledPlan> {
    let mut metrics = PlanningMetrics::default();
    compile_graph_with_operation_metrics(op, origins, graph, &mut metrics).await
}

/// Runs the full compilation schedule on an already-constructed portable `PlanGraph` inside `op`,
/// accumulating external request metrics into `metrics`.
pub(crate) async fn compile_graph_with_operation_metrics(
    mut op: PlanningOperation,
    origins: OriginMap,
    graph: PlanGraph,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<CompiledPlan> {
    let output = drive_schedule_observed(
        &mut op,
        &origins,
        ScheduleMode::Compile,
        false,
        graph,
        metrics,
        &mut |_, _| {},
    )
    .await?;
    finalize_compiled_plan(op, origins, output).await
}

/// Runs the full compilation schedule on `plan` and returns both the compiled plan and external
/// request metrics (used by tests comparing traced vs untraced runs).
pub async fn compile_spec_with_metrics(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(CompiledPlan, PlanningMetrics)> {
    let op = PlanningOperation::new(context, config, kernels);
    let observed = compile_spec_observed_with_operation(
        op,
        plan,
        ExplainObservationOptions::default(),
        crate::explain::format_graph_tree,
    )
    .await?;
    Ok((observed.compiled, observed.metrics))
}

/// Runs the full compilation schedule on `plan` and builds an `ExecutionLease` for reachable bindings.
pub async fn compile_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    let op = PlanningOperation::new(context, config, kernels);
    compile_spec_with_operation(op, plan).await
}

fn drive_schedule<'a>(
    op: &'a mut PlanningOperation,
    origins: &'a OriginMap,
    mode: ScheduleMode,
    graph: PlanGraph,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = PlanServiceResult<PlanningOutput>> + Send + 'a>,
> {
    Box::pin(async move {
        let mut metrics = PlanningMetrics::default();
        drive_schedule_observed(
            op,
            origins,
            mode,
            false,
            graph,
            &mut metrics,
            &mut |_, _| {},
        )
        .await
    })
}

fn drive_schedule_observed<'a, F>(
    op: &'a mut PlanningOperation,
    origins: &'a OriginMap,
    mode: ScheduleMode,
    observable: bool,
    graph: PlanGraph,
    metrics: &'a mut PlanningMetrics,
    on_step: &'a mut F,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = PlanServiceResult<PlanningOutput>> + Send + 'a>,
>
where
    F: FnMut(&PlanningStep, &PlanGraph) + Send,
{
    Box::pin(async move {
        let mut progress = if observable {
            start_observable(mode, graph)
        } else {
            start(mode, graph)
        };
        loop {
            match progress {
                PlanningProgress::Advanced { state, step } => {
                    on_step(&step, state.graph());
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
                    let responses = fulfill_requests(op, requests, metrics).await?;
                    progress = resume(state, responses);
                }
                PlanningProgress::Complete(output) => return Ok(output),
                PlanningProgress::Failed(error) => {
                    return Err(PlanServiceError::from_plan_error(error, origins));
                }
            }
        }
    })
}

async fn fulfill_requests(
    op: &mut PlanningOperation,
    requests: Vec<Request>,
    metrics: &mut PlanningMetrics,
) -> PlanServiceResult<Vec<Response>> {
    // Validate native DML targets and policy before resolving target/source scan relations in the
    // same batch so invalid DML targets (e.g., views or disallowed store assignment policy) report
    // their expected diagnostics immediately.
    let mut order: Vec<usize> = (0..requests.len()).collect();
    order.sort_by_key(|&idx| {
        !matches!(
            &requests[idx].payload,
            RequestPayload::ResolveSource(req)
                if matches!(req.syntax, sail_plan_engine::runtime::SourceLookupSyntax::DmlCommand { .. })
        )
    });
    let mut ordered_responses: Vec<Option<Response>> = (0..requests.len()).map(|_| None).collect();
    for idx in order {
        let request = &requests[idx];
        let payload = match &request.payload {
            RequestPayload::ResolveSource(source_request) => {
                metrics.source_requests += 1;
                let resolved = resolve_source_request(
                    &op.context,
                    &op.config,
                    &op.eval_context,
                    Arc::clone(&op.kernels),
                    &mut op.catalog_state,
                    &mut op.registry,
                    request.scope.0,
                    source_request,
                )
                .await?;
                ResponsePayload::SourceResolved(resolved)
            }
            RequestPayload::DiscoverFunction(discover_request) => {
                metrics.discovery_requests += 1;
                let capabilities = discover_function_request(
                    &op.context,
                    op.kernels.as_ref(),
                    &mut op.catalog_state,
                    discover_request,
                )?;
                ResponsePayload::FunctionDiscovered(capabilities)
            }
            RequestPayload::ResolvePivot(pivot_request) => {
                metrics.pivot_requests += 1;
                let resolved = resolve_pivot_request(op, pivot_request, metrics).await?;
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
                )?;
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
    let scoped_dml_placeholders: (Option<RelationId>, Option<RelationId>) =
        if let PlanRoot::Command(cmd_id) = graph.root()
            && let Some(command) = graph.command(cmd_id)
            && let CommandKind::Dml(DmlCommand::ScopedExpressions { target, source, .. }) =
                &command.kind
        {
            (Some(*target), *source)
        } else {
            (None, None)
        };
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
                if scoped_dml_placeholders.0 != Some(rel_id)
                    && scoped_dml_placeholders.1 != Some(rel_id)
                {
                    let binding_id = require_symbol(graph.symbols(), local.binding_id)?;
                    reachable.local_relations.insert(binding_id);
                }
            }
            RelationKind::Extension(ext) => {
                reachable.site_builders.insert(ext.site.0);
            }
            _ => {}
        }
    }
    if let PlanRoot::Command(command_id) = graph.root()
        && let Some(command) = graph.command(command_id)
    {
        match &command.kind {
            CommandKind::Action { site, .. } => {
                reachable.site_builders.insert(site.0);
            }
            CommandKind::Dml(
                DmlCommand::Delete { site, .. }
                | DmlCommand::Update { site, .. }
                | DmlCommand::Merge { site, .. },
            ) => {
                reachable.site_builders.insert(site.0);
            }
            _ => {}
        }
    }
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
    Ok(reachable)
}

/// Resolves the target table name of `saveAsTable` writes against the session catalog and
/// database captured in `eval_context`, before source resolution can trigger mid-statement
/// database changes.
async fn qualify_write_target_in_plan(
    context: &SessionContext,
    eval_context: &EvaluationContext,
    plan: &spec::Plan,
) -> Option<spec::Plan> {
    let spec::Plan::Command(cmd) = plan else {
        return None;
    };
    let spec::CommandNode::Write(write) = &cmd.node else {
        return None;
    };
    let spec::SaveType::Table {
        table,
        save_method: spec::TableSaveMethod::SaveAsTable,
    } = &write.save_type
    else {
        return None;
    };
    let manager = sail_common_datafusion::extension::SessionExtensionAccessor::extension::<
        sail_catalog::manager::CatalogManager,
    >(context)
    .ok()?;
    let is_path_table = manager
        .delta_table_path(table.parts())
        .await
        .ok()
        .flatten()
        .is_some()
        || (table.parts().len() == 2
            && sail_common_datafusion::extension::SessionExtensionAccessor::extension::<
                sail_common_datafusion::datasource::DataSourceRegistry,
            >(context)
            .ok()
            .and_then(|reg| {
                reg.get_lake_source(&table.parts()[0].as_ref().to_ascii_lowercase())
                    .ok()
            })
            .is_some());
    if is_path_table {
        return None;
    }
    let parts: Vec<String> = table.clone().into();
    let fqn = eval_context
        .qualify_object_name(&parts)
        .or_else(|| manager.resolve_fully_qualified_object_name(&parts).ok())?;
    let mut cloned = plan.clone();
    if let spec::Plan::Command(ref mut cloned_cmd) = cloned
        && let spec::CommandNode::Write(ref mut cloned_write) = cloned_cmd.node
        && let spec::SaveType::Table { ref mut table, .. } = cloned_write.save_type
    {
        *table = spec::ObjectName::from(fqn);
    }
    Some(cloned)
}

/// Resolves `spec::Expr::DefaultColumnValue` inside `INSERT INTO ... VALUES` / `Project` inputs
/// against the target table column defaults using the operation snapshot before translation.
async fn resolve_insert_defaults_in_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    eval_context: &EvaluationContext,
    plan: &spec::Plan,
) -> PlanServiceResult<Option<spec::Plan>> {
    let spec::Plan::Command(cmd) = plan else {
        return Ok(None);
    };
    let spec::CommandNode::InsertInto {
        input,
        table,
        mode,
        partition,
        ..
    } = &cmd.node
    else {
        return Ok(None);
    };
    if !query_plan_has_default_value(input) {
        return Ok(None);
    }
    let parts: Vec<String> = table
        .parts()
        .iter()
        .map(|p| p.as_ref().to_string())
        .collect();
    let qualified_table = eval_context
        .qualify_object_name(&parts)
        .map(spec::ObjectName::from)
        .unwrap_or_else(|| table.clone());
    let target_columns =
        crate::services::lookup_insert_target_columns(context, config, &qualified_table).await;
    let mut cloned = plan.clone();
    if let spec::Plan::Command(ref mut cloned_cmd) = cloned
        && let spec::CommandNode::InsertInto { ref mut input, .. } = cloned_cmd.node
    {
        replace_defaults_in_query_plan(
            input,
            &target_columns,
            mode,
            partition,
            config.case_sensitive,
        )?;
    }
    Ok(Some(cloned))
}

fn query_plan_has_default_value(plan: &spec::QueryPlan) -> bool {
    match &plan.node {
        spec::QueryNode::Values(rows) => rows
            .iter()
            .any(|row| row.iter().any(expr_has_default_value)),
        spec::QueryNode::Project { input, expressions } => {
            expressions.iter().any(expr_has_default_value)
                || input.as_deref().is_some_and(query_plan_has_default_value)
        }
        spec::QueryNode::SubqueryAlias { input, .. }
        | spec::QueryNode::Limit { input, .. }
        | spec::QueryNode::Sort { input, .. }
        | spec::QueryNode::Filter { input, .. } => query_plan_has_default_value(input),
        spec::QueryNode::SetOperation(op) => {
            query_plan_has_default_value(&op.left) || query_plan_has_default_value(&op.right)
        }
        _ => false,
    }
}

fn expr_is_standalone_default(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::DefaultColumnValue => true,
        spec::Expr::Alias { expr, .. } | spec::Expr::Cast { expr, .. } => {
            expr_is_standalone_default(expr)
        }
        _ => false,
    }
}

fn expr_has_default_value(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::DefaultColumnValue => true,
        spec::Expr::Alias { expr, .. }
        | spec::Expr::Cast { expr, .. }
        | spec::Expr::IsNull(expr)
        | spec::Expr::IsNotNull(expr)
        | spec::Expr::IsTrue(expr)
        | spec::Expr::IsNotTrue(expr)
        | spec::Expr::IsFalse(expr)
        | spec::Expr::IsNotFalse(expr)
        | spec::Expr::IsUnknown(expr)
        | spec::Expr::IsNotUnknown(expr) => expr_has_default_value(expr),
        spec::Expr::UnresolvedFunction(f) => f.arguments.iter().any(expr_has_default_value),
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            expr_has_default_value(child) || expr_has_default_value(extraction)
        }
        spec::Expr::InList { expr, list, .. } => {
            expr_has_default_value(expr) || list.iter().any(expr_has_default_value)
        }
        spec::Expr::Between {
            expr, low, high, ..
        } => {
            expr_has_default_value(expr)
                || expr_has_default_value(low)
                || expr_has_default_value(high)
        }
        spec::Expr::IsDistinctFrom { left, right }
        | spec::Expr::IsNotDistinctFrom { left, right } => {
            expr_has_default_value(left) || expr_has_default_value(right)
        }
        spec::Expr::LambdaFunction { function, .. } => expr_has_default_value(function),
        _ => false,
    }
}

pub(crate) fn scalar_value_to_spec_expr(
    value: &datafusion_common::ScalarValue,
) -> PlanServiceResult<spec::Expr> {
    use datafusion::arrow::array::Array;
    use datafusion_common::ScalarValue;

    if value.is_null() {
        return Ok(spec::Expr::Literal(spec::Literal::Null));
    }
    match value {
        ScalarValue::Boolean(v) => Ok(spec::Expr::Literal(spec::Literal::Boolean { value: *v })),
        ScalarValue::Int8(v) => Ok(spec::Expr::Literal(spec::Literal::Int8 { value: *v })),
        ScalarValue::Int16(v) => Ok(spec::Expr::Literal(spec::Literal::Int16 { value: *v })),
        ScalarValue::Int32(v) => Ok(spec::Expr::Literal(spec::Literal::Int32 { value: *v })),
        ScalarValue::Int64(v) => Ok(spec::Expr::Literal(spec::Literal::Int64 { value: *v })),
        ScalarValue::UInt8(v) => Ok(spec::Expr::Literal(spec::Literal::UInt8 { value: *v })),
        ScalarValue::UInt16(v) => Ok(spec::Expr::Literal(spec::Literal::UInt16 { value: *v })),
        ScalarValue::UInt32(v) => Ok(spec::Expr::Literal(spec::Literal::UInt32 { value: *v })),
        ScalarValue::UInt64(v) => Ok(spec::Expr::Literal(spec::Literal::UInt64 { value: *v })),
        ScalarValue::Float32(v) => Ok(spec::Expr::Literal(spec::Literal::Float32 { value: *v })),
        ScalarValue::Float64(v) => Ok(spec::Expr::Literal(spec::Literal::Float64 { value: *v })),
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Ok(spec::Expr::Literal(spec::Literal::Utf8 {
                value: v.clone(),
            }))
        }
        ScalarValue::Binary(v)
        | ScalarValue::LargeBinary(v)
        | ScalarValue::BinaryView(v)
        | ScalarValue::FixedSizeBinary(_, v) => Ok(spec::Expr::Literal(spec::Literal::Binary {
            value: v.clone(),
        })),
        ScalarValue::Date32(v) => Ok(spec::Expr::Literal(spec::Literal::Date32 { days: *v })),
        ScalarValue::Date64(v) => Ok(spec::Expr::Literal(spec::Literal::Date64 {
            milliseconds: *v,
        })),
        ScalarValue::TimestampMicrosecond(v, tz) => {
            Ok(spec::Expr::Literal(spec::Literal::TimestampMicrosecond {
                microseconds: *v,
                timestamp_type: if tz.is_some() {
                    spec::TimestampType::WithLocalTimeZone
                } else {
                    spec::TimestampType::WithoutTimeZone
                },
            }))
        }
        ScalarValue::Decimal128(v, precision, scale) => {
            Ok(spec::Expr::Literal(spec::Literal::Decimal128 {
                precision: *precision,
                scale: *scale,
                value: *v,
            }))
        }
        ScalarValue::Struct(struct_arr) => {
            let mut arguments = Vec::with_capacity(struct_arr.num_columns() * 2);
            for (field, col) in struct_arr.fields().iter().zip(struct_arr.columns().iter()) {
                arguments.push(spec::Expr::Literal(spec::Literal::Utf8 {
                    value: Some(field.name().clone()),
                }));
                let elem_scalar = ScalarValue::try_from_array(col.as_ref(), 0)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                arguments.push(scalar_value_to_spec_expr(&elem_scalar)?);
            }
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("named_struct"),
                arguments,
                named_arguments: Vec::new(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        ScalarValue::List(list_arr) => {
            let values = list_arr.value(0);
            let mut arguments = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                let elem_scalar = ScalarValue::try_from_array(values.as_ref(), i)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                arguments.push(scalar_value_to_spec_expr(&elem_scalar)?);
            }
            Ok(spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("array"),
                arguments,
                named_arguments: Vec::new(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            }))
        }
        _ => Err(PlanServiceError::Unsupported(format!(
            "unsupported typed default literal: {value:?}"
        ))),
    }
}

fn resolve_target_default_expr(
    col: Option<&sail_common_datafusion::catalog::TableColumnStatus>,
) -> PlanServiceResult<spec::Expr> {
    let Some(col) = col else {
        return Ok(spec::Expr::Literal(spec::Literal::Null));
    };
    let features =
        sail_common_datafusion::column_features::ColumnFeatures::from_metadata_map(&col.metadata);
    if let Ok(Some(default_val)) = features.current_default_value() {
        return scalar_value_to_spec_expr(&default_val);
    }
    if let Some(default_sql) = &col.default {
        let ast = sail_sql_analyzer::parser::parse_expression(default_sql).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to parse DEFAULT expression '{default_sql}' for column '{}': {e}",
                col.name
            ))
        })?;
        let expr = sail_sql_analyzer::expression::from_ast_expression(ast).map_err(|e| {
            PlanServiceError::InvalidInput(format!(
                "failed to analyze DEFAULT expression '{default_sql}' for column '{}': {e}",
                col.name
            ))
        })?;
        Ok(expr)
    } else {
        Ok(spec::Expr::Literal(spec::Literal::Null))
    }
}

fn map_slot_to_target_column<'a>(
    slot_idx: usize,
    target_columns: &'a [sail_common_datafusion::catalog::TableColumnStatus],
    mode: &spec::InsertMode,
    partition: &[(spec::Identifier, Option<spec::Expr>)],
    case_sensitive: bool,
) -> Option<&'a sail_common_datafusion::catalog::TableColumnStatus> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            sail_common::utils::string::spark_case_insensitive_name_eq(left, right)
        }
    };
    match mode {
        spec::InsertMode::InsertByColumns { columns, .. } => {
            let col_name = columns.get(slot_idx)?;
            target_columns
                .iter()
                .find(|c| names_equal(&c.name, col_name.as_ref()))
        }
        _ => {
            let non_static: Vec<&sail_common_datafusion::catalog::TableColumnStatus> =
                target_columns
                    .iter()
                    .filter(|c| {
                        !partition
                            .iter()
                            .any(|(p, v)| v.is_some() && names_equal(&c.name, p.as_ref()))
                    })
                    .collect();
            non_static.get(slot_idx).copied()
        }
    }
}

fn replace_defaults_in_query_plan(
    plan: &mut spec::QueryPlan,
    target_columns: &[sail_common_datafusion::catalog::TableColumnStatus],
    mode: &spec::InsertMode,
    partition: &[(spec::Identifier, Option<spec::Expr>)],
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    match &mut plan.node {
        spec::QueryNode::Values(rows) => {
            for row in rows.iter_mut() {
                for (slot_idx, expr) in row.iter_mut().enumerate() {
                    if expr_has_default_value(expr) {
                        if !expr_is_standalone_default(expr) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT must be a standalone INSERT value".to_string(),
                            ));
                        }
                        let target = map_slot_to_target_column(
                            slot_idx,
                            target_columns,
                            mode,
                            partition,
                            case_sensitive,
                        );
                        *expr = resolve_target_default_expr(target)?;
                    }
                }
            }
        }
        spec::QueryNode::Project { input, expressions } => {
            for (slot_idx, expr) in expressions.iter_mut().enumerate() {
                if expr_has_default_value(expr) {
                    if !expr_is_standalone_default(expr) {
                        return Err(PlanServiceError::InvalidInput(
                            "DEFAULT must be a standalone INSERT value".to_string(),
                        ));
                    }
                    let target = map_slot_to_target_column(
                        slot_idx,
                        target_columns,
                        mode,
                        partition,
                        case_sensitive,
                    );
                    let replacement = resolve_target_default_expr(target)?;
                    replace_default_in_expr(expr, replacement);
                }
            }
            if let Some(child) = input.as_deref_mut() {
                replace_defaults_in_query_plan(
                    child,
                    target_columns,
                    mode,
                    partition,
                    case_sensitive,
                )?;
            }
        }
        spec::QueryNode::SubqueryAlias { input, .. }
        | spec::QueryNode::Limit { input, .. }
        | spec::QueryNode::Sort { input, .. }
        | spec::QueryNode::Filter { input, .. } => {
            replace_defaults_in_query_plan(input, target_columns, mode, partition, case_sensitive)?;
        }
        spec::QueryNode::SetOperation(op) => {
            replace_defaults_in_query_plan(
                &mut op.left,
                target_columns,
                mode,
                partition,
                case_sensitive,
            )?;
            replace_defaults_in_query_plan(
                &mut op.right,
                target_columns,
                mode,
                partition,
                case_sensitive,
            )?;
        }
        _ => {}
    }
    Ok(())
}

fn replace_default_in_expr(expr: &mut spec::Expr, replacement: spec::Expr) {
    match expr {
        spec::Expr::DefaultColumnValue => *expr = replacement,
        spec::Expr::Alias { expr: inner, .. } | spec::Expr::Cast { expr: inner, .. } => {
            replace_default_in_expr(inner, replacement);
        }
        _ => {}
    }
}
