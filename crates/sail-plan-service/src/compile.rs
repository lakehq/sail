// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_plan_backend::arrow::{require_symbol, schema_from_arrow};
use sail_plan_backend::datafusion::compute_plan_output_schema;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    ExecutionLease, FunctionKernels, ReachableResources, build_binding_key,
    parse_leased_function_id,
};
use sail_plan_core::graph::{
    CallArgument, Command, CommandEffects, CommandId, CommandKind, CommandResultContract, DataType,
    Deferred, DynamicExpression, DynamicExpressionRole, DynamicExpressionStatus, ExplainMode,
    Expression, ExpressionFragment, ExpressionId, ExpressionKind, ExpressionScope,
    ExpressionUseContext, FunctionSyntax, Origin, PlanContext, PlanGraph, PlanRoot, RelationId,
    RelationKind, RelationSchema, Schema, SchemaBinding, SymbolTable, TimeUnit, TimestampZone,
    TypedValue, Value,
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
    pub command_analysis_requests: usize,
    pub scan_read_requests: usize,
    pub command_prepare_requests: usize,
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
    pub fn for_mode(mode: ExplainMode) -> Self {
        match mode {
            ExplainMode::Unspecified | ExplainMode::Simple | ExplainMode::Codegen => {
                Self::default()
            }
            ExplainMode::Extended
            | ExplainMode::Cost
            | ExplainMode::Formatted
            | ExplainMode::Analyze => Self {
                capture_input: false,
                capture_analyzed: true,
                record_steps: false,
            },
            ExplainMode::Verbose => Self {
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

/// Schema-only binding input for standalone expression analysis through `analyze_expressions`.
pub struct ExpressionSchemaBinding<'a> {
    pub schema: &'a arrow_schema::Schema,
    pub qualifier: Option<&'a str>,
    pub plan_id: Option<i64>,
}

/// One expression item submitted to `analyze_expressions`.
pub struct ExpressionAnalysisItem<'a> {
    pub fragment: &'a ExpressionFragment,
    pub root_index: usize,
    pub scope: ExpressionScope,
    pub context: ExpressionUseContext,
    pub role: DynamicExpressionRole,
    pub required: bool,
}

/// Analyzed expression batch returned by `analyze_expressions`, preserving the analyzed graph,
/// allocated schema bindings, and per-item outcomes in submission order.
pub struct AnalyzedExpressionBatch {
    pub analyzed: AnalyzedPlan,
    pub command_id: CommandId,
    pub expressions: Vec<(ExpressionId, DynamicExpressionStatus)>,
}

impl AnalyzedExpressionBatch {
    pub fn graph(&self) -> &PlanGraph {
        self.analyzed.graph()
    }

    pub fn schema_binding(&self, index: u32) -> Option<&SchemaBinding> {
        self.analyzed
            .graph()
            .command_schema_binding(self.command_id, index)
    }
}

/// Convenience API for standalone command expression analysis backed by the shared unified
/// scheduler (`ScheduleMode::Analyze`) using schema-only bindings and dynamic expressions
/// directly inside `op`, with no temporary compilation or synthetic scan relations.
pub async fn analyze_expressions(
    op: &mut PlanningOperation,
    bindings: &[ExpressionSchemaBinding<'_>],
    items: &[ExpressionAnalysisItem<'_>],
) -> PlanServiceResult<AnalyzedExpressionBatch> {
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let mut schema_bindings = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let rel_schema = intern_arrow_schema_binding(&mut graph, binding.schema)?;
        let qualifier = binding
            .qualifier
            .map(|q| graph.intern_symbol(q).map_err(PlanBackendError::from))
            .transpose()?;
        schema_bindings.push(SchemaBinding {
            schema: rel_schema,
            qualifier,
            plan_id: binding.plan_id,
        });
    }

    // Import each distinct fragment pointer once when contiguous items share a multi-root fragment,
    // while still preserving per-use dynamic expression slots in submission order.
    let mut dynamic_expressions = Vec::with_capacity(items.len());
    let mut last_ptr: Option<usize> = None;
    let mut last_imported: Vec<ExpressionId> = Vec::new();
    for item in items {
        let ptr = item.fragment as *const ExpressionFragment as usize;
        if last_ptr != Some(ptr) {
            last_imported = graph
                .import_expression_fragment(item.fragment, &[], None)
                .map_err(PlanBackendError::from)?;
            last_ptr = Some(ptr);
        }
        let Some(&expr_id) = last_imported.get(item.root_index) else {
            return Err(PlanServiceError::InvalidInput(format!(
                "missing expression root {} in expression fragment",
                item.root_index
            )));
        };
        let mut ctx = item.context;
        ctx.required = item.required;
        dynamic_expressions.push(DynamicExpression {
            expression: expr_id,
            role: item.role,
            label: None,
            scope: item.scope.clone(),
            context: ctx,
            status: DynamicExpressionStatus::Pending,
        });
    }

    let mut origins = OriginMap::new();
    populate_expression_origins(&mut graph, &mut origins);

    let mut cmd = Command::new(CommandKind::Noop, Origin::none());
    cmd.schema = Deferred::Ready(Schema::new(Vec::new()));
    cmd.result = Deferred::Ready(CommandResultContract::empty());
    cmd.effects = Deferred::Ready(CommandEffects::read_only());
    cmd.executable_inputs = Deferred::Ready(Vec::new());
    cmd.schema_bindings = schema_bindings;
    cmd.dynamic_expressions = dynamic_expressions;

    let cmd_id = graph
        .add_command(cmd)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
    graph
        .set_command_root(cmd_id)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;

    let mut metrics = PlanningMetrics::default();
    let output = Box::pin(drive_schedule_observed(
        op,
        &mut origins,
        ScheduleMode::Analyze,
        graph,
        &mut metrics,
        None,
        None,
    ))
    .await?;
    let analyzed = match output {
        PlanningOutput::Analyzed(analyzed) => analyzed,
        PlanningOutput::Physical(_) => {
            return Err(PlanServiceError::InvalidInput(
                "expected analyzed output from Analyze schedule".to_string(),
            ));
        }
    };
    let PlanRoot::Command(final_cmd_id) = analyzed.graph().root() else {
        return Err(PlanServiceError::InvalidInput(
            "expected command root in analyzed expression batch".to_string(),
        ));
    };
    let command = analyzed.graph().command(final_cmd_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing root command in analyzed expression batch".into())
    })?;
    let expressions = command
        .dynamic_expressions
        .iter()
        .map(|d| (d.expression, d.status))
        .collect();
    Ok(AnalyzedExpressionBatch {
        analyzed,
        command_id: final_cmd_id,
        expressions,
    })
}

pub(crate) fn intern_arrow_schema_binding(
    graph: &mut PlanGraph,
    schema: &arrow_schema::Schema,
) -> PlanServiceResult<RelationSchema> {
    let mut tmp_symbols = SymbolTable::new();
    let mut tmp_types = Vec::new();
    let portable_schema = schema_from_arrow(&mut tmp_symbols, &mut tmp_types, schema)?;
    let mut sym_map = Vec::with_capacity(tmp_symbols.len());
    for i in 0..tmp_symbols.len() {
        let s = tmp_symbols
            .get(sail_plan_core::graph::SymbolId(i as u32))
            .unwrap_or("");
        sym_map.push(graph.intern_symbol(s).map_err(PlanBackendError::from)?);
    }
    let mut type_map = Vec::with_capacity(tmp_types.len());
    for dt in &tmp_types {
        let mapped = remap_portable_data_type(dt, &sym_map, &type_map);
        type_map.push(
            graph
                .add_data_type(mapped)
                .map_err(PlanBackendError::from)?,
        );
    }
    let fields: Vec<sail_plan_core::graph::Field> = portable_schema
        .fields
        .iter()
        .map(|f| remap_portable_field(f, &sym_map, &type_map))
        .collect();
    let attributes = graph
        .allocate_attributes(fields.as_slice())
        .map_err(PlanBackendError::from)?;
    Ok(RelationSchema::new(attributes))
}

fn remap_portable_field(
    field: &sail_plan_core::graph::Field,
    sym_map: &[sail_plan_core::graph::SymbolId],
    type_map: &[sail_plan_core::graph::DataTypeId],
) -> sail_plan_core::graph::Field {
    sail_plan_core::graph::Field {
        name: sym_map[field.name.0 as usize],
        data_type: type_map[field.data_type.0 as usize],
        nullable: field.nullable,
        metadata: sail_plan_core::graph::Metadata {
            entries: field
                .metadata
                .entries
                .iter()
                .map(|e| sail_plan_core::graph::MetadataEntry {
                    key: sym_map[e.key.0 as usize],
                    value: sym_map[e.value.0 as usize],
                })
                .collect(),
        },
    }
}

fn remap_portable_data_type(
    dt: &DataType,
    sym_map: &[sail_plan_core::graph::SymbolId],
    type_map: &[sail_plan_core::graph::DataTypeId],
) -> DataType {
    match dt {
        DataType::Timestamp { unit, zone } => DataType::Timestamp {
            unit: *unit,
            zone: match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => TimestampZone::Named(sym_map[sym.0 as usize]),
            },
        },
        DataType::List { item } => DataType::List {
            item: remap_portable_field(item, sym_map, type_map),
        },
        DataType::LargeList { item } => DataType::LargeList {
            item: remap_portable_field(item, sym_map, type_map),
        },
        DataType::FixedSizeList { item, length } => DataType::FixedSizeList {
            item: remap_portable_field(item, sym_map, type_map),
            length: *length,
        },
        DataType::Struct { fields } => DataType::Struct {
            fields: fields
                .iter()
                .map(|f| remap_portable_field(f, sym_map, type_map))
                .collect(),
        },
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => DataType::Map {
            entry_name: sym_map[entry_name.0 as usize],
            key: remap_portable_field(key, sym_map, type_map),
            value: remap_portable_field(value, sym_map, type_map),
            keys_sorted: *keys_sorted,
        },
        DataType::Union { fields, mode } => DataType::Union {
            fields: fields
                .iter()
                .map(|uf| sail_plan_core::graph::UnionField {
                    tag: uf.tag,
                    field: remap_portable_field(&uf.field, sym_map, type_map),
                })
                .collect(),
            mode: *mode,
        },
        DataType::Dictionary { key, value } => DataType::Dictionary {
            key: type_map[key.0 as usize],
            value: type_map[value.0 as usize],
        },
        other => other.clone(),
    }
}

pub(crate) fn populate_expression_origins(graph: &mut PlanGraph, origins: &mut OriginMap) {
    let expr_count = graph.expressions().len();
    for i in 0..expr_count {
        let expr_id = ExpressionId(i as u32);
        let label = match graph.expression(expr_id).map(|e| &e.kind) {
            Some(ExpressionKind::Column(sail_plan_core::graph::ColumnReference::Unresolved(
                col,
            ))) => {
                let mut parts: Vec<&str> = col
                    .qualifier
                    .iter()
                    .filter_map(|&s| graph.symbols().get(s))
                    .collect();
                if let Some(name) = graph.symbols().get(col.name) {
                    parts.push(name);
                }
                if parts.is_empty() {
                    None
                } else {
                    Some(parts.join("."))
                }
            }
            Some(ExpressionKind::FunctionCall(call)) => match &call.function {
                Deferred::Pending(syntax) => {
                    let parts: Vec<&str> = syntax
                        .name
                        .iter()
                        .filter_map(|&s| graph.symbols().get(s))
                        .collect();
                    if parts.is_empty() {
                        None
                    } else {
                        Some(parts.join("."))
                    }
                }
                Deferred::Ready(_) => None,
            },
            _ => None,
        };
        if let Some(name) = label {
            let origin = origins.record(name, None);
            if let Some(expr) = graph.expression_mut(expr_id) {
                expr.origin = origin;
            }
        }
    }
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

fn render_explain_target_tree(graph: &PlanGraph) -> String {
    match explain_root_mode(graph) {
        Some((_, target)) => crate::explain::format_root_tree(graph, target),
        None => crate::explain::format_graph_tree(graph),
    }
}

/// Generic compilation finalization: collects reachable resources, constructs the execution
/// lease, computes the backend output schema from the completed portable plan, and returns
/// `CompiledPlan`.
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
    let progress = if observer.is_some() {
        start_observable(mode, graph)
    } else {
        start(mode, graph)
    };
    drive_progress_observed(op, origins, progress, metrics, scope_override, observer)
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
                    crate::services::command::analyze(op, request.scope.0, analysis_request)
                        .await?;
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
                    crate::services::command::prepare(op, request.scope.0, prepare_request).await?;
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
