// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::shared_cte::{SharedCteConfig, SharedCteExecution};
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::graph::{ExpressionFragment, Origin, PlanContext, PlanGraph};
use sail_plan_engine::schedule::AnalyzedPlan;
use sail_sql_analyzer::expression::from_ast_expression;
use sail_sql_analyzer::parser::{
    parse_expression, parse_one_statement, parse_replace_on_expression,
};
use sail_sql_analyzer::statement::from_ast_statement;

use crate::compile::{
    CompiledPlan, ExplainObservationOptions, ObservedCompiledPlan, PlanningMetrics,
    analyze_with_origins_and_metrics, compile_graph_with_operation,
    compile_observed_with_operation,
};
use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::execute::{
    BuiltExecutionPlan, analyze_graph_schema_with_origins, build_graph_with_operation,
    execute_graph_with_operation,
};
use crate::explain::{explain_graph_with_operation_and_metrics, format_graph_tree};
use crate::migration::command::translate_explain_mode;
use crate::migration::translate::{
    spec_data_type_to_arrow, translate_expression_into_graph, translate_plan_for_operation,
};
use crate::operation::{CatalogLookupState, PlanningOperation, SqlFrontend};
use crate::services::command::write::has_expression_subquery;

/// Temporary SQL frontend backed by `sail-sql-analyzer` and the Sail spec translator, used
/// strictly for persisted SQL strings in catalog metadata (views, defaults, generated columns,
/// CHECK constraints, and SQL predicates).
#[derive(Debug, Default, Clone, Copy)]
pub struct SpecSqlFrontend;

impl SqlFrontend for SpecSqlFrontend {
    fn translate_sql_query(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<(PlanGraph, OriginMap)> {
        let ast =
            parse_one_statement(sql).map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
        let spec_plan =
            from_ast_statement(ast).map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
        translate_plan_for_operation(&spec_plan, plan_context, catalog_state)
    }

    fn translate_sql_expr(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<ExpressionFragment> {
        let ast =
            parse_expression(sql).map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
        let spec_expr =
            from_ast_expression(ast).map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
        let base_graph = PlanGraph::from_empty(plan_context, true, Origin::none());
        let (graph, _origins, expr_id) = translate_expression_into_graph(
            base_graph,
            OriginMap::new(),
            catalog_state,
            &spec_expr,
            None,
        )?;
        if has_expression_subquery(&graph, expr_id) {
            return Err(PlanServiceError::InvalidInput(
                "Subquery expression is not supported in this context".to_string(),
            ));
        }
        graph
            .extract_expression_fragment(&[expr_id], None, Vec::new())
            .map_err(|e| PlanServiceError::Backend(e.into()))
    }

    fn translate_replace_on_expr(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<ExpressionFragment> {
        let ast = parse_replace_on_expression(sql)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
        let spec_expr =
            from_ast_expression(ast).map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
        let base_graph = PlanGraph::from_empty(plan_context, true, Origin::none());
        let (graph, _origins, expr_id) = translate_expression_into_graph(
            base_graph,
            OriginMap::new(),
            catalog_state,
            &spec_expr,
            None,
        )?;
        if has_expression_subquery(&graph, expr_id) {
            return Err(PlanServiceError::InvalidInput(
                "Subqueries are not supported in REPLACE ON condition".to_string(),
            ));
        }
        graph
            .extract_expression_fragment(&[expr_id], None, Vec::new())
            .map_err(|e| PlanServiceError::Backend(e.into()))
    }
}

/// Creates a `PlanningOperation` with `SpecSqlFrontend` attached for Sail spec adapter calls.
pub fn new_spec_operation(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
) -> PlanningOperation {
    PlanningOperation::new(context, config, kernels).with_sql_frontend(Arc::new(SpecSqlFrontend))
}

/// Runs analysis on a `spec::Plan`, releasing all provisional resources on completion.
pub async fn analyze_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    let mut op = new_spec_operation(context, config, kernels);
    let result = analyze_spec_with_operation(&mut op, plan).await;
    drop(op);
    result
}

/// Runs analysis on a `spec::Plan` inside `op`, translating into `PlanGraph` at the migration
/// boundary and delegating to graph analysis.
pub async fn analyze_spec_with_operation(
    op: &mut PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    ensure_sql_frontend(op);
    let (graph, mut origins) =
        translate_plan_for_operation(plan, op.plan_context(), &mut op.catalog_state)?;
    let mut metrics = PlanningMetrics::default();
    let analyzed = analyze_with_origins_and_metrics(op, &mut origins, graph, &mut metrics).await?;
    Ok((analyzed, origins))
}

/// Runs analysis on a `spec::Plan` and returns its Arrow output schema without executing.
pub async fn analyze_schema(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<Schema>> {
    let mut op = new_spec_operation(context, config, kernels);
    let result = analyze_schema_with_operation(&mut op, plan).await;
    drop(op);
    result
}

/// Runs analysis on a `spec::Plan` and returns its Arrow output schema without executing.
pub async fn analyze_schema_with_operation(
    op: &mut PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<Schema>> {
    ensure_sql_frontend(op);
    let (graph, mut origins) =
        translate_plan_for_operation(plan, op.plan_context(), &mut op.catalog_state)?;
    analyze_graph_schema_with_origins(op, &mut origins, graph).await
}

/// Compiles a `spec::Plan` into a `CompiledPlan`.
pub async fn compile_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    let op = new_spec_operation(context, config, kernels);
    compile_spec_with_operation(op, plan).await
}

/// Compiles a `spec::Plan` and returns both the compiled plan and request metrics.
pub async fn compile_spec_with_metrics(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(CompiledPlan, PlanningMetrics)> {
    let op = new_spec_operation(context, config, kernels);
    let observed = compile_spec_observed_with_operation(
        op,
        plan,
        ExplainObservationOptions::default(),
        format_graph_tree,
    )
    .await?;
    Ok((observed.compiled, observed.metrics))
}

fn plan_context_for_plan(
    op: &PlanningOperation,
    plan: &spec::Plan,
    explicit_explain_mode: Option<&spec::ExplainMode>,
) -> PlanContext {
    let mut plan_context = op.plan_context();
    let is_explain_analyze = matches!(explicit_explain_mode, Some(spec::ExplainMode::Analyze))
        || matches!(
            plan,
            spec::Plan::Command(spec::CommandPlan {
                node: spec::CommandNode::Explain {
                    mode: spec::ExplainMode::Analyze,
                    ..
                },
                ..
            })
        );
    // EXPLAIN ANALYZE collects metrics directly on the driver, bypassing worker stages.
    if is_explain_analyze
        && let Ok(config) = op.context.extension::<SharedCteConfig>()
        && matches!(config.execution(), SharedCteExecution::Workers)
        && matches!(
            op.context.runtime_env().memory_pool.memory_limit(),
            MemoryLimit::Finite(_)
        )
    {
        plan_context.planning.share_deterministic_ctes = false;
    }
    plan_context
}

/// Compiles a `spec::Plan` inside `op`.
pub async fn compile_spec_with_operation(
    mut op: PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    ensure_sql_frontend(&mut op);
    let plan_context = plan_context_for_plan(&op, plan, None);
    let (graph, origins) = translate_plan_for_operation(plan, plan_context, &mut op.catalog_state)?;
    compile_graph_with_operation(op, origins, graph).await
}

/// Compiles a `spec::Plan` inside `op` with optional step observation.
pub async fn compile_spec_observed_with_operation<F>(
    mut op: PlanningOperation,
    plan: &spec::Plan,
    options: ExplainObservationOptions,
    render_graph: F,
) -> PlanServiceResult<ObservedCompiledPlan>
where
    F: FnMut(&PlanGraph) -> String + Send,
{
    ensure_sql_frontend(&mut op);
    let plan_context = plan_context_for_plan(&op, plan, None);
    let (graph, origins) = translate_plan_for_operation(plan, plan_context, &mut op.catalog_state)?;
    compile_observed_with_operation(op, origins, graph, options, render_graph).await
}

/// Explains a `spec::Plan` without executing it.
pub async fn explain_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<String> {
    let op = new_spec_operation(context, config, kernels);
    explain_plan_with_operation(op, plan, mode).await
}

/// Explains a `spec::Plan` and returns both text and external request metrics.
pub async fn explain_plan_with_metrics(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<(String, PlanningMetrics)> {
    let op = new_spec_operation(context, config, kernels);
    explain_plan_with_operation_and_metrics(op, plan, mode).await
}

/// Explains a `spec::Plan` within `op`.
pub async fn explain_plan_with_operation(
    op: PlanningOperation,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<String> {
    Ok(explain_plan_with_operation_and_metrics(op, plan, mode)
        .await?
        .0)
}

/// Explains a `spec::Plan` within `op` and returns both text and external request metrics.
pub async fn explain_plan_with_operation_and_metrics(
    mut op: PlanningOperation,
    plan: &spec::Plan,
    mode: spec::ExplainMode,
) -> PlanServiceResult<(String, PlanningMetrics)> {
    ensure_sql_frontend(&mut op);
    let plan_context = plan_context_for_plan(&op, plan, Some(&mode));
    let (graph, origins) = translate_plan_for_operation(plan, plan_context, &mut op.catalog_state)?;
    explain_graph_with_operation_and_metrics(op, origins, graph, translate_explain_mode(&mode))
        .await
}

/// Compiles and builds an `ExecutionPlan` for a `spec::Plan`.
pub async fn build_physical_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
    Ok(
        build_physical_plan_with_placement(context, config, kernels, plan)
            .await?
            .plan,
    )
}

/// Compiles and builds a `BuiltExecutionPlan` for a `spec::Plan`.
pub async fn build_physical_plan_with_placement(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<BuiltExecutionPlan> {
    let op = new_spec_operation(context, config, kernels);
    build_physical_plan_with_placement_and_operation(op, plan).await
}

/// Compiles and builds an `ExecutionPlan` for a `spec::Plan` inside `op`.
pub async fn build_physical_plan_with_operation(
    op: PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<Arc<dyn ExecutionPlan>> {
    Ok(build_physical_plan_with_placement_and_operation(op, plan)
        .await?
        .plan)
}

/// Compiles and builds a `BuiltExecutionPlan` for a `spec::Plan` inside `op`.
pub async fn build_physical_plan_with_placement_and_operation(
    mut op: PlanningOperation,
    plan: &spec::Plan,
) -> PlanServiceResult<BuiltExecutionPlan> {
    ensure_sql_frontend(&mut op);
    let plan_context = plan_context_for_plan(&op, plan, None);
    let (graph, origins) = translate_plan_for_operation(plan, plan_context, &mut op.catalog_state)?;
    build_graph_with_operation(op, origins, graph).await
}

/// Compiles, builds, and executes a `spec::Plan` through the unified planner.
pub async fn execute_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<SendableRecordBatchStream> {
    let mut op = new_spec_operation(context, config, kernels);
    let plan_context = plan_context_for_plan(&op, plan, None);
    let (graph, origins) = translate_plan_for_operation(plan, plan_context, &mut op.catalog_state)?;
    execute_graph_with_operation(op, origins, graph).await
}

/// Resolves a standalone `spec::DataType` into an Arrow `DataType` using the unified planner
/// type translator.
pub fn resolve_data_type(
    config: &ServicePlanConfig,
    data_type: &spec::DataType,
) -> PlanServiceResult<DataType> {
    let plan_context = config.next_plan_context();
    spec_data_type_to_arrow(data_type, &plan_context)
}

/// Collects deduplicated, percent-encoded input file URIs referenced by `plan`, matching Spark
/// `DataFrame.inputFiles` semantics (including 0-byte listing files and registered partitions).
pub async fn collect_input_files(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Vec<String>> {
    use sail_plan_backend::kernel::{
        build_datafusion_expression_for_schema, build_datafusion_filter_expression,
    };
    use sail_plan_backend::registry::build_binding_key;
    use sail_plan_core::graph::{Deferred, RelationId, RelationKind};

    let mut op = new_spec_operation(context, config, kernels);
    ensure_sql_frontend(&mut op);
    let (graph, origins) =
        translate_plan_for_operation(plan, op.plan_context(), &mut op.catalog_state)?;
    let compiled = compile_graph_with_operation(op, origins, graph).await?;
    let lease = compiled.lease();
    let compiled_graph = compiled.graph();
    let reachable = compiled_graph.reachable_relations();
    let mut listing_scans = Vec::new();
    let mut has_non_listing_scan = false;
    for (idx, is_reachable) in reachable.iter().enumerate() {
        if !*is_reachable {
            continue;
        }
        let Some(rel) = compiled_graph.relation(RelationId(idx as u32)) else {
            continue;
        };
        let RelationKind::Scan(scan) = &rel.kind else {
            continue;
        };
        let (Deferred::Ready(source_id), Deferred::Ready(snapshot_id), Deferred::Ready(read)) =
            (&scan.source, &scan.snapshot, &scan.read)
        else {
            continue;
        };
        let key = build_binding_key(compiled_graph, *source_id, *snapshot_id)?;
        let Some(pinned) = lease.source(&key) else {
            continue;
        };
        let sources = pinned.provider.listing_table_sources();
        let has_listing = sources.iter().any(|s| {
            s.downcast_ref::<sail_data_source::listing::table::ListingTableSource>()
                .is_some()
                || s.downcast_ref::<sail_data_source::listing::RegisteredTableSource>()
                    .is_some()
        });
        if has_listing {
            let filters = read
                .pushed_filters
                .iter()
                .filter_map(|filter| {
                    match build_datafusion_expression_for_schema(
                        compiled_graph,
                        filter.expression,
                        &pinned.arrow_schema,
                        None,
                        compiled.kernels(),
                        lease,
                    ) {
                        Ok(Some(expr)) => Some(Ok(expr)),
                        _ => build_datafusion_filter_expression(
                            compiled_graph,
                            filter.expression,
                            pinned.arrow_schema.as_ref(),
                            None,
                        )
                        .transpose(),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            for src in sources {
                listing_scans.push((src, filters.clone()));
            }
        } else {
            has_non_listing_scan = true;
        }
    }
    let mut files = if !listing_scans.is_empty() {
        sail_data_source::listing::input_files::input_files_from_sources(context, listing_scans)
            .await
            .map_err(sail_plan_backend::error::PlanBackendError::from)?
    } else {
        Vec::new()
    };
    if has_non_listing_scan {
        let built = crate::execute::build(context, &compiled).await?;
        let phys_files =
            sail_data_source::listing::input_files::input_files_from_physical_plan(&built.plan)
                .map_err(sail_plan_backend::error::PlanBackendError::from)?;
        files.extend(phys_files);
        files.sort();
        files.dedup();
    }
    Ok(files)
}

fn ensure_sql_frontend(op: &mut PlanningOperation) {
    if op.sql_frontend.is_none() {
        op.sql_frontend = Some(Arc::new(SpecSqlFrontend));
    }
}
