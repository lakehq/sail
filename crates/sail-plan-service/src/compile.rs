// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::prelude::SessionContext;
use sail_common::spec;
use sail_plan_backend::admission::{AdmittedPlan, build_binding_key};
use sail_plan_backend::registry::{FunctionKernels, ResourceBindingKey, ResourceRegistry};
use sail_plan_core::graph::{Deferred, PlanGraph, RelationId, RelationKind};
use sail_plan_engine::runtime::{Request, RequestPayload, Response, ResponsePayload};
use sail_plan_engine::schedule::{
    AnalyzedPlan, DispatchPlan, PlanningOperation, PlanningOutput, PlanningStep, resume, start,
};

use crate::config::ServicePlanConfig;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::{TranslationAttachments, translate_plan_with_attachments};
use crate::services::{bind_function_request, plan_scan_read_request, resolve_source_request};

/// Result of compiling a query plan through the unified engine and admitting it in the backend.
pub struct CompiledPlan {
    pub admitted: AdmittedPlan,
    pub origins: OriginMap,
}

/// Runs the analysis-only schedule on `plan`, releasing all provisional resources on completion.
pub async fn analyze_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    let plan_context = config.next_plan_context();
    let resolved_plan = resolve_insert_defaults_in_plan(context, config, plan).await?;
    let effective_plan = resolved_plan.as_ref().unwrap_or(plan);
    let (graph, origins, mut attachments) =
        translate_plan_with_attachments(effective_plan, plan_context)?;
    let mut registry = ResourceRegistry::new();
    let output = drive_schedule(
        context,
        config,
        Arc::clone(&kernels),
        &mut attachments,
        &mut registry,
        &origins,
        PlanningOperation::Analyze,
        graph,
    )
    .await?;
    // Release all provisional resources for portable analysis results.
    drop(registry);
    match output {
        PlanningOutput::Analyzed(analyzed) => Ok((analyzed, origins)),
        PlanningOutput::Dispatch(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Runs the full compilation schedule on `plan`, builds an `ExecutionLease` for reachable bindings,
/// and validates the result through `AdmittedPlan::try_new`.
pub async fn compile_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    let plan_context = config.next_plan_context();
    let resolved_plan = resolve_insert_defaults_in_plan(context, config, plan).await?;
    let effective_plan = resolved_plan.as_ref().unwrap_or(plan);
    let (graph, origins, mut attachments) =
        translate_plan_with_attachments(effective_plan, plan_context)?;
    let mut registry = ResourceRegistry::new();
    let output = drive_schedule(
        context,
        config,
        Arc::clone(&kernels),
        &mut attachments,
        &mut registry,
        &origins,
        PlanningOperation::Compile,
        graph,
    )
    .await?;
    let dispatch: DispatchPlan = match output {
        PlanningOutput::Dispatch(dispatch) => dispatch,
        PlanningOutput::Analyzed(_) => {
            return Err(PlanServiceError::InvalidInput(
                "expected dispatch output from Compile schedule".to_string(),
            ));
        }
    };
    let reachable_keys = collect_reachable_source_keys(dispatch.graph())?;
    let lease = registry.into_execution_lease(&reachable_keys)?;
    let admitted = AdmittedPlan::try_new(dispatch.into_graph(), lease, kernels)?;
    Ok(CompiledPlan { admitted, origins })
}

async fn drive_schedule(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    attachments: &mut TranslationAttachments,
    registry: &mut ResourceRegistry,
    origins: &OriginMap,
    operation: PlanningOperation,
    graph: PlanGraph,
) -> PlanServiceResult<PlanningOutput> {
    let mut step = start(operation, graph);
    loop {
        match step {
            PlanningStep::Suspended {
                continuation,
                requests,
                retired_scopes,
            } => {
                for scope in retired_scopes {
                    registry.retire_scope(scope.0);
                }
                let responses = fulfill_requests(
                    context,
                    config,
                    Arc::clone(&kernels),
                    attachments,
                    registry,
                    requests,
                )
                .await?;
                step = resume(continuation, responses);
            }
            PlanningStep::Complete(output) => return Ok(output),
            PlanningStep::Failed(error) => {
                return Err(PlanServiceError::from_plan_error(error, origins));
            }
        }
    }
}

async fn fulfill_requests(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    attachments: &mut TranslationAttachments,
    registry: &mut ResourceRegistry,
    requests: Vec<Request>,
) -> PlanServiceResult<Vec<Response>> {
    let mut responses = Vec::with_capacity(requests.len());
    for request in requests {
        let payload = match &request.payload {
            RequestPayload::ResolveSource(source_request) => {
                let resolved = resolve_source_request(
                    context,
                    config,
                    Arc::clone(&kernels),
                    attachments,
                    registry,
                    request.scope.0,
                    source_request,
                )
                .await?;
                ResponsePayload::SourceResolved(resolved)
            }
            RequestPayload::BindFunction(function_request) => {
                let bound = bind_function_request(
                    context,
                    config,
                    kernels.as_ref(),
                    attachments,
                    function_request,
                )?;
                ResponsePayload::FunctionBound(bound)
            }
            RequestPayload::PlanScanRead(read_request) => {
                let planned = plan_scan_read_request(registry, read_request)?;
                ResponsePayload::ScanReadPlanned(planned)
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

fn collect_reachable_source_keys(
    graph: &PlanGraph,
) -> PlanServiceResult<HashSet<ResourceBindingKey>> {
    graph
        .reachable_relations()
        .into_iter()
        .enumerate()
        .filter_map(|(i, is_reachable)| {
            if !is_reachable {
                return None;
            }
            let relation = graph.relation(RelationId(i as u32))?;
            if let RelationKind::Scan(scan) = &relation.kind
                && let Deferred::Ready(source_id) = scan.source
                && let Deferred::Ready(snapshot_id) = scan.snapshot
            {
                Some(build_binding_key(graph, source_id, snapshot_id).map_err(Into::into))
            } else {
                None
            }
        })
        .collect()
}

/// Resolves `spec::Expr::DefaultColumnValue` inside `INSERT INTO ... VALUES` / `Project` inputs
/// against the target table column defaults before translating into `PlanGraph`.
async fn resolve_insert_defaults_in_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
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
    let target_columns =
        crate::services::lookup_insert_target_columns(context, config, table).await;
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

fn expr_has_default_value(expr: &spec::Expr) -> bool {
    match expr {
        spec::Expr::DefaultColumnValue => true,
        spec::Expr::Alias { expr, .. } | spec::Expr::Cast { expr, .. } => {
            expr_has_default_value(expr)
        }
        _ => false,
    }
}

fn resolve_target_default_expr(
    col: Option<&sail_common_datafusion::catalog::TableColumnStatus>,
) -> PlanServiceResult<spec::Expr> {
    let Some(col) = col else {
        return Ok(spec::Expr::Literal(spec::Literal::Null));
    };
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
