// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::execution::FunctionRegistry;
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

/// Runs the analysis-only schedule on `plan`, returning the analyzed plan, origin map, and
/// live `ResourceRegistry` containing pinned providers.
pub(crate) async fn analyze_spec_with_registry(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap, ResourceRegistry)> {
    let plan_context = config.next_plan_context();
    let qualified_plan = qualify_write_target_in_plan(context, plan).await;
    let effective_plan = qualified_plan.as_ref().unwrap_or(plan);
    let resolved_plan = resolve_insert_defaults_in_plan(context, config, effective_plan).await?;
    let effective_plan = resolved_plan.as_ref().unwrap_or(effective_plan);
    let resolved_pivots =
        resolve_dynamic_pivots_in_plan(context, config, Arc::clone(&kernels), effective_plan)
            .await?;
    let effective_plan = resolved_pivots.as_ref().unwrap_or(effective_plan);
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
    match output {
        PlanningOutput::Analyzed(analyzed) => Ok((analyzed, origins, registry)),
        PlanningOutput::Dispatch(_) => Err(PlanServiceError::InvalidInput(
            "expected analyzed output from Analyze schedule".to_string(),
        )),
    }
}

/// Runs the analysis-only schedule on `plan`, releasing all provisional resources on completion.
pub async fn analyze_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<(AnalyzedPlan, OriginMap)> {
    let (analyzed, origins, registry) =
        analyze_spec_with_registry(context, config, kernels, plan).await?;
    // Release all provisional resources for portable analysis results.
    drop(registry);
    Ok((analyzed, origins))
}

/// Runs the full compilation schedule on `plan`, builds an `ExecutionLease` for reachable bindings,
/// and validates the result through `AdmittedPlan::try_new`.
pub async fn compile_spec(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<CompiledPlan> {
    let mut pinned_config = config.clone();
    if pinned_config.operation_timestamp_microseconds.is_none() {
        let micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as i64;
        pinned_config.operation_timestamp_microseconds = Some(micros);
    }
    let config = &pinned_config;
    let plan_context = config.next_plan_context();
    let qualified_plan = qualify_write_target_in_plan(context, plan).await;
    let effective_plan = qualified_plan.as_ref().unwrap_or(plan);
    let resolved_plan = resolve_insert_defaults_in_plan(context, config, effective_plan).await?;
    let effective_plan = resolved_plan.as_ref().unwrap_or(effective_plan);
    let resolved_pivots =
        resolve_dynamic_pivots_in_plan(context, config, Arc::clone(&kernels), effective_plan)
            .await?;
    let effective_plan = resolved_pivots.as_ref().unwrap_or(effective_plan);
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
                let planned = plan_scan_read_request(registry, kernels.as_ref(), read_request)?;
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

/// Resolves the target table name of `saveAsTable` writes against the session catalog and
/// database active at statement start, before source resolution can trigger mid-statement
/// database changes.
async fn qualify_write_target_in_plan(
    context: &SessionContext,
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
    let fqn = manager.resolve_fully_qualified_object_name(&parts).ok()?;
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

/// Evaluates distinct pivot values for `spec::QueryNode::Pivot` nodes that omitted explicit
/// `values` (e.g. `df.groupBy("g").pivot("p").sum("v")`), mirroring Spark `collectPivotValues`.
async fn resolve_dynamic_pivots_in_plan(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    plan: &spec::Plan,
) -> PlanServiceResult<Option<spec::Plan>> {
    if !plan_has_dynamic_pivot(plan) {
        return Ok(None);
    }
    let mut cloned = plan.clone();
    match &mut cloned {
        spec::Plan::Query(q) => {
            Box::pin(resolve_dynamic_pivots_in_query(context, config, kernels, q)).await?;
        }
        spec::Plan::Command(cmd) => {
            resolve_dynamic_pivots_in_command(context, config, kernels, cmd).await?;
        }
    }
    Ok(Some(cloned))
}

fn plan_has_dynamic_pivot(plan: &spec::Plan) -> bool {
    match plan {
        spec::Plan::Query(q) => query_has_dynamic_pivot(q),
        spec::Plan::Command(c) => command_has_dynamic_pivot(c),
    }
}

fn command_has_dynamic_pivot(cmd: &spec::CommandPlan) -> bool {
    match &cmd.node {
        spec::CommandNode::ShowString(s) => query_has_dynamic_pivot(&s.input),
        spec::CommandNode::HtmlString(s) => query_has_dynamic_pivot(&s.input),
        spec::CommandNode::Explain { input, .. } => plan_has_dynamic_pivot(input),
        spec::CommandNode::Write(w) => query_has_dynamic_pivot(&w.input),
        spec::CommandNode::WriteTo(w) => query_has_dynamic_pivot(&w.input),
        spec::CommandNode::InsertInto { input, .. } => query_has_dynamic_pivot(input),
        spec::CommandNode::CreateTableAsSelect { query, .. } => query_has_dynamic_pivot(query),
        spec::CommandNode::CreateTemporaryView { definition, .. } => {
            query_has_dynamic_pivot(&definition.input)
        }
        spec::CommandNode::WithRelations { root, references } => {
            command_has_dynamic_pivot(root) || references.iter().any(query_has_dynamic_pivot)
        }
        _ => false,
    }
}

fn query_has_dynamic_pivot(q: &spec::QueryPlan) -> bool {
    match &q.node {
        spec::QueryNode::Pivot(_) => true,
        spec::QueryNode::Project { input, .. } | spec::QueryNode::LateralView { input, .. } => {
            input.as_deref().is_some_and(query_has_dynamic_pivot)
        }
        spec::QueryNode::Filter { input, .. }
        | spec::QueryNode::SubqueryAlias { input, .. }
        | spec::QueryNode::TableAlias { input, .. }
        | spec::QueryNode::Sort { input, .. }
        | spec::QueryNode::Limit { input, .. }
        | spec::QueryNode::Tail { input, .. }
        | spec::QueryNode::ToDf { input, .. }
        | spec::QueryNode::ToSchema { input, .. }
        | spec::QueryNode::Hint { input, .. }
        | spec::QueryNode::Repartition { input, .. }
        | spec::QueryNode::RepartitionByExpression { input, .. }
        | spec::QueryNode::TableSample { input, .. }
        | spec::QueryNode::WithColumns { input, .. }
        | spec::QueryNode::WithColumnsRenamed { input, .. }
        | spec::QueryNode::Drop { input, .. }
        | spec::QueryNode::WithParameters { input, .. }
        | spec::QueryNode::NamedWindows { input, .. } => query_has_dynamic_pivot(input),
        spec::QueryNode::Sample(s) => query_has_dynamic_pivot(&s.input),
        spec::QueryNode::Unpivot(u) => query_has_dynamic_pivot(&u.input),
        spec::QueryNode::Aggregate(a) => query_has_dynamic_pivot(&a.input),
        spec::QueryNode::Deduplicate(d) => query_has_dynamic_pivot(&d.input),
        spec::QueryNode::Join(j) => {
            query_has_dynamic_pivot(&j.left) || query_has_dynamic_pivot(&j.right)
        }
        spec::QueryNode::LateralJoin { left, right, .. } => {
            query_has_dynamic_pivot(left) || query_has_dynamic_pivot(right)
        }
        spec::QueryNode::SetOperation(s) => {
            query_has_dynamic_pivot(&s.left) || query_has_dynamic_pivot(&s.right)
        }
        spec::QueryNode::WithCtes { input, ctes, .. } => {
            query_has_dynamic_pivot(input) || ctes.iter().any(|(_, c)| query_has_dynamic_pivot(c))
        }
        spec::QueryNode::WithRelations { root, references } => {
            query_has_dynamic_pivot(root) || references.iter().any(query_has_dynamic_pivot)
        }
        _ => false,
    }
}

async fn resolve_dynamic_pivots_in_command(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    cmd: &mut spec::CommandPlan,
) -> PlanServiceResult<()> {
    match &mut cmd.node {
        spec::CommandNode::ShowString(s) => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context,
                config,
                kernels,
                &mut s.input,
            ))
            .await?;
        }
        spec::CommandNode::HtmlString(s) => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context,
                config,
                kernels,
                &mut s.input,
            ))
            .await?;
        }
        spec::CommandNode::Write(w) => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context,
                config,
                kernels,
                &mut w.input,
            ))
            .await?;
        }
        spec::CommandNode::WriteTo(w) => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context,
                config,
                kernels,
                &mut w.input,
            ))
            .await?;
        }
        spec::CommandNode::InsertInto { input, .. } => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context, config, kernels, input,
            ))
            .await?;
        }
        spec::CommandNode::CreateTableAsSelect { query, .. } => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context, config, kernels, query,
            ))
            .await?;
        }
        spec::CommandNode::CreateTemporaryView { definition, .. } => {
            Box::pin(resolve_dynamic_pivots_in_query(
                context,
                config,
                kernels,
                &mut definition.input,
            ))
            .await?;
        }
        spec::CommandNode::Explain { input, .. } => match input.as_mut() {
            spec::Plan::Query(q) => {
                Box::pin(resolve_dynamic_pivots_in_query(context, config, kernels, q)).await?;
            }
            spec::Plan::Command(c) => {
                Box::pin(resolve_dynamic_pivots_in_command(
                    context, config, kernels, c,
                ))
                .await?;
            }
        },
        spec::CommandNode::WithRelations { root, references } => {
            for r in references.iter_mut() {
                Box::pin(resolve_dynamic_pivots_in_query(
                    context,
                    config,
                    Arc::clone(&kernels),
                    r,
                ))
                .await?;
            }
            Box::pin(resolve_dynamic_pivots_in_command(
                context, config, kernels, root,
            ))
            .await?;
        }
        _ => {}
    }
    Ok(())
}

fn resolve_dynamic_pivots_in_query<'a>(
    context: &'a SessionContext,
    config: &'a ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    query: &'a mut spec::QueryPlan,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = PlanServiceResult<()>> + Send + 'a>> {
    Box::pin(async move {
        match &mut query.node {
            spec::QueryNode::Pivot(pivot) => {
                resolve_dynamic_pivots_in_query(
                    context,
                    config,
                    Arc::clone(&kernels),
                    &mut pivot.input,
                )
                .await?;
                let lowered = lower_pivot_to_aggregate(context, config, kernels, pivot).await?;
                query.node = spec::QueryNode::Aggregate(lowered);
            }
            spec::QueryNode::Project { input, .. } | spec::QueryNode::LateralView { input, .. } => {
                if let Some(child) = input.as_deref_mut() {
                    resolve_dynamic_pivots_in_query(context, config, kernels, child).await?;
                }
            }
            spec::QueryNode::Filter { input, .. }
            | spec::QueryNode::SubqueryAlias { input, .. }
            | spec::QueryNode::TableAlias { input, .. }
            | spec::QueryNode::Sort { input, .. }
            | spec::QueryNode::Limit { input, .. }
            | spec::QueryNode::Tail { input, .. }
            | spec::QueryNode::ToDf { input, .. }
            | spec::QueryNode::ToSchema { input, .. }
            | spec::QueryNode::Hint { input, .. }
            | spec::QueryNode::Repartition { input, .. }
            | spec::QueryNode::RepartitionByExpression { input, .. }
            | spec::QueryNode::TableSample { input, .. }
            | spec::QueryNode::WithColumns { input, .. }
            | spec::QueryNode::WithColumnsRenamed { input, .. }
            | spec::QueryNode::Drop { input, .. }
            | spec::QueryNode::WithParameters { input, .. }
            | spec::QueryNode::NamedWindows { input, .. } => {
                resolve_dynamic_pivots_in_query(context, config, kernels, input).await?;
            }
            spec::QueryNode::Sample(s) => {
                resolve_dynamic_pivots_in_query(context, config, kernels, &mut s.input).await?;
            }
            spec::QueryNode::Unpivot(u) => {
                resolve_dynamic_pivots_in_query(context, config, kernels, &mut u.input).await?;
            }
            spec::QueryNode::Aggregate(a) => {
                resolve_dynamic_pivots_in_query(context, config, kernels, &mut a.input).await?;
            }
            spec::QueryNode::Deduplicate(d) => {
                resolve_dynamic_pivots_in_query(context, config, kernels, &mut d.input).await?;
            }
            spec::QueryNode::Join(j) => {
                resolve_dynamic_pivots_in_query(context, config, Arc::clone(&kernels), &mut j.left)
                    .await?;
                resolve_dynamic_pivots_in_query(context, config, kernels, &mut j.right).await?;
            }
            spec::QueryNode::LateralJoin { left, right, .. } => {
                resolve_dynamic_pivots_in_query(context, config, Arc::clone(&kernels), left)
                    .await?;
                resolve_dynamic_pivots_in_query(context, config, kernels, right).await?;
            }
            spec::QueryNode::SetOperation(s) => {
                resolve_dynamic_pivots_in_query(context, config, Arc::clone(&kernels), &mut s.left)
                    .await?;
                resolve_dynamic_pivots_in_query(context, config, kernels, &mut s.right).await?;
            }
            spec::QueryNode::WithCtes { input, ctes, .. } => {
                for (_, c) in ctes.iter_mut() {
                    resolve_dynamic_pivots_in_query(context, config, Arc::clone(&kernels), c)
                        .await?;
                }
                resolve_dynamic_pivots_in_query(context, config, kernels, input).await?;
            }
            spec::QueryNode::WithRelations { root, references } => {
                for r in references.iter_mut() {
                    resolve_dynamic_pivots_in_query(context, config, Arc::clone(&kernels), r)
                        .await?;
                }
                resolve_dynamic_pivots_in_query(context, config, kernels, root).await?;
            }
            _ => {}
        }
        Ok(())
    })
}

async fn lower_pivot_to_aggregate(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
    pivot: &spec::Pivot,
) -> PlanServiceResult<spec::Aggregate> {
    use datafusion_common::ScalarValue;
    use futures::TryStreamExt;

    if pivot.columns.is_empty() {
        return Err(PlanServiceError::InvalidInput(
            "pivot column required".to_string(),
        ));
    }
    for agg_expr in &pivot.aggregate {
        check_valid_pivot_aggregate_spec(context, agg_expr)?;
    }

    let input_schema = crate::execute::analyze_schema(
        context,
        config,
        Arc::clone(&kernels),
        &spec::Plan::Query((*pivot.input).clone()),
    )
    .await?;

    let pivot_col_schema = crate::execute::analyze_schema(
        context,
        config,
        Arc::clone(&kernels),
        &spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
            input: Some(pivot.input.clone()),
            expressions: pivot.columns.clone(),
        })),
    )
    .await?;
    let pivot_col_types: Vec<arrow_schema::DataType> = pivot_col_schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    let pivot_col_display_name = pivot_col_schema
        .fields()
        .first()
        .map(|f| f.name().clone())
        .unwrap_or_else(|| "pivot".to_string());

    let agg_schema = crate::execute::analyze_schema(
        context,
        config,
        Arc::clone(&kernels),
        &spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Aggregate(
            spec::Aggregate {
                input: pivot.input.clone(),
                grouping: Vec::new(),
                aggregate: pivot.aggregate.clone(),
                having: None,
                with_grouping_expressions: false,
            },
        ))),
    )
    .await?;
    let spark_uses_pivot_first = agg_schema
        .fields()
        .iter()
        .all(|f| spark_pivot_first_supports_data_type(f.data_type()));
    let force_first_last_ignore_nulls = !spark_uses_pivot_first;
    let agg_names: Vec<String> = agg_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let grouping_exprs: Vec<spec::Expr> = match &pivot.grouping {
        Some(g) => g.clone(),
        None => {
            let mut referenced = std::collections::HashSet::new();
            for c in &pivot.columns {
                collect_spec_expr_column_names(c, config.case_sensitive, &mut referenced);
            }
            for a in &pivot.aggregate {
                collect_spec_expr_column_names(a, config.case_sensitive, &mut referenced);
            }
            input_schema
                .fields()
                .iter()
                .filter(|f| {
                    let key = if config.case_sensitive {
                        f.name().clone()
                    } else {
                        f.name().to_ascii_lowercase()
                    };
                    !referenced.contains(&key)
                })
                .map(|f| spec::Expr::UnresolvedAttribute {
                    name: spec::ObjectName::bare(f.name().clone()),
                    plan_id: None,
                    is_metadata_column: false,
                })
                .collect()
        }
    };

    let column_arity = pivot.columns.len();
    let pivot_values: Vec<(Vec<ScalarValue>, Option<String>)> = if pivot.values.is_empty() {
        let max_values = config.pivot_max_values;
        let distinct_query = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Limit {
            input: Box::new(spec::QueryPlan::new(spec::QueryNode::Aggregate(
                spec::Aggregate {
                    input: pivot.input.clone(),
                    grouping: pivot.columns.clone(),
                    aggregate: Vec::new(),
                    having: None,
                    with_grouping_expressions: true,
                },
            ))),
            skip: None,
            limit: Some(spec::Expr::Literal(spec::Literal::Int64 {
                value: Some(max_values.saturating_add(1) as i64),
            })),
        }));
        let mut stream =
            crate::execute::execute_plan(context, config, Arc::clone(&kernels), &distinct_query)
                .await?;
        let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
        while let Some(batch) = stream.try_next().await? {
            if batch.num_columns() >= column_arity {
                for row in 0..batch.num_rows() {
                    let mut tuple = Vec::with_capacity(column_arity);
                    for col_idx in 0..column_arity {
                        tuple.push(ScalarValue::try_from_array(batch.column(col_idx), row)?);
                    }
                    rows.push(tuple);
                }
            }
        }
        if rows.len() > max_values {
            return Err(PlanServiceError::InvalidInput(format!(
                "The pivot column {pivot_col_display_name} has more than {max_values} distinct \
                 values, this could indicate an error. If this was intended, set \
                 spark.sql.pivotMaxValues to at least the number of distinct values of the pivot \
                 column."
            )));
        }
        rows.sort_by(|a, b| {
            for (x, y) in a.iter().zip(b.iter()) {
                let ord = x
                    .partial_cmp(y)
                    .unwrap_or_else(|| x.to_string().cmp(&y.to_string()));
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
        rows.into_iter().map(|tuple| (tuple, None)).collect()
    } else {
        let mut flat_exprs = Vec::with_capacity(pivot.values.len() * column_arity);
        let mut aliases = Vec::with_capacity(pivot.values.len());
        for pv in &pivot.values {
            if pv.values.len() != column_arity {
                return Err(PlanServiceError::InvalidInput(format!(
                    "pivot value has {} expressions, but pivot column has {}",
                    pv.values.len(),
                    column_arity
                )));
            }
            flat_exprs.extend(pv.values.iter().cloned());
            aliases.push(pv.alias.as_ref().map(|id| id.as_ref().to_string()));
        }
        let eval_plan = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Project {
            input: None,
            expressions: flat_exprs,
        }));
        let mut stream =
            crate::execute::execute_plan(context, config, Arc::clone(&kernels), &eval_plan).await?;
        let mut flat_scalars: Vec<ScalarValue> =
            Vec::with_capacity(pivot.values.len() * column_arity);
        while let Some(batch) = stream.try_next().await? {
            if batch.num_rows() > 0 && flat_scalars.is_empty() {
                for col_idx in 0..batch.num_columns() {
                    flat_scalars.push(ScalarValue::try_from_array(batch.column(col_idx), 0)?);
                }
            }
        }
        let mut resolved = Vec::with_capacity(pivot.values.len());
        for (i, alias) in aliases.into_iter().enumerate() {
            let start = i * column_arity;
            let end = start + column_arity;
            if end > flat_scalars.len() {
                return Err(PlanServiceError::InvalidInput(
                    "failed to evaluate pivot value expressions".to_string(),
                ));
            }
            resolved.push((flat_scalars[start..end].to_vec(), alias));
        }
        resolved
    };

    let single_aggregate = pivot.aggregate.len() == 1;
    let mut aggregate_items: Vec<spec::Expr> =
        Vec::with_capacity(grouping_exprs.len() + pivot_values.len() * pivot.aggregate.len());
    aggregate_items.extend(grouping_exprs.iter().cloned());

    for (scalars, explicit_alias) in pivot_values {
        let value_name = match explicit_alias {
            Some(alias) => alias,
            None if scalars.len() == 1 => format_spark_pivot_value_alias(&scalars[0])?,
            None => {
                let mut parts = Vec::with_capacity(scalars.len());
                for s in &scalars {
                    parts.push(format_spark_pivot_value_alias(s)?);
                }
                format!("{{{}}}", parts.join(", "))
            }
        };

        let mut predicate: Option<spec::Expr> = None;
        for (j, scalar) in scalars.iter().enumerate() {
            let col_expr = pivot.columns[j].clone();
            let col_type = &pivot_col_types[j];
            let pair_pred = if scalar.is_null() {
                make_spec_fn("isnull", vec![col_expr])
            } else {
                let casted = scalar
                    .cast_to(col_type)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                if spark_uses_pivot_first && scalar_is_nan(&casted) {
                    spec::Expr::Literal(spec::Literal::Boolean { value: Some(false) })
                } else if scalar_is_nan(&casted) {
                    let lit = scalar_to_spec_literal(&casted)?;
                    make_spec_fn("<=>", vec![col_expr, spec::Expr::Literal(lit)])
                } else {
                    let lit = scalar_to_spec_literal(&casted)?;
                    make_spec_fn("=", vec![col_expr, spec::Expr::Literal(lit)])
                }
            };
            predicate = Some(match predicate {
                Some(prev) => make_spec_fn("and", vec![prev, pair_pred]),
                None => pair_pred,
            });
        }
        let predicate = predicate.unwrap_or(spec::Expr::Literal(spec::Literal::Boolean {
            value: Some(true),
        }));

        let row_present = if spark_uses_pivot_first {
            let count_matching = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare("count"),
                arguments: vec![spec::Expr::Literal(spec::Literal::Int64 { value: Some(1) })],
                named_arguments: Vec::new(),
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: Some(Box::new(predicate.clone())),
                order_by: None,
            });
            Some(make_spec_fn(
                ">",
                vec![
                    count_matching,
                    spec::Expr::Literal(spec::Literal::Int64 { value: Some(0) }),
                ],
            ))
        } else {
            None
        };

        for (agg_idx, agg_expr) in pivot.aggregate.iter().enumerate() {
            let inner = strip_top_spec_alias(agg_expr);
            let filtered = inject_pivot_filter_spec(
                context,
                inner.clone(),
                &predicate,
                force_first_last_ignore_nulls,
            );
            let guarded = match &row_present {
                Some(cond) => make_spec_fn(
                    "when",
                    vec![
                        cond.clone(),
                        filtered,
                        spec::Expr::Literal(spec::Literal::Null),
                    ],
                ),
                None => filtered,
            };
            let col_name = if single_aggregate {
                value_name.clone()
            } else {
                let agg_name = agg_names
                    .get(agg_idx)
                    .cloned()
                    .unwrap_or_else(|| format!("_c{agg_idx}"));
                format!("{value_name}_{agg_name}")
            };
            aggregate_items.push(spec::Expr::Alias {
                expr: Box::new(guarded),
                name: vec![spec::Identifier::from(col_name)],
                metadata: None,
            });
        }
    }

    let grouping_unwrapped: Vec<spec::Expr> = grouping_exprs
        .iter()
        .map(|e| strip_top_spec_alias(e).clone())
        .collect();
    Ok(spec::Aggregate {
        input: pivot.input.clone(),
        grouping: grouping_unwrapped,
        aggregate: aggregate_items,
        having: None,
        with_grouping_expressions: false,
    })
}

fn make_spec_fn(name: &str, arguments: Vec<spec::Expr>) -> spec::Expr {
    spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
        function_name: spec::ObjectName::bare(name),
        arguments,
        named_arguments: Vec::new(),
        is_distinct: false,
        is_user_defined_function: false,
        is_internal: None,
        ignore_nulls: None,
        filter: None,
        order_by: None,
    })
}

fn strip_top_spec_alias(expr: &spec::Expr) -> &spec::Expr {
    match expr {
        spec::Expr::Alias { expr: inner, .. } => strip_top_spec_alias(inner),
        other => other,
    }
}

fn is_pivot_aggregate_fn(context: &SessionContext, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if context.udaf(&lower).is_ok() {
        return true;
    }
    matches!(
        lower.as_str(),
        "sum"
            | "try_sum"
            | "count"
            | "count_if"
            | "avg"
            | "mean"
            | "try_avg"
            | "min"
            | "max"
            | "min_by"
            | "max_by"
            | "first"
            | "first_value"
            | "last"
            | "last_value"
            | "any_value"
            | "collect_list"
            | "collect_set"
            | "array_agg"
            | "stddev"
            | "std"
            | "stddev_samp"
            | "stddev_pop"
            | "variance"
            | "var_samp"
            | "var_pop"
            | "covar_samp"
            | "covar_pop"
            | "corr"
            | "approx_count_distinct"
            | "percentile"
            | "percentile_approx"
            | "approx_percentile"
            | "median"
            | "mode"
            | "skewness"
            | "kurtosis"
            | "product"
            | "bit_and"
            | "bit_or"
            | "bit_xor"
            | "bool_and"
            | "every"
            | "bool_or"
            | "some"
            | "grouping"
            | "grouping_id"
            | "string_agg"
            | "listagg"
            | "hll_sketch_agg"
            | "hll_union_agg"
            | "theta_sketch_agg"
            | "theta_union_agg"
            | "count_min_sketch"
            | "histogram_numeric"
            | "bitmap_or_agg"
            | "bitmap_construct_agg"
            | "regr_avgx"
            | "regr_avgy"
            | "regr_count"
            | "regr_intercept"
            | "regr_r2"
            | "regr_slope"
            | "regr_sxx"
            | "regr_sxy"
            | "regr_syy"
    )
}

fn check_valid_pivot_aggregate_spec(
    context: &SessionContext,
    expr: &spec::Expr,
) -> PlanServiceResult<()> {
    match expr {
        spec::Expr::UnresolvedFunction(f) => {
            if let [single] = f.function_name.parts()
                && is_pivot_aggregate_fn(context, single.as_ref())
            {
                return Ok(());
            }
            for arg in &f.arguments {
                check_valid_pivot_aggregate_spec(context, arg)?;
            }
            for (_, arg) in &f.named_arguments {
                check_valid_pivot_aggregate_spec(context, arg)?;
            }
            Ok(())
        }
        spec::Expr::UnresolvedAttribute { name, .. } => {
            let col = name.parts().last().map(|p| p.as_ref()).unwrap_or_default();
            Err(PlanServiceError::InvalidInput(format!(
                "Aggregate expression required for pivot, but '{col}' did not appear in any \
                 aggregate function."
            )))
        }
        spec::Expr::Alias { expr: inner, .. } | spec::Expr::Cast { expr: inner, .. } => {
            check_valid_pivot_aggregate_spec(context, inner)
        }
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            check_valid_pivot_aggregate_spec(context, child)?;
            check_valid_pivot_aggregate_spec(context, extraction)
        }
        _ => Ok(()),
    }
}

fn inject_pivot_filter_spec(
    context: &SessionContext,
    expr: spec::Expr,
    predicate: &spec::Expr,
    force_first_last_ignore_nulls: bool,
) -> spec::Expr {
    match expr {
        spec::Expr::Literal(_) => spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
            function_name: spec::ObjectName::bare("first"),
            arguments: vec![expr],
            named_arguments: Vec::new(),
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: if force_first_last_ignore_nulls {
                Some(true)
            } else {
                None
            },
            filter: Some(Box::new(predicate.clone())),
            order_by: None,
        }),
        spec::Expr::UnresolvedFunction(mut f) => {
            let is_agg = matches!(f.function_name.parts(), [single] if is_pivot_aggregate_fn(context, single.as_ref()));
            if is_agg {
                let merged_filter = match f.filter.take() {
                    Some(existing) => make_spec_fn("and", vec![*existing, predicate.clone()]),
                    None => predicate.clone(),
                };
                f.filter = Some(Box::new(merged_filter));
                if force_first_last_ignore_nulls
                    && let [single] = f.function_name.parts()
                    && matches!(
                        single.as_ref().to_ascii_lowercase().as_str(),
                        "first" | "first_value" | "last" | "last_value"
                    )
                {
                    if f.arguments.len() >= 2 {
                        f.arguments[1] =
                            spec::Expr::Literal(spec::Literal::Boolean { value: Some(true) });
                    } else if f.ignore_nulls.is_none() {
                        f.ignore_nulls = Some(true);
                    }
                }
                spec::Expr::UnresolvedFunction(f)
            } else {
                f.arguments = f
                    .arguments
                    .into_iter()
                    .map(|a| {
                        inject_pivot_filter_spec(
                            context,
                            a,
                            predicate,
                            force_first_last_ignore_nulls,
                        )
                    })
                    .collect();
                f.named_arguments = f
                    .named_arguments
                    .into_iter()
                    .map(|(k, a)| {
                        (
                            k,
                            inject_pivot_filter_spec(
                                context,
                                a,
                                predicate,
                                force_first_last_ignore_nulls,
                            ),
                        )
                    })
                    .collect();
                spec::Expr::UnresolvedFunction(f)
            }
        }
        spec::Expr::Cast {
            expr: inner,
            cast_to_type,
            naming,
            is_try,
        } => spec::Expr::Cast {
            expr: Box::new(inject_pivot_filter_spec(
                context,
                *inner,
                predicate,
                force_first_last_ignore_nulls,
            )),
            cast_to_type,
            naming,
            is_try,
        },
        spec::Expr::Alias {
            expr: inner,
            name,
            metadata,
        } => spec::Expr::Alias {
            expr: Box::new(inject_pivot_filter_spec(
                context,
                *inner,
                predicate,
                force_first_last_ignore_nulls,
            )),
            name,
            metadata,
        },
        other => other,
    }
}

fn collect_spec_expr_column_names(
    expr: &spec::Expr,
    case_sensitive: bool,
    out: &mut std::collections::HashSet<String>,
) {
    match expr {
        spec::Expr::UnresolvedAttribute { name, .. } => {
            if let Some(last) = name.parts().last() {
                let s = if case_sensitive {
                    last.as_ref().to_string()
                } else {
                    last.as_ref().to_ascii_lowercase()
                };
                out.insert(s);
            }
        }
        spec::Expr::UnresolvedFunction(f) => {
            for a in &f.arguments {
                collect_spec_expr_column_names(a, case_sensitive, out);
            }
            for (_, a) in &f.named_arguments {
                collect_spec_expr_column_names(a, case_sensitive, out);
            }
            if let Some(flt) = &f.filter {
                collect_spec_expr_column_names(flt, case_sensitive, out);
            }
        }
        spec::Expr::Alias { expr: inner, .. } | spec::Expr::Cast { expr: inner, .. } => {
            collect_spec_expr_column_names(inner, case_sensitive, out);
        }
        spec::Expr::UnresolvedExtractValue { child, extraction } => {
            collect_spec_expr_column_names(child, case_sensitive, out);
            collect_spec_expr_column_names(extraction, case_sensitive, out);
        }
        _ => {}
    }
}

fn spark_pivot_first_supports_data_type(data_type: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType;
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn scalar_is_nan(scalar: &datafusion_common::ScalarValue) -> bool {
    use datafusion_common::ScalarValue;
    match scalar {
        ScalarValue::Float16(Some(v)) => v.is_nan(),
        ScalarValue::Float32(Some(v)) => v.is_nan(),
        ScalarValue::Float64(Some(v)) => v.is_nan(),
        _ => false,
    }
}

fn format_spark_pivot_value_alias(
    scalar: &datafusion_common::ScalarValue,
) -> PlanServiceResult<String> {
    if scalar.is_null() {
        return Ok("null".to_string());
    }
    let array = scalar
        .to_array()
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let formatter = sail_common_datafusion::display::ArrayFormatter::try_new(
        array.as_ref(),
        &sail_common_datafusion::display::FormatOptions::default(),
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    formatter
        .value(0)
        .try_to_string()
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))
}

fn scalar_to_spec_literal(
    scalar: &datafusion_common::ScalarValue,
) -> PlanServiceResult<spec::Literal> {
    use datafusion_common::ScalarValue;
    Ok(match scalar {
        ScalarValue::Null => spec::Literal::Null,
        ScalarValue::Boolean(v) => spec::Literal::Boolean { value: *v },
        ScalarValue::Int8(v) => spec::Literal::Int8 { value: *v },
        ScalarValue::Int16(v) => spec::Literal::Int16 { value: *v },
        ScalarValue::Int32(v) => spec::Literal::Int32 { value: *v },
        ScalarValue::Int64(v) => spec::Literal::Int64 { value: *v },
        ScalarValue::UInt8(v) => spec::Literal::UInt8 { value: *v },
        ScalarValue::UInt16(v) => spec::Literal::UInt16 { value: *v },
        ScalarValue::UInt32(v) => spec::Literal::UInt32 { value: *v },
        ScalarValue::UInt64(v) => spec::Literal::UInt64 { value: *v },
        ScalarValue::Float16(v) => spec::Literal::Float16 { value: *v },
        ScalarValue::Float32(v) => spec::Literal::Float32 { value: *v },
        ScalarValue::Float64(v) => spec::Literal::Float64 { value: *v },
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            spec::Literal::Utf8 { value: v.clone() }
        }
        ScalarValue::Binary(v) | ScalarValue::LargeBinary(v) | ScalarValue::BinaryView(v) => {
            spec::Literal::Binary { value: v.clone() }
        }
        ScalarValue::Date32(v) => spec::Literal::Date32 { days: *v },
        ScalarValue::Date64(v) => spec::Literal::Date64 { milliseconds: *v },
        ScalarValue::TimestampSecond(v, tz) => spec::Literal::TimestampSecond {
            seconds: *v,
            timestamp_type: if tz.is_some() {
                spec::TimestampType::WithLocalTimeZone
            } else {
                spec::TimestampType::WithoutTimeZone
            },
        },
        ScalarValue::TimestampMillisecond(v, tz) => spec::Literal::TimestampMillisecond {
            milliseconds: *v,
            timestamp_type: if tz.is_some() {
                spec::TimestampType::WithLocalTimeZone
            } else {
                spec::TimestampType::WithoutTimeZone
            },
        },
        ScalarValue::TimestampMicrosecond(v, tz) => spec::Literal::TimestampMicrosecond {
            microseconds: *v,
            timestamp_type: if tz.is_some() {
                spec::TimestampType::WithLocalTimeZone
            } else {
                spec::TimestampType::WithoutTimeZone
            },
        },
        ScalarValue::TimestampNanosecond(v, tz) => spec::Literal::TimestampNanosecond {
            nanoseconds: *v,
            timestamp_type: if tz.is_some() {
                spec::TimestampType::WithLocalTimeZone
            } else {
                spec::TimestampType::WithoutTimeZone
            },
        },
        ScalarValue::Decimal128(v, p, s) => spec::Literal::Decimal128 {
            precision: *p,
            scale: *s,
            value: *v,
        },
        ScalarValue::Decimal256(v, p, s) => spec::Literal::Decimal256 {
            precision: *p,
            scale: *s,
            value: *v,
        },
        other if other.is_null() => spec::Literal::Null,
        other => spec::Literal::Utf8 {
            value: Some(other.to_string()),
        },
    })
}
