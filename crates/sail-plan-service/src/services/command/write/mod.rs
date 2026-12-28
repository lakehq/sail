// SPDX-License-Identifier: Apache-2.0

pub(crate) mod assignment;
pub(crate) mod constraint;
pub(crate) mod delete;
pub(crate) mod evolution;
pub(crate) mod input;
pub(crate) mod insert;
pub(crate) mod load;
pub(crate) mod merge;
pub(crate) mod partition;
pub(crate) mod target;
pub(crate) mod truncate;
pub(crate) mod update;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::Field;
use sail_plan_analyzer::analysis::{ExternalSchemaDescription, combine_relation_schemas};
use sail_plan_backend::kernel::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use sail_plan_core::graph::{
    AttributeId, CommandId, DynamicExpressionRole, DynamicExpressionStatus, ExpressionFragment,
    ExpressionId, ExpressionKind, ExpressionScope, ExpressionUseContext, PlanGraph, RelationSchema,
    ScopeInput, WriteCommand,
};
use sail_plan_engine::runtime::CommandPrepareResponse;
pub(crate) use target::ResolvedWriteTarget;

use crate::compile::{ExpressionAnalysisItem, ExpressionSchemaBinding, analyze_expressions};
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{CatalogLookupState, PlanningOperation};
use crate::services::command::noop_prepare_response;
use crate::services::command::write::assignment::build_analyzed_expr_with_subqueries;

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    cmd: &WriteCommand,
) -> PlanServiceResult<ExternalSchemaDescription> {
    match cmd {
        WriteCommand::Insert(c) => insert::resolve(op, graph, command_id, site, scope_id, c).await,
        WriteCommand::Delete(c) => delete::resolve(op, graph, site, c).await,
        WriteCommand::Update(c) => update::resolve(op, graph, site, c).await,
        WriteCommand::Merge(c) => merge::resolve(op, graph, site, c).await,
        WriteCommand::Truncate(c) => truncate::resolve(op, graph, c).await,
        WriteCommand::Load(c) => load::resolve(c),
    }
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    for_explain: bool,
    cmd: &WriteCommand,
) -> PlanServiceResult<CommandPrepareResponse> {
    match cmd {
        WriteCommand::Insert(c) => {
            insert::prepare(op, graph, command_id, site, scope_id, for_explain, c).await
        }
        WriteCommand::Delete(c) => delete::prepare(op, graph, site, scope_id, c).await,
        WriteCommand::Update(c) => update::prepare(op, graph, site, scope_id, c).await,
        WriteCommand::Merge(c) => merge::prepare(op, graph, site, scope_id, c).await,
        WriteCommand::Truncate(c) => truncate::prepare(op, graph, site, scope_id, c).await,
        WriteCommand::Load(_) => Ok(noop_prepare_response()),
    }
}

pub(crate) fn expr_is_volatile(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    graph
        .expression(expr_id)
        .and_then(|expr| expr.properties.as_ready())
        .is_some_and(|props| props.volatile)
}

pub(crate) fn expr_has_subquery(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}

pub(crate) fn expr_is_default(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    graph
        .expression(expr_id)
        .is_some_and(|e| matches!(e.kind, ExpressionKind::DefaultColumnValue))
}

pub(crate) fn expr_contains_default(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(id) {
            if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
                return true;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}

/// Analyzes a batch of portable row-level expressions against a single schema-only target binding
/// using the shared unified scheduler (`compile::analyze_expressions`) directly inside `op`, with
/// no temporary compilation or synthetic scan relations.
pub(crate) async fn analyze_row_level_expr_batch(
    op: &mut PlanningOperation,
    fragments: &[&ExpressionFragment],
    catalog_override: Option<CatalogLookupState>,
    schema: &Arc<arrow_schema::Schema>,
    table_alias: Option<&str>,
    table_name: Option<&str>,
) -> PlanServiceResult<Vec<(datafusion_expr::Expr, bool)>> {
    if fragments.is_empty() {
        return Ok(Vec::new());
    }
    let saved_catalog = catalog_override.map(|cat| std::mem::replace(&mut op.catalog_state, cat));
    let qualifier = table_alias.or(table_name);
    let bindings = [ExpressionSchemaBinding {
        schema: schema.as_ref(),
        qualifier,
        plan_id: None,
    }];
    let items: Vec<ExpressionAnalysisItem<'_>> = fragments
        .iter()
        .map(|fragment| ExpressionAnalysisItem {
            fragment,
            root_index: 0,
            scope: ExpressionScope::schema(0, None),
            context: ExpressionUseContext::scalar(),
            role: DynamicExpressionRole::CheckConstraint,
            required: true,
        })
        .collect();
    let batch_result = analyze_expressions(op, &bindings, &items).await;
    if let Some(prev) = saved_catalog {
        op.catalog_state = prev;
    }
    let batch = batch_result?;
    let graph = batch.graph();
    let target_binding = batch.schema_binding(0).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing target schema binding in expression batch".into())
    })?;
    let rel_schema = &target_binding.schema;
    let outer_qualifier = qualifier.map(str::to_string);
    let mut outer_map: Option<HashMap<AttributeId, (Field, Option<String>)>> = None;

    let mut out = Vec::with_capacity(batch.expressions.len());
    for &(resolved_expr, status) in &batch.expressions {
        if matches!(status, DynamicExpressionStatus::Failed) {
            return Err(PlanServiceError::InvalidInput(
                "row-level expression analysis failed".to_string(),
            ));
        }
        let graph_volatile = expr_is_volatile(graph, resolved_expr);
        let df_expr = if expr_has_subquery(graph, resolved_expr) {
            let map = outer_map.get_or_insert_with(|| {
                let mut m = HashMap::new();
                for (idx, col) in rel_schema.attributes.iter().enumerate() {
                    if let Some(field) = schema.fields().get(idx) {
                        m.insert(col.id, (field.as_ref().clone(), outer_qualifier.clone()));
                    }
                }
                m
            });
            let mut used_outer_refs = Vec::new();
            build_analyzed_expr_with_subqueries(
                &op.context,
                graph,
                resolved_expr,
                schema,
                Some(rel_schema),
                map,
                &op.registry,
                op.kernels.as_ref(),
                &mut used_outer_refs,
            )?
        } else if let Some(expr) = build_datafusion_expression_for_schema(
            graph,
            resolved_expr,
            schema,
            Some(rel_schema),
            op.kernels.as_ref(),
            &op.registry,
        )? {
            expr
        } else {
            build_datafusion_filter_expression(
                graph,
                resolved_expr,
                schema.as_ref(),
                Some(rel_schema),
            )?
            .ok_or_else(|| {
                PlanServiceError::Unsupported(
                    "row-level expression cannot be built into a DataFusion expression".to_string(),
                )
            })?
        };
        let is_volatile = graph_volatile || df_expr.is_volatile();
        out.push((df_expr, is_volatile));
    }
    Ok(out)
}

pub(crate) async fn analyze_row_level_expr_fragment(
    op: &mut PlanningOperation,
    fragment: &ExpressionFragment,
    catalog_override: Option<CatalogLookupState>,
    schema: &Arc<arrow_schema::Schema>,
    table_alias: Option<&str>,
    table_name: Option<&str>,
) -> PlanServiceResult<(datafusion_expr::Expr, bool)> {
    let mut results = analyze_row_level_expr_batch(
        op,
        &[fragment],
        catalog_override,
        schema,
        table_alias,
        table_name,
    )
    .await?;
    results.pop().ok_or_else(|| {
        PlanServiceError::InvalidInput("empty row-level expression batch result".to_string())
    })
}

/// Scope kind for multi-root MERGE / REPLACE ON expression batches backed by schema-only bindings
/// (`0 = target`, `1 = source`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MergeScopeKind {
    Source,
    TargetAndSource,
}

impl MergeScopeKind {
    fn to_expression_scope(self) -> ExpressionScope {
        match self {
            MergeScopeKind::Source => ExpressionScope::schema(1, None),
            MergeScopeKind::TargetAndSource => ExpressionScope {
                inputs: vec![
                    ScopeInput::Schema {
                        index: 0,
                        alias: None,
                    },
                    ScopeInput::Schema {
                        index: 1,
                        alias: None,
                    },
                ],
            },
        }
    }
}

/// Analyzes a batch of portable MERGE or REPLACE ON expressions sharing one multi-root fragment
/// directly through the unified scheduler (`compile::analyze_expressions`) with schema-only
/// bindings, preserving occurrence isolation, Spark Connect plan IDs, and independent proposal
/// outcomes.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn analyze_scoped_merge_expr_batch(
    op: &mut PlanningOperation,
    fragment: &ExpressionFragment,
    scopes: &[MergeScopeKind],
    required_flags: Option<&[bool]>,
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    source_column_aliases: &[(String, String)],
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<Vec<Option<datafusion_expr::Expr>>> {
    if scopes.is_empty() {
        return Ok(Vec::new());
    }
    let eff_target_alias =
        target_alias.or_else(|| source_plan_id.map(|_| "__sail_merge_target_scope"));
    let bindings = [
        ExpressionSchemaBinding {
            schema: target_schema.as_ref(),
            qualifier: eff_target_alias,
            plan_id: None,
        },
        ExpressionSchemaBinding {
            schema: source_schema.as_ref(),
            qualifier: source_alias,
            plan_id: source_plan_id,
        },
    ];
    let items: Vec<ExpressionAnalysisItem<'_>> = scopes
        .iter()
        .enumerate()
        .map(|(idx, &scope_kind)| {
            let required = required_flags
                .and_then(|flags| flags.get(idx).copied())
                .unwrap_or(true);
            ExpressionAnalysisItem {
                fragment,
                root_index: idx,
                scope: scope_kind.to_expression_scope(),
                context: ExpressionUseContext::assignment(),
                role: if required {
                    DynamicExpressionRole::Standalone
                } else {
                    DynamicExpressionRole::SchemaEvolutionProposal
                },
                required,
            }
        })
        .collect();

    let batch = analyze_expressions(op, &bindings, &items).await?;
    let graph = batch.graph();
    let target_rel_schema = &batch
        .schema_binding(0)
        .ok_or_else(|| PlanServiceError::InvalidInput("unresolved MERGE target schema".into()))?
        .schema;
    let source_rel_schema = &batch
        .schema_binding(1)
        .ok_or_else(|| PlanServiceError::InvalidInput("unresolved MERGE source schema".into()))?
        .schema;

    let aliased_source_fields: Vec<Arc<arrow_schema::Field>> = source_schema
        .fields()
        .iter()
        .zip(source_column_aliases.iter())
        .map(|(field, (_, alias))| Arc::new(field.as_ref().clone().with_name(alias.clone())))
        .collect();
    let aliased_source_schema = Arc::new(arrow_schema::Schema::new(aliased_source_fields.clone()));

    let combined_rel_schema: RelationSchema =
        combine_relation_schemas(target_rel_schema, source_rel_schema);
    let mut combined_fields: Vec<Arc<arrow_schema::Field>> =
        target_schema.fields().iter().cloned().collect();
    combined_fields.extend(aliased_source_fields);
    let combined_schema = Arc::new(arrow_schema::Schema::new(combined_fields));

    let mut out = Vec::with_capacity(batch.expressions.len());
    for (&(resolved_expr, status), &scope) in batch.expressions.iter().zip(scopes.iter()) {
        if matches!(status, DynamicExpressionStatus::Failed) {
            out.push(None);
            continue;
        }
        let (active_schema, active_rel_schema) = match scope {
            MergeScopeKind::Source => (&aliased_source_schema, source_rel_schema),
            MergeScopeKind::TargetAndSource => (&combined_schema, &combined_rel_schema),
        };
        let built = if let Some(expr) = build_datafusion_expression_for_schema(
            graph,
            resolved_expr,
            active_schema,
            Some(active_rel_schema),
            op.kernels.as_ref(),
            &op.registry,
        )? {
            expr
        } else {
            build_datafusion_filter_expression(
                graph,
                resolved_expr,
                active_schema.as_ref(),
                Some(active_rel_schema),
            )?
            .ok_or_else(|| {
                PlanServiceError::Unsupported(
                    "MERGE expression cannot be built into a DataFusion expression".to_string(),
                )
            })?
        };
        out.push(Some(built));
    }
    Ok(out)
}

pub(crate) async fn analyze_scoped_merge_expr_fragment(
    op: &mut PlanningOperation,
    fragment: &ExpressionFragment,
    target_schema: Option<&Arc<arrow_schema::Schema>>,
    source_schema: &Arc<arrow_schema::Schema>,
    source_column_aliases: &[(String, String)],
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let empty_target = Arc::new(arrow_schema::Schema::empty());
    let (effective_target, scope) = match target_schema {
        Some(tgt) => (tgt, MergeScopeKind::TargetAndSource),
        None => (&empty_target, MergeScopeKind::Source),
    };
    let mut results = analyze_scoped_merge_expr_batch(
        op,
        fragment,
        &[scope],
        None,
        effective_target,
        source_schema,
        source_column_aliases,
        target_alias,
        source_alias,
        source_plan_id,
    )
    .await?;
    results
        .pop()
        .flatten()
        .ok_or_else(|| PlanServiceError::InvalidInput("empty MERGE expression result".to_string()))
}
