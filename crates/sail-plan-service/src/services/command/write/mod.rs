// SPDX-License-Identifier: Apache-2.0

pub(crate) mod assignment;
pub(crate) mod constraint;
pub(crate) mod delete;
pub(crate) mod delta_overwrite;
pub(crate) mod evolution;
pub(crate) mod helpers;
pub(crate) mod input;
pub(crate) mod insert;
pub(crate) mod load;
pub(crate) mod merge;
pub(crate) mod partition;
pub(crate) mod replace;
pub(crate) mod subquery;
pub(crate) mod target;
pub(crate) mod truncate;
pub(crate) mod update;

use std::collections::HashMap;
use std::sync::Arc;

#[cfg(test)]
use arrow_schema::{Field, Schema};
use datafusion_common::ScalarValue;
use datafusion_expr::Expr;
pub(crate) use helpers::{
    has_default_expression, has_expression_subquery, is_default_expression, is_expression_volatile,
    is_lakehouse_format, lake_output_schema, lake_source_for_format, lake_write_capabilities,
    physical_requirements_from_lake,
};
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::datasource::{DeltaCheckConstraintExpr, SinkMode};
use sail_common_datafusion::lakesource::LakeCheckConstraint;
#[cfg(test)]
use sail_plan_analyzer::analysis::combine_relation_schemas;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
#[cfg(test)]
use sail_plan_backend::kernel::{
    build_datafusion_expression_for_schema, build_datafusion_filter_expression,
};
use sail_plan_core::graph::{CommandId, PlanGraph, WriteCommand};
#[cfg(test)]
use sail_plan_core::graph::{
    DynamicExpressionRole, DynamicExpressionStatus, ExpressionFragment, ExpressionScope,
    ExpressionUseContext, RelationSchema, ScopeInput,
};
use sail_plan_engine::runtime::CommandPrepareResponse;
pub(crate) use target::ResolvedWriteTarget;

#[cfg(test)]
use crate::compile::{ExpressionAnalysisItem, ExpressionSchemaBinding, analyze_expressions};
#[cfg(test)]
use crate::error::PlanServiceError;
use crate::error::PlanServiceResult;
use crate::operation::PlanningOperation;
use crate::services::command::noop_prepare_response;

/// Pre-analyzed write expressions, static partition values, and provider-declared constraints
/// computed during scheduled analysis inside the authoritative `PlanGraph` before `PhysicalPlan`.
#[derive(Debug, Clone, Default)]
pub(crate) struct PreAnalyzedWriteMetadata {
    pub default_expressions: HashMap<String, Expr>,
    pub generated_expressions: HashMap<String, Expr>,
    pub check_constraints: Vec<DeltaCheckConstraintExpr>,
    pub static_partitions: Vec<(String, Option<ScalarValue>)>,
    pub replace_where: Option<(Expr, Option<String>)>,
    pub replace_on: Option<PreAnalyzedReplaceOn>,
    pub replace_using: Option<Vec<String>>,
    pub normalized_overwrite_mode: Option<SinkMode>,
    pub partition_columns: Vec<String>,
    pub deferred_replace_where_target_alias: Option<String>,
    pub deferred_check_constraints: Vec<LakeCheckConstraint>,
    pub overwrite_schema: bool,
    pub merge_schema: bool,
    pub has_selective_overwrite: bool,
    pub target_format: String,
    pub target_columns: Vec<TableColumnStatus>,
    pub target_partition_by: Vec<CatalogPartitionField>,
    pub target_properties: Vec<(String, String)>,
    pub has_existing_target: bool,
    pub is_temp_view: bool,
    pub is_format_path: bool,
    pub snapshot_pins: Option<Arc<sail_common_datafusion::datasource::LakeSnapshotPins>>,
    pub delta_retry_validation_error: Option<sail_common_datafusion::error::WriteValidationError>,
}

/// Pre-analyzed `REPLACE ON` predicate expression built from the authoritative `PlanGraph`
/// alongside any raw input column indices that must be preserved across alignment.
#[derive(Debug, Clone)]
pub(crate) struct PreAnalyzedReplaceOn {
    pub expression: Expr,
    pub source: Option<String>,
    pub originals: Vec<(usize, String)>,
}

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

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    round: u8,
    cmd: &WriteCommand,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    match cmd {
        WriteCommand::Insert(c) => {
            insert::analyze(op, graph, command_id, site, scope_id, round, c).await
        }
        WriteCommand::Delete(c) => delete::analyze(op, graph, site, c).await,
        WriteCommand::Update(c) => update::analyze(op, graph, command_id, site, round, c).await,
        WriteCommand::Merge(c) => merge::analyze(op, graph, command_id, site, round, c).await,
        WriteCommand::Truncate(c) => truncate::analyze(op, graph, c).await,
        WriteCommand::Load(_) => Ok(ExternalCommandAnalysis::done()),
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
        WriteCommand::Update(c) => update::prepare(op, graph, command_id, site, scope_id, c).await,
        WriteCommand::Merge(c) => merge::prepare(op, graph, command_id, site, scope_id, c).await,
        WriteCommand::Truncate(c) => truncate::prepare(op, graph, site, scope_id, c).await,
        WriteCommand::Load(_) => Ok(noop_prepare_response()),
    }
}

/// Scope kind for multi-root MERGE / REPLACE ON expression batches in unit tests covering the
/// standalone `compile::analyze_expressions` convenience API.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MergeScopeKind {
    Source,
    TargetAndSource,
}

#[cfg(test)]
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

/// Inputs for batched MERGE / REPLACE ON expression analysis in unit tests.
#[cfg(test)]
pub(crate) struct MergeExpressionBatchRequest<'a> {
    pub fragment: &'a ExpressionFragment,
    pub scopes: &'a [MergeScopeKind],
    pub required_flags: Option<&'a [bool]>,
    pub target_schema: &'a Arc<Schema>,
    pub source_schema: &'a Arc<Schema>,
    pub source_column_aliases: &'a [(String, String)],
    pub target_alias: Option<&'a str>,
    pub source_alias: Option<&'a str>,
    pub source_plan_id: Option<i64>,
}

/// Test helper driving `compile::analyze_expressions` with schema-only bindings.
#[cfg(test)]
pub(crate) async fn analyze_scoped_merge_expr_batch(
    op: &mut PlanningOperation,
    request: MergeExpressionBatchRequest<'_>,
) -> PlanServiceResult<Vec<Option<Expr>>> {
    if request.scopes.is_empty() {
        return Ok(Vec::new());
    }
    let eff_target_alias = request
        .target_alias
        .or_else(|| request.source_plan_id.map(|_| "__sail_merge_target_scope"));
    let bindings = [
        ExpressionSchemaBinding {
            schema: request.target_schema.as_ref(),
            qualifier: eff_target_alias,
            plan_id: None,
        },
        ExpressionSchemaBinding {
            schema: request.source_schema.as_ref(),
            qualifier: request.source_alias,
            plan_id: request.source_plan_id,
        },
    ];
    let items: Vec<ExpressionAnalysisItem<'_>> = request
        .scopes
        .iter()
        .enumerate()
        .map(|(idx, &scope_kind)| {
            let required = request
                .required_flags
                .and_then(|flags| flags.get(idx).copied())
                .unwrap_or(true);
            ExpressionAnalysisItem {
                fragment: request.fragment,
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

    let aliased_source_fields: Vec<Arc<Field>> = request
        .source_schema
        .fields()
        .iter()
        .zip(request.source_column_aliases.iter())
        .map(|(field, (_, alias))| Arc::new(field.as_ref().clone().with_name(alias.clone())))
        .collect();
    let aliased_source_schema = Arc::new(Schema::new(aliased_source_fields.clone()));

    let combined_rel_schema: RelationSchema =
        combine_relation_schemas(target_rel_schema, source_rel_schema);
    let mut combined_fields: Vec<Arc<Field>> =
        request.target_schema.fields().iter().cloned().collect();
    combined_fields.extend(aliased_source_fields);
    let combined_schema = Arc::new(Schema::new(combined_fields));

    let mut out = Vec::with_capacity(batch.expressions.len());
    for (&(resolved_expr, status), &scope) in batch.expressions.iter().zip(request.scopes.iter()) {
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
