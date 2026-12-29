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

use datafusion::prelude::SessionContext;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::datasource::{DataSourceRegistry, DeltaCheckConstraintExpr, SinkMode};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeCheckConstraint, LakeSource, LakeWriteCapabilities, WriteOutputKind,
};
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_core::graph::{CommandId, ExpressionId, ExpressionKind, PlanGraph, WriteCommand};
use sail_plan_engine::runtime::CommandPrepareResponse;
pub(crate) use target::ResolvedWriteTarget;

use crate::error::PlanServiceResult;
use crate::operation::PlanningOperation;
use crate::services::command::noop_prepare_response;

/// Pre-analyzed write expressions, static partition values, and provider-declared constraints
/// computed during scheduled analysis inside the authoritative `PlanGraph` before `PhysicalPlan`.
#[derive(Debug, Clone, Default)]
pub(crate) struct PreAnalyzedWriteMetadata {
    pub default_exprs: HashMap<String, datafusion_expr::Expr>,
    pub generated_exprs: HashMap<String, datafusion_expr::Expr>,
    pub check_constraints: Vec<DeltaCheckConstraintExpr>,
    pub static_partitions: Vec<(String, Option<datafusion_common::ScalarValue>)>,
    pub replace_where: Option<(datafusion_expr::Expr, Option<String>)>,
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
}

/// Pre-analyzed `REPLACE ON` predicate expression built from the authoritative `PlanGraph`
/// alongside any raw input column indices that must be preserved across alignment.
#[derive(Debug, Clone)]
pub(crate) struct PreAnalyzedReplaceOn {
    pub expr: datafusion_expr::Expr,
    pub source: Option<String>,
    pub originals: Vec<(usize, String)>,
}

pub(crate) fn lake_source_for_format(
    context: &SessionContext,
    format: &str,
) -> Option<Arc<dyn LakeSource>> {
    context
        .extension::<DataSourceRegistry>()
        .ok()
        .and_then(|reg| reg.get_lake_source(&format.to_ascii_lowercase()).ok())
}

pub(crate) fn lake_write_capabilities(
    context: &SessionContext,
    format: &str,
) -> LakeWriteCapabilities {
    lake_source_for_format(context, format)
        .map(|src| src.write_capabilities())
        .unwrap_or_default()
}

pub(crate) fn is_lakehouse_format(context: &SessionContext, format: &str) -> bool {
    lake_source_for_format(context, format).is_some()
}

pub(crate) fn lake_output_schema(
    context: &SessionContext,
    format: &str,
    kind: WriteOutputKind,
) -> Arc<arrow_schema::Schema> {
    lake_source_for_format(context, format)
        .map(|src| src.write_output_schema(kind))
        .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()))
}

pub(crate) fn physical_requirements_from_lake(
    requirements: &sail_common_datafusion::lakesource::LakeWriteRequirements,
    symbols: &mut sail_plan_core::graph::SymbolTable,
) -> PlanServiceResult<sail_plan_core::graph::CommandPhysicalRequirements> {
    use sail_common_datafusion::lakesource::{LakeWriteDistribution, LakeWritePublication};
    use sail_plan_backend::error::PlanBackendError;
    use sail_plan_core::graph::{
        CommandEffects, CommandPhysicalRequirements, WriteDistribution, WritePublication,
        WriteSortRequirement,
    };

    let mut required_ordering = Vec::with_capacity(requirements.required_ordering.len());
    for key in &requirements.required_ordering {
        required_ordering.push(WriteSortRequirement {
            column: symbols
                .intern(&key.column)
                .map_err(PlanBackendError::from)?,
            descending: key.descending,
            nulls_first: key.nulls_first,
        });
    }
    let required_distribution = match &requirements.required_distribution {
        LakeWriteDistribution::Unspecified => WriteDistribution::Unspecified,
        LakeWriteDistribution::SinglePartition => WriteDistribution::SinglePartition,
        LakeWriteDistribution::HashPartitioned(cols) => {
            let mut syms = Vec::with_capacity(cols.len());
            for col in cols {
                syms.push(symbols.intern(col).map_err(PlanBackendError::from)?);
            }
            WriteDistribution::HashPartitioned(syms)
        }
    };
    let publication = match requirements.publication {
        LakeWritePublication::Direct => WritePublication::Direct,
        LakeWritePublication::Atomic => WritePublication::Atomic,
        LakeWritePublication::Staged => WritePublication::Staged,
        LakeWritePublication::InPlaceReplace => WritePublication::InPlaceReplace,
    };
    let extra_effects = CommandEffects {
        session: requirements.extra_effects.session,
        catalog: requirements.extra_effects.catalog,
        data: requirements.extra_effects.data,
        external: requirements.extra_effects.external,
    };
    Ok(CommandPhysicalRequirements {
        required_ordering,
        required_distribution,
        publication,
        extra_effects,
    })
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

pub(crate) fn is_expression_volatile(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    graph
        .expression(expr_id)
        .and_then(|expr| expr.properties.as_ready())
        .is_some_and(|props| props.volatile)
}

pub(crate) fn has_expression_subquery(graph: &PlanGraph, root: ExpressionId) -> bool {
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

pub(crate) fn is_default_expression(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    graph
        .expression(expr_id)
        .is_some_and(|e| matches!(e.kind, ExpressionKind::DefaultColumnValue))
}

pub(crate) fn has_default_expression(graph: &PlanGraph, root: ExpressionId) -> bool {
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
    fn to_expression_scope(self) -> sail_plan_core::graph::ExpressionScope {
        match self {
            MergeScopeKind::Source => sail_plan_core::graph::ExpressionScope::schema(1, None),
            MergeScopeKind::TargetAndSource => sail_plan_core::graph::ExpressionScope {
                inputs: vec![
                    sail_plan_core::graph::ScopeInput::Schema {
                        index: 0,
                        alias: None,
                    },
                    sail_plan_core::graph::ScopeInput::Schema {
                        index: 1,
                        alias: None,
                    },
                ],
            },
        }
    }
}

/// Test helper driving `compile::analyze_expressions` with schema-only bindings.
#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "batched merge expression analysis takes operation, fragment, scopes, and alias metadata"
)]
pub(crate) async fn analyze_scoped_merge_expr_batch(
    op: &mut PlanningOperation,
    fragment: &sail_plan_core::graph::ExpressionFragment,
    scopes: &[MergeScopeKind],
    required_flags: Option<&[bool]>,
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    source_column_aliases: &[(String, String)],
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    source_plan_id: Option<i64>,
) -> PlanServiceResult<Vec<Option<datafusion_expr::Expr>>> {
    use sail_plan_analyzer::analysis::combine_relation_schemas;
    use sail_plan_backend::kernel::{
        build_datafusion_expression_for_schema, build_datafusion_filter_expression,
    };
    use sail_plan_core::graph::{
        DynamicExpressionRole, DynamicExpressionStatus, ExpressionUseContext, RelationSchema,
    };

    use crate::compile::{ExpressionAnalysisItem, ExpressionSchemaBinding, analyze_expressions};
    use crate::error::PlanServiceError;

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
