// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use arrow_schema::Schema;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{Expr, ExprSchemable};
use sail_common::metadata::SAIL_SPARK_UDT_METADATA_KEY;
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_logical_plan::row_level::{evolve_row_level_field, evolved_new_field};
use sail_plan_core::graph::{
    ColumnReference, ExpressionId, ExpressionKind, MergeActionKind, MergeClause, MergeClauseKind,
    PlanGraph, Value,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::symbol_strings;
use crate::services::command::write::assignment::{
    expr_contains_unshadowed_default, is_default_column_expr,
};
use crate::services::command::write::evolution::validate::{
    MergeAssignmentKind, MergePathIndex, resolve_merge_star_fields, validate_merge_added_names,
    validate_merge_field_paths, validate_portable_schema_evolution,
};
use crate::services::command::write::merge::builder::build_merge_read_target;
use crate::services::command::write::merge::clause::{are_merge_names_equal, merge_update_target};
use crate::services::command::write::target::ResolvedWriteTarget;

pub(crate) struct PendingEvolutionAssignment {
    pub key_parts: Vec<String>,
    pub column: String,
    pub path: Vec<String>,
    pub target_exists: bool,
    pub requested: Option<Vec<String>>,
    pub value_id: ExpressionId,
    pub is_insert: bool,
}

pub(crate) enum EvolutionStep {
    Assignment(usize),
    Star { update: bool },
}

pub(crate) struct MergeEvolutionPlan {
    pub steps: Vec<EvolutionStep>,
    pub pending_assignments: Vec<PendingEvolutionAssignment>,
    pub has_insert_star: bool,
}

pub(crate) struct MergeEvolutionTargetContext<'a> {
    pub target_schema: &'a Arc<Schema>,
    pub source_schema: &'a Arc<Schema>,
    pub target_names: &'a [String],
    pub target_alias: Option<&'a str>,
    pub target_table_name: &'a [String],
    pub parsed_target_identifier: &'a [String],
}

struct MergeEvolutionApplyContext<'a> {
    target_schema: &'a Arc<Schema>,
    source_schema: &'a Arc<Schema>,
    aliased_source_df_schema: &'a DFSchema,
    source_column_aliases: &'a [(String, String)],
    source_names: &'a [String],
    config: &'a ServicePlanConfig,
}

/// Builds the evolved target read schema and physical write fields from an already-computed
/// `MergeEvolutionPlan` and its resolved proposal expressions (all analyzed inside the
/// authoritative `PlanGraph`, with zero child operations or temporary graphs).
pub(crate) fn finalize_evolved_merge_target_schema(
    op: &PlanningOperation,
    resolved: &ResolvedWriteTarget,
    source_schema: &Arc<Schema>,
    table_parts: &[String],
    target_alias: Option<&str>,
    plan: &MergeEvolutionPlan,
    resolved_batch: &[Option<Expr>],
) -> PlanServiceResult<(Arc<Schema>, Vec<Field>)> {
    let source_column_aliases: Vec<(String, String)> = source_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            (
                f.name().clone(),
                format!("__sail_merge_src_{i}_{}", f.name()),
            )
        })
        .collect();
    let aliased_source_fields: Vec<Arc<Field>> = source_schema
        .fields()
        .iter()
        .zip(source_column_aliases.iter())
        .map(|(f, (_, alias))| Arc::new(f.as_ref().clone().with_name(alias.clone())))
        .collect();
    let aliased_source_df_schema = DFSchema::try_from(Schema::new(aliased_source_fields))?;
    let source_names: Vec<String> = source_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let target_leaf = table_parts.last().map(String::as_str);
    let mut write_fields: Vec<Field> = resolved
        .schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let apply_ctx = MergeEvolutionApplyContext {
        target_schema: &resolved.schema,
        source_schema,
        aliased_source_df_schema: &aliased_source_df_schema,
        source_column_aliases: &source_column_aliases,
        source_names: &source_names,
        config: &op.config,
    };
    apply_merge_evolution_plan(plan, resolved_batch, &mut write_fields, &apply_ctx)?;
    let reject_small_int = resolved
        .lake_source
        .write_capabilities()
        .rejects_small_int_schema_evolution;
    for index in [MergePathIndex::Canonical, MergePathIndex::Short] {
        let mut paths = HashSet::new();
        for field in &write_fields {
            validate_merge_field_paths(
                field.data_type(),
                field.name(),
                &mut paths,
                index,
                op.config.case_sensitive,
                reject_small_int,
            )?;
        }
    }
    validate_portable_schema_evolution(
        &resolved.schema,
        &write_fields,
        op.plan_context(),
        op.config.case_sensitive,
    )?;
    let resolved_tz = resolve_spark_timezone(&op.config.session_timezone);
    let tz_label = arrow_timezone_label(&resolved_tz);
    let (evolved_target_schema, _) = build_merge_read_target(
        &resolved.schema,
        &write_fields,
        op.config.case_sensitive,
        &tz_label,
    )?;
    let target_qual = target_alias.or(target_leaf);
    let has_struct_child = |schema: &Schema, parent: &str, child: &str| {
        schema
            .fields()
            .iter()
            .find(|f| are_merge_names_equal(f.name(), parent, op.config.case_sensitive))
            .is_some_and(|f| {
                if let DataType::Struct(children) = f.data_type() {
                    children
                        .iter()
                        .any(|c| are_merge_names_equal(c.name(), child, op.config.case_sensitive))
                } else {
                    false
                }
            })
    };
    let read_fields: Vec<Arc<Field>> = evolved_target_schema
        .fields()
        .iter()
        .filter_map(|field| {
            let in_original = resolved.schema.fields().iter().any(|orig| {
                are_merge_names_equal(orig.name(), field.name(), op.config.case_sensitive)
            });
            if in_original {
                return Some(Arc::clone(field));
            }
            let shadowed_by_struct = target_qual.is_some_and(|qual| {
                has_struct_child(&resolved.schema, qual, field.name())
                    || has_struct_child(source_schema, qual, field.name())
            });
            if shadowed_by_struct {
                return None;
            }
            let mut meta = field.metadata().clone();
            meta.insert(
                "__sail_merge_evolved_target".to_string(),
                "true".to_string(),
            );
            Some(Arc::new(field.as_ref().clone().with_metadata(meta)))
        })
        .collect();
    Ok((Arc::new(Schema::new(read_fields)), write_fields))
}

pub(crate) fn plan_merge_evolution_steps(
    graph: &PlanGraph,
    clauses: &[MergeClause],
    ctx: &MergeEvolutionTargetContext<'_>,
    config: &ServicePlanConfig,
) -> PlanServiceResult<MergeEvolutionPlan> {
    let mut ordered: Vec<&MergeClause> = clauses.iter().collect();
    ordered.sort_by_key(|clause| match clause.kind {
        MergeClauseKind::Matched => 0u8,
        MergeClauseKind::NotMatchedByTarget => 1u8,
        MergeClauseKind::NotMatchedBySource => 2u8,
    });
    let has_insert_star = ordered.iter().any(|clause| {
        matches!(
            (clause.kind, &clause.action),
            (
                MergeClauseKind::NotMatchedByTarget,
                MergeActionKind::InsertAll
            )
        )
    });

    let mut steps: Vec<EvolutionStep> = Vec::new();
    let mut pending_assignments: Vec<PendingEvolutionAssignment> = Vec::new();
    let mut expanded_star = false;
    for clause in ordered {
        let (assignments, is_insert): (Vec<(Vec<String>, ExpressionId)>, bool) =
            match (clause.kind, &clause.action) {
                (MergeClauseKind::Matched, MergeActionKind::UpdateSet(assignments)) => {
                    let mut out = Vec::with_capacity(assignments.len());
                    for a in assignments {
                        out.push((symbol_strings(graph, a.column.parts())?, a.value));
                    }
                    (out, false)
                }
                (
                    MergeClauseKind::NotMatchedByTarget,
                    MergeActionKind::InsertColumns { columns, values },
                ) => {
                    let mut out = Vec::with_capacity(columns.len());
                    for (col_syms, &val_id) in columns.iter().zip(values.iter()) {
                        out.push((symbol_strings(graph, col_syms.parts())?, val_id));
                    }
                    (out, true)
                }
                (MergeClauseKind::Matched, MergeActionKind::UpdateAll)
                | (MergeClauseKind::NotMatchedByTarget, MergeActionKind::InsertAll)
                    if !expanded_star =>
                {
                    steps.push(EvolutionStep::Star {
                        update: clause.kind == MergeClauseKind::Matched,
                    });
                    expanded_star = true;
                    continue;
                }
                _ => continue,
            };

        for (key_parts, value_id) in assignments {
            let (column, path, _) = merge_update_target(
                &key_parts,
                ctx.target_alias,
                ctx.target_table_name,
                ctx.parsed_target_identifier,
                ctx.target_names,
                ctx.target_schema,
                None,
                config.case_sensitive,
            )?;
            let target_exists = ctx
                .target_schema
                .fields()
                .iter()
                .find(|f| are_merge_names_equal(f.name(), &column, config.case_sensitive))
                .and_then(|f| merge_nested_type(f, &path, config.case_sensitive))
                .is_some();
            let reference = match graph.expression(value_id).map(|e| &e.kind) {
                Some(ExpressionKind::Alias(a)) => a.expression,
                _ => value_id,
            };
            if target_exists && !is_merge_schema_proposal_expr(graph, reference) {
                continue;
            }
            if !target_exists
                && !path.is_empty()
                && !is_merge_schema_proposal_expr(graph, reference)
            {
                let full_name = std::iter::once(column.as_str())
                    .chain(path.iter().map(String::as_str))
                    .collect::<Vec<_>>()
                    .join(".");
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot resolve MERGE target column `{full_name}`"
                )));
            }
            let scope_schemas: Vec<&Schema> = if is_insert {
                vec![ctx.source_schema.as_ref()]
            } else {
                vec![ctx.target_schema.as_ref(), ctx.source_schema.as_ref()]
            };
            if is_default_column_expr(graph, value_id, &scope_schemas, config.case_sensitive) {
                if !target_exists {
                    let full_name = std::iter::once(column.as_str())
                        .chain(path.iter().map(String::as_str))
                        .collect::<Vec<_>>()
                        .join(".");
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Cannot resolve MERGE target column `{full_name}`"
                    )));
                }
                continue;
            }
            if expr_contains_unshadowed_default(
                graph,
                value_id,
                &scope_schemas,
                config.case_sensitive,
            ) {
                return Err(PlanServiceError::InvalidInput(
                    "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                        .to_string(),
                ));
            }
            let requested = extract_requested_path(graph, reference);
            let idx = pending_assignments.len();
            pending_assignments.push(PendingEvolutionAssignment {
                key_parts,
                column,
                path,
                target_exists,
                requested,
                value_id,
                is_insert,
            });
            steps.push(EvolutionStep::Assignment(idx));
        }
    }

    Ok(MergeEvolutionPlan {
        steps,
        pending_assignments,
        has_insert_star,
    })
}

fn apply_merge_evolution_plan(
    plan: &MergeEvolutionPlan,
    resolved_batch: &[Option<Expr>],
    fields: &mut Vec<Field>,
    ctx: &MergeEvolutionApplyContext<'_>,
) -> PlanServiceResult<()> {
    for step in &plan.steps {
        match step {
            EvolutionStep::Star { update } => {
                let star_kind = MergeAssignmentKind::Star {
                    update: *update,
                    insert: plan.has_insert_star,
                };
                resolve_merge_star_fields(
                    fields,
                    ctx.source_schema,
                    ctx.source_names,
                    true,
                    Some((ctx.target_schema.as_ref(), star_kind)),
                    ctx.config,
                )?;
            }
            EvolutionStep::Assignment(idx) => {
                let Some(resolved_value) = resolved_batch.get(*idx).and_then(Option::as_ref) else {
                    continue;
                };
                let item = &plan.pending_assignments[*idx];
                evolve_merge_assignment(fields, item, resolved_value, ctx)?;
            }
        }
    }
    Ok(())
}

fn evolve_merge_assignment(
    fields: &mut Vec<Field>,
    item: &PendingEvolutionAssignment,
    value: &Expr,
    ctx: &MergeEvolutionApplyContext<'_>,
) -> PlanServiceResult<()> {
    let column = item.column.as_str();
    let path = item.path.as_slice();
    let requested_key = item.key_parts.as_slice();
    let requested = item.requested.as_deref();
    let case_sensitive = ctx.config.case_sensitive;
    let original_field = ctx
        .target_schema
        .fields()
        .iter()
        .find(|f| are_merge_names_equal(f.name(), column, case_sensitive));
    let target_type = original_field.and_then(|f| merge_nested_type(f, path, case_sensitive));
    let mut requested_key_iter = requested_key.iter().rev();
    let mut requested_iter = requested.unwrap_or_default().iter().rev();
    let mut exact_target = true;
    let value = match value {
        Expr::Alias(alias) if !path.is_empty() => alias.expr.as_ref(),
        _ => value,
    };
    let source = path.iter().rev().try_fold(value, |source, part| {
        let Expr::ScalarFunction(function) = source else {
            return None;
        };
        let [child, Expr::Literal(ScalarValue::Utf8(Some(name)), _)] = function.args.as_slice()
        else {
            return None;
        };
        let key = requested_key_iter.next()?.as_str();
        exact_target &= key == part;
        let req_part = requested_iter.next().map_or(name.as_str(), String::as_str);
        (function.func.inner().is::<GetFieldFunc>()
            && req_part == key
            && are_merge_names_equal(name, part, case_sensitive))
        .then_some(child)
    });
    let root = requested_key_iter.next().map_or(column, String::as_str);
    exact_target &= root == column;
    let source_index =
        match source {
            Some(Expr::Column(src_col)) => ctx.source_column_aliases.iter().enumerate().find_map(
                |(idx, (orig_name, alias))| {
                    (alias == &src_col.name
                        && are_merge_names_equal(orig_name, column, case_sensitive)
                        && requested_iter
                            .next()
                            .map_or(orig_name.as_str(), String::as_str)
                            == root)
                        .then_some(idx)
                },
            ),
            _ => None,
        };
    let Some(source_index) = source_index else {
        if target_type.is_none() {
            let name = std::iter::once(column)
                .chain(path.iter().map(String::as_str))
                .collect::<Vec<_>>()
                .join(".");
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve MERGE target column `{name}`"
            )));
        }
        return Ok(());
    };
    let data_type = value.get_type(ctx.aliased_source_df_schema)?;
    validate_merge_field_paths(
        &data_type,
        column,
        &mut HashSet::new(),
        MergePathIndex::Source,
        case_sensitive,
        false,
    )?;
    let source_leaf = path
        .iter()
        .try_fold(ctx.source_schema.field(source_index), |field, part| {
            let DataType::Struct(children) = field.data_type() else {
                return None;
            };
            children
                .iter()
                .find(|child| are_merge_names_equal(child.name(), part, case_sensitive))
                .map(Arc::as_ref)
        });
    let leaf_metadata = source_leaf
        .map(preserve_logical_type_metadata)
        .unwrap_or_default();
    let candidate = if let Some((last, parents)) = path.split_last() {
        let mut field = Field::new(last, data_type, true).with_metadata(leaf_metadata);
        for part in parents.iter().rev() {
            field = Field::new(part, DataType::Struct(vec![field].into()), true);
        }
        Field::new(column, DataType::Struct(vec![field].into()), true)
    } else {
        Field::new(column, data_type, true).with_metadata(leaf_metadata)
    };
    if let Some(field) = fields
        .iter_mut()
        .find(|f| are_merge_names_equal(f.name(), column, case_sensitive))
    {
        if let Some(initial) = original_field {
            if !exact_target
                && evolve_row_level_field(initial, &candidate, case_sensitive, true)?.data_type()
                    != initial.data_type()
            {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot change column type for a differently cased field in `{column}`"
                )));
            }
            validate_merge_added_names(
                initial.data_type(),
                field.data_type(),
                candidate.data_type(),
                case_sensitive,
            )?;
        } else if field.name() != column {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE field `{column}`"
            )));
        }
        *field = evolve_row_level_field(field, &candidate, case_sensitive, true)?;
    } else {
        fields.push(evolved_new_field(&candidate));
    }
    Ok(())
}

fn is_merge_schema_proposal_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(_)) => true,
        ExpressionKind::ExtractValue { child, .. } => is_merge_schema_proposal_expr(graph, *child),
        ExpressionKind::GetStructField(g) => is_merge_schema_proposal_expr(graph, g.expression),
        _ => false,
    }
}

fn extract_requested_path(graph: &PlanGraph, expr_id: ExpressionId) -> Option<Vec<String>> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            let mut parts = Vec::with_capacity(u.qualifier.len() + 1);
            for &q in &u.qualifier {
                parts.push(graph.symbols().get(q)?.to_string());
            }
            parts.push(graph.symbols().get(u.name)?.to_string());
            Some(parts)
        }
        ExpressionKind::ExtractValue { child, extraction } => {
            let ext = graph.expression(*extraction)?;
            let ExpressionKind::Literal(tv) = &ext.kind else {
                return None;
            };
            let vid = tv.value?;
            let Value::Utf8(sym) = graph.values().get(vid)? else {
                return None;
            };
            let part = graph.symbols().get(*sym)?.to_string();
            let mut base = extract_requested_path(graph, *child)?;
            base.push(part);
            Some(base)
        }
        ExpressionKind::GetStructField(g) => {
            let part = graph.symbols().get(g.field_name)?.to_string();
            let mut base = extract_requested_path(graph, g.expression)?;
            base.push(part);
            Some(base)
        }
        _ => None,
    }
}

fn preserve_logical_type_metadata(source: &Field) -> HashMap<String, String> {
    source
        .metadata()
        .iter()
        .filter(|(key, _)| {
            matches!(
                key.as_str(),
                "ARROW:extension:name" | "ARROW:extension:metadata" | SAIL_SPARK_UDT_METADATA_KEY
            )
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn merge_nested_type<'a>(
    field: &'a Field,
    path: &[String],
    case_sensitive: bool,
) -> Option<&'a DataType> {
    path.iter().try_fold(field.data_type(), |data_type, part| {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        fields
            .iter()
            .find(|child| are_merge_names_equal(child.name(), part, case_sensitive))
            .map(|child| child.data_type())
    })
}
