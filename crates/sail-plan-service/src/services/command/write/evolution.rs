// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::ExprSchemable;
use sail_common::metadata::SAIL_SPARK_UDT_METADATA_KEY;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    MergeMatchedAction, MergeMatchedClause, MergeNotMatchedBySourceAction,
    MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction, MergeNotMatchedByTargetClause,
};
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_logical_plan::row_level::{
    StructFieldAlignment, align_row_level_value, evolve_row_level_field, evolved_new_field,
};
use sail_plan_core::graph::{
    ColumnReference, ExpressionId, ExpressionKind, MergeActionKind, MergeClause, MergeClauseKind,
    PlanGraph, Value,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::symbol_strings;
use crate::services::command::write::assignment::{
    expr_contains_unshadowed_default, is_default_column_expr, list_element_field, map_fields,
    validate_store_assignment_type_with_evolution,
};
use crate::services::command::write::merge::clause::{
    are_merge_names_equal, merge_name_key, merge_update_target,
};
use crate::services::command::write::merge::preparation::build_merge_read_target;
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

/// Builds the evolved target read schema and physical write fields from an already-computed
/// `MergeEvolutionPlan` and its resolved proposal expressions (all analyzed inside the
/// authoritative `PlanGraph`, with zero child operations or temporary graphs).
pub(crate) fn finalize_evolved_merge_target_schema(
    op: &PlanningOperation,
    resolved: &ResolvedWriteTarget,
    source_schema: &Arc<arrow_schema::Schema>,
    table_parts: &[String],
    target_alias: Option<&str>,
    plan: &MergeEvolutionPlan,
    resolved_batch: &[Option<datafusion_expr::Expr>],
) -> PlanServiceResult<(Arc<arrow_schema::Schema>, Vec<Field>)> {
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
    let aliased_source_df_schema =
        DFSchema::try_from(arrow_schema::Schema::new(aliased_source_fields))?;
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
    apply_merge_evolution_plan(
        plan,
        resolved_batch,
        &mut write_fields,
        &resolved.schema,
        source_schema,
        &aliased_source_df_schema,
        &source_column_aliases,
        &source_names,
        &op.config,
    )?;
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
    let has_struct_child = |schema: &arrow_schema::Schema, parent: &str, child: &str| {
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
    Ok((
        Arc::new(arrow_schema::Schema::new(read_fields)),
        write_fields,
    ))
}

#[derive(Clone, Copy)]
pub(crate) enum MergePathIndex {
    Source,
    Canonical,
    Short,
}

#[derive(Clone, Copy)]
pub(crate) enum MergeAssignmentKind {
    Star { update: bool, insert: bool },
    Explicit,
}

#[derive(Clone, Copy)]
pub(crate) struct MergeEvolutionAssignment {
    pub kind: MergeAssignmentKind,
    pub allow_missing_fields: bool,
}

pub(crate) fn is_merge_schema_proposal_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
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

pub(crate) fn extract_requested_path(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Vec<String>> {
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

pub(crate) fn preserve_logical_type_metadata(source: &Field) -> HashMap<String, String> {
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

fn validate_merge_added_names(
    original: &DataType,
    current: &DataType,
    candidate: &DataType,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let (DataType::Struct(old), DataType::Struct(fields), DataType::Struct(incoming)) =
        (original, current, candidate)
    else {
        return Ok(());
    };
    for child in incoming {
        let Some(existing) = fields
            .iter()
            .find(|f| are_merge_names_equal(f.name(), child.name(), case_sensitive))
        else {
            continue;
        };
        if let Some((_, initial)) = old.find(existing.name()) {
            validate_merge_added_names(
                initial.data_type(),
                existing.data_type(),
                child.data_type(),
                case_sensitive,
            )?;
        } else if existing.name() != child.name() {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE fields `{}` and `{}`",
                existing.name(),
                child.name()
            )));
        }
    }
    Ok(())
}

fn remap_portable_field_types(
    field: &sail_plan_core::graph::Field,
    dt_map: &[sail_plan_core::graph::DataTypeId],
) -> sail_plan_core::graph::Field {
    let mut mapped = field.clone();
    if let Some(&new_dt) = dt_map.get(field.data_type.0 as usize) {
        mapped.data_type = new_dt;
    }
    mapped
}

fn remap_portable_data_type(
    dt: sail_plan_core::graph::DataType,
    dt_map: &[sail_plan_core::graph::DataTypeId],
) -> sail_plan_core::graph::DataType {
    use sail_plan_core::graph::DataType as PortableType;
    match dt {
        PortableType::List { item } => PortableType::List {
            item: remap_portable_field_types(&item, dt_map),
        },
        PortableType::LargeList { item } => PortableType::LargeList {
            item: remap_portable_field_types(&item, dt_map),
        },
        PortableType::FixedSizeList { item, length } => PortableType::FixedSizeList {
            item: remap_portable_field_types(&item, dt_map),
            length,
        },
        PortableType::Struct { fields } => PortableType::Struct {
            fields: fields
                .iter()
                .map(|f| remap_portable_field_types(f, dt_map))
                .collect(),
        },
        PortableType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => PortableType::Map {
            entry_name,
            key: remap_portable_field_types(&key, dt_map),
            value: remap_portable_field_types(&value, dt_map),
            keys_sorted,
        },
        PortableType::Dictionary { key, value } => PortableType::Dictionary {
            key: dt_map.get(key.0 as usize).copied().unwrap_or(key),
            value: dt_map.get(value.0 as usize).copied().unwrap_or(value),
        },
        PortableType::Union { fields, mode } => PortableType::Union {
            fields: fields
                .into_iter()
                .map(|uf| sail_plan_core::graph::UnionField {
                    tag: uf.tag,
                    field: remap_portable_field_types(&uf.field, dt_map),
                })
                .collect(),
            mode,
        },
        other => other,
    }
}

fn validate_portable_schema_evolution(
    target_schema: &arrow_schema::Schema,
    proposed_fields: &[Field],
    plan_context: sail_plan_core::graph::PlanContext,
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let mut graph = sail_plan_core::graph::PlanGraph::from_empty(
        plan_context,
        true,
        sail_plan_core::graph::Origin::none(),
    );
    let proposed_schema = arrow_schema::Schema::new(
        proposed_fields
            .iter()
            .cloned()
            .map(Arc::new)
            .collect::<Vec<_>>(),
    );
    let mut symbols = sail_plan_core::graph::SymbolTable::new();
    let mut data_types = Vec::new();
    let target_portable =
        sail_plan_backend::arrow::schema_from_arrow(&mut symbols, &mut data_types, target_schema)?;
    let proposed_portable = sail_plan_backend::arrow::schema_from_arrow(
        &mut symbols,
        &mut data_types,
        &proposed_schema,
    )?;
    for i in 0..symbols.len() {
        let sym = sail_plan_core::graph::SymbolId(i as u32);
        if let Some(text) = symbols.get(sym) {
            graph
                .intern_symbol(text)
                .map_err(|e| PlanServiceError::Backend(e.into()))?;
        }
    }
    let mut dt_map = Vec::with_capacity(data_types.len());
    for dt in data_types {
        let remapped = remap_portable_data_type(dt, &dt_map);
        let new_id = graph
            .add_data_type(remapped)
            .map_err(|e| PlanServiceError::Backend(e.into()))?;
        dt_map.push(new_id);
    }
    let target_fields: Vec<sail_plan_core::graph::Field> = target_portable
        .fields
        .iter()
        .map(|f| remap_portable_field_types(f, &dt_map))
        .collect();
    let proposed_portable_fields: Vec<sail_plan_core::graph::Field> = proposed_portable
        .fields
        .iter()
        .map(|f| remap_portable_field_types(f, &dt_map))
        .collect();
    let _ = sail_plan_analyzer::analysis::evolve_target_schema(
        &mut graph,
        &target_fields,
        &proposed_portable_fields,
        case_sensitive,
        true,
    )
    .map_err(|e| PlanServiceError::Backend(e.into()))?;
    Ok(())
}

pub(crate) fn validate_merge_field_paths(
    data_type: &DataType,
    path: &str,
    seen: &mut HashSet<String>,
    index: MergePathIndex,
    case_sensitive: bool,
    reject_small_int: bool,
) -> PlanServiceResult<()> {
    if reject_small_int
        && matches!(index, MergePathIndex::Canonical)
        && matches!(data_type, DataType::Int8 | DataType::Int16)
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot add Iceberg MERGE column `{path}` with type {data_type}. Cast the source field to INT"
        )));
    }
    if !seen.insert(merge_name_key(path, case_sensitive)) {
        return Err(PlanServiceError::InvalidInput(format!(
            "Ambiguous source column `{path}` for MERGE schema evolution"
        )));
    }
    let data_type = if matches!(index, MergePathIndex::Short) {
        list_element_field(data_type)
            .map(|f| f.data_type())
            .or_else(|| map_fields(data_type).map(|(_, value)| value.data_type()))
            .filter(|ty| matches!(ty, DataType::Struct(_)))
            .unwrap_or(data_type)
    } else {
        data_type
    };
    if let DataType::Struct(fields) = data_type {
        for field in fields {
            validate_merge_field_paths(
                field.data_type(),
                &format!("{path}.{}", field.name()),
                seen,
                index,
                case_sensitive,
                reject_small_int,
            )?;
        }
    } else if let Some(element) = list_element_field(data_type) {
        validate_merge_field_paths(
            element.data_type(),
            &format!("{path}.element"),
            seen,
            index,
            case_sensitive,
            reject_small_int,
        )?;
    } else if let Some((key, value)) = map_fields(data_type) {
        validate_merge_field_paths(
            key.data_type(),
            &format!("{path}.key"),
            seen,
            index,
            case_sensitive,
            reject_small_int,
        )?;
        validate_merge_field_paths(
            value.data_type(),
            &format!("{path}.value"),
            seen,
            index,
            case_sensitive,
            reject_small_int,
        )?;
    }
    Ok(())
}

pub(crate) fn resolve_merge_star_fields(
    fields: &mut Vec<Field>,
    source_schema: &arrow_schema::Schema,
    source_names: &[String],
    with_schema_evolution: bool,
    evolution: Option<(&arrow_schema::Schema, MergeAssignmentKind)>,
    config: &ServicePlanConfig,
) -> PlanServiceResult<()> {
    let (original, star_kind) = evolution.unzip();
    let widen_types = original.is_some();
    if widen_types {
        let mut seen = HashSet::with_capacity(source_names.len());
        for (name, field) in source_names.iter().zip(source_schema.fields()) {
            validate_merge_field_paths(
                field.data_type(),
                name,
                &mut seen,
                MergePathIndex::Source,
                config.case_sensitive,
                false,
            )?;
        }
    }
    for (index, target_field) in fields.iter_mut().enumerate() {
        let Some(source_index) = source_names.iter().position(|source_name| {
            are_merge_names_equal(source_name, target_field.name(), config.case_sensitive)
        }) else {
            if with_schema_evolution
                || ColumnFeatures::from_field(target_field)
                    .generation_expression()
                    .is_some()
                || ColumnFeatures::from_field(target_field)
                    .identity()
                    .is_some()
            {
                continue;
            }
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve source column `{}` for MERGE * action without schema evolution",
                target_field.name()
            )));
        };
        let source_field = source_schema.field(source_index);
        if original.is_some_and(|schema| index >= schema.fields().len())
            && &source_names[source_index] != target_field.name()
        {
            return Err(PlanServiceError::InvalidInput(format!(
                "Ambiguous new MERGE field `{}`",
                target_field.name()
            )));
        }
        if with_schema_evolution
            && (!widen_types || &source_names[source_index] == target_field.name())
        {
            if let Some(initial) = original.and_then(|schema| schema.fields().get(index)) {
                validate_merge_added_names(
                    initial.data_type(),
                    target_field.data_type(),
                    source_field.data_type(),
                    config.case_sensitive,
                )?;
            }
            *target_field = evolve_row_level_field(
                target_field,
                source_field,
                config.case_sensitive,
                widen_types,
            )?;
        }
        validate_store_assignment_type_with_evolution(
            source_field.data_type(),
            target_field.data_type(),
            target_field.name(),
            config,
            star_kind.map(|kind| MergeEvolutionAssignment {
                kind,
                allow_missing_fields: config.merge_nested_type_coercion,
            }),
        )?;
    }
    if with_schema_evolution {
        for (name, field) in source_names.iter().zip(source_schema.fields()) {
            if !fields
                .iter()
                .any(|target| are_merge_names_equal(target.name(), name, config.case_sensitive))
            {
                let added = if widen_types {
                    evolved_new_field(field)
                } else {
                    field.as_ref().clone().with_nullable(true)
                };
                fields.push(added.with_name(name));
            }
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "schema evolution passes target, source, policy, and clause contexts together"
)]
pub(crate) fn plan_merge_evolution_steps(
    graph: &PlanGraph,
    clauses: &[MergeClause],
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    target_names: &[String],
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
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
                target_alias,
                target_table_name,
                parsed_target_identifier,
                target_names,
                target_schema,
                None,
                config.case_sensitive,
            )?;
            let target_exists = target_schema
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
            let scope_schemas: Vec<&arrow_schema::Schema> = if is_insert {
                vec![source_schema.as_ref()]
            } else {
                vec![target_schema.as_ref(), source_schema.as_ref()]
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

#[expect(
    clippy::too_many_arguments,
    reason = "schema evolution passes target, source, policy, and clause contexts together"
)]
pub(crate) fn apply_merge_evolution_plan(
    plan: &MergeEvolutionPlan,
    resolved_batch: &[Option<datafusion_expr::Expr>],
    fields: &mut Vec<Field>,
    target_schema: &Arc<arrow_schema::Schema>,
    source_schema: &Arc<arrow_schema::Schema>,
    aliased_source_df_schema: &DFSchema,
    source_column_aliases: &[(String, String)],
    source_names: &[String],
    config: &ServicePlanConfig,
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
                    source_schema,
                    source_names,
                    true,
                    Some((target_schema.as_ref(), star_kind)),
                    config,
                )?;
            }
            EvolutionStep::Assignment(idx) => {
                let Some(resolved_value) = resolved_batch.get(*idx).and_then(Option::as_ref) else {
                    continue;
                };
                let item = &plan.pending_assignments[*idx];
                evolve_merge_assignment(
                    fields,
                    &item.column,
                    &item.path,
                    resolved_value,
                    &item.key_parts,
                    item.requested.as_deref(),
                    target_schema,
                    source_schema,
                    aliased_source_df_schema,
                    source_column_aliases,
                    config.case_sensitive,
                )?;
            }
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "schema evolution passes target, source, policy, and clause contexts together"
)]
pub(crate) fn evolve_merge_assignment(
    fields: &mut Vec<Field>,
    column: &str,
    path: &[String],
    value: &datafusion_expr::Expr,
    requested_key: &[String],
    requested: Option<&[String]>,
    target_schema: &arrow_schema::Schema,
    source_schema: &arrow_schema::Schema,
    aliased_source_df_schema: &DFSchema,
    source_column_aliases: &[(String, String)],
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let original_field = target_schema
        .fields()
        .iter()
        .find(|f| are_merge_names_equal(f.name(), column, case_sensitive));
    let target_type = original_field.and_then(|f| merge_nested_type(f, path, case_sensitive));
    let mut requested_key_iter = requested_key.iter().rev();
    let mut requested_iter = requested.unwrap_or_default().iter().rev();
    let mut exact_target = true;
    let value = match value {
        datafusion_expr::Expr::Alias(alias) if !path.is_empty() => alias.expr.as_ref(),
        _ => value,
    };
    let source = path.iter().rev().try_fold(value, |source, part| {
        let datafusion_expr::Expr::ScalarFunction(function) = source else {
            return None;
        };
        let [
            child,
            datafusion_expr::Expr::Literal(ScalarValue::Utf8(Some(name)), _),
        ] = function.args.as_slice()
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
    let source_index = match source {
        Some(datafusion_expr::Expr::Column(src_col)) => source_column_aliases
            .iter()
            .enumerate()
            .find_map(|(idx, (orig_name, alias))| {
                (alias == &src_col.name
                    && are_merge_names_equal(orig_name, column, case_sensitive)
                    && requested_iter
                        .next()
                        .map_or(orig_name.as_str(), String::as_str)
                        == root)
                    .then_some(idx)
            }),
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
    let data_type = value.get_type(aliased_source_df_schema)?;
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
        .try_fold(source_schema.field(source_index), |field, part| {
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

#[expect(
    clippy::too_many_arguments,
    reason = "schema evolution passes target, source, policy, and clause contexts together"
)]
pub(crate) fn validate_and_align_explicit_merge_assignment_types(
    matched_clauses: &mut [MergeMatchedClause],
    not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
    not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
    merge_schema: &DFSchema,
    target_schema: &DFSchema,
    source_schema: &DFSchema,
    original_target_arrow: &arrow_schema::Schema,
    evolved: Option<&[Field]>,
    allow_delta_new_explicit_columns: bool,
    config: &ServicePlanConfig,
    tz_label: &str,
) -> PlanServiceResult<()> {
    let align_assignment = |column: &str,
                            value: &mut datafusion_expr::Expr,
                            value_schema: &DFSchema|
     -> PlanServiceResult<()> {
        let field = match evolved {
            Some(fields) => fields
                .iter()
                .find(|f| are_merge_names_equal(f.name(), column, config.case_sensitive)),
            None => original_target_arrow
                .fields()
                .iter()
                .find(|f| are_merge_names_equal(f.name(), column, config.case_sensitive))
                .map(Arc::as_ref),
        };
        let Some(field) = field else {
            if allow_delta_new_explicit_columns {
                return Ok(());
            }
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve MERGE target column `{column}`"
            )));
        };
        let write_type = value.get_type(value_schema)?;
        validate_store_assignment_type_with_evolution(
            &write_type,
            field.data_type(),
            column,
            config,
            evolved.map(|_| MergeEvolutionAssignment {
                kind: MergeAssignmentKind::Explicit,
                allow_missing_fields: config.merge_nested_type_coercion,
            }),
        )?;
        *value = align_row_level_value(
            value.clone(),
            &write_type,
            field.data_type(),
            config.case_sensitive,
            if evolved.is_some() {
                StructFieldAlignment::Evolve
            } else {
                StructFieldAlignment::Exact
            },
            tz_label,
        )?;
        Ok(())
    };

    for clause in matched_clauses {
        if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
            for assignment in assignments {
                align_assignment(&assignment.column, &mut assignment.value, merge_schema)?;
            }
        }
    }
    for clause in not_matched_by_source_clauses {
        if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
            for assignment in assignments {
                align_assignment(&assignment.column, &mut assignment.value, target_schema)?;
            }
        }
    }
    for clause in not_matched_by_target_clauses {
        if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } = &mut clause.action
        {
            for (column, value) in columns.iter().zip(values.iter_mut()) {
                align_assignment(column, value, source_schema)?;
            }
        }
    }
    Ok(())
}
