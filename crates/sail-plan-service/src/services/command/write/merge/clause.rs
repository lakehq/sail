// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::{Expr, lit};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::MergeAssignment;
use sail_logical_plan::row_level::rebuild_row_level_struct;
use sail_plan_core::graph::{Assignment, MergeClause, MergeClauseKind, PlanGraph, RelationSchema};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::symbol_strings;
use crate::services::command::write::assignment::{
    DefaultColumnContext, build_write_graph_expr, resolve_default_column_from_analyzed,
};
use crate::services::command::write::merge::preparation::bind_merge_expression;
use crate::services::command::write::{has_default_expression, is_default_expression};

type GroupedMergeAssignments = Vec<(String, Vec<(Vec<String>, Expr)>)>;

#[expect(
    clippy::too_many_arguments,
    reason = "merge assignment construction requires operation, graph, schemas, and alignment policies"
)]
pub(crate) fn build_merge_update_assignments(
    op: &PlanningOperation,
    graph: &PlanGraph,
    assignments: &[Assignment],
    original_target_schema: &Arc<arrow_schema::Schema>,
    evolved_target_schema: &Arc<arrow_schema::Schema>,
    scope_arrow_schema: &Arc<arrow_schema::Schema>,
    scope_rel_schema: &RelationSchema,
    write_fields: &[Field],
    evolved_target_names: &[String],
    target_bindings: &HashMap<String, datafusion_expr::Expr>,
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    iceberg_evolution: bool,
    with_schema_evolution: bool,
    analyzed_defaults: &HashMap<String, datafusion_expr::Expr>,
) -> PlanServiceResult<Vec<MergeAssignment>> {
    let mut groups: GroupedMergeAssignments = Vec::new();
    for assignment in assignments {
        let parts = symbol_strings(graph, assignment.column.parts())?;
        let (target_col, path, found_in_schema) = merge_update_target(
            &parts,
            target_alias,
            target_table_name,
            parsed_target_identifier,
            evolved_target_names,
            original_target_schema,
            Some(write_fields),
            op.config.case_sensitive,
        )?;
        if !found_in_schema && (iceberg_evolution || !with_schema_evolution) {
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve MERGE target column `{target_col}`"
            )));
        }
        let val = if path.is_empty() && is_default_expression(graph, assignment.value) {
            if let Ok(field) = evolved_target_schema.field_with_name(&target_col) {
                resolve_default_column_from_analyzed(
                    field,
                    analyzed_defaults,
                    DefaultColumnContext::MergeUpdate,
                )?
            } else {
                lit(ScalarValue::Null)
            }
        } else if has_default_expression(graph, assignment.value) {
            return Err(PlanServiceError::InvalidInput(
                "DEFAULT can only be used as a standalone expression, not inside a complex expression"
                    .to_string(),
            ));
        } else {
            build_write_graph_expr(
                op,
                graph,
                assignment.value,
                scope_arrow_schema,
                scope_rel_schema,
                None,
            )?
        };
        let val = bind_merge_expression(val, target_bindings)?;

        if let Some((_, list)) = groups
            .iter_mut()
            .find(|(name, _)| are_merge_names_equal(name, &target_col, op.config.case_sensitive))
        {
            if list.iter().any(|(other, _)| {
                other
                    .iter()
                    .zip(&path)
                    .all(|(a, b)| are_merge_names_equal(a, b, op.config.case_sensitive))
            }) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Multiple assignments for MERGE target column `{target_col}`"
                )));
            }
            list.push((path, val));
        } else {
            groups.push((target_col, vec![(path, val)]));
        }
    }

    let mut out = Vec::with_capacity(groups.len());
    for (column, col_assignments) in groups {
        let value = if let [(path, val)] = col_assignments.as_slice()
            && path.is_empty()
        {
            val.clone()
        } else {
            let idx = evolved_target_names
                .iter()
                .position(|n| are_merge_names_equal(n, &column, op.config.case_sensitive))
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "Cannot resolve MERGE target column `{column}`"
                    ))
                })?;
            let data_type = write_fields.get(idx).map_or_else(
                || evolved_target_schema.field(idx).data_type(),
                Field::data_type,
            );
            let target_col_expr = bind_merge_expression(
                datafusion_expr::Expr::Column(Column::from_name(
                    evolved_target_schema.field(idx).name(),
                )),
                target_bindings,
            )?;
            rebuild_row_level_struct(target_col_expr, data_type, &col_assignments)?
        };
        out.push(MergeAssignment { column, value });
    }
    Ok(out)
}

pub(crate) fn are_merge_names_equal(left: &str, right: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        left == right
    } else {
        left.eq_ignore_ascii_case(right)
    }
}

pub(crate) fn merge_name_key(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_string()
    } else {
        name.to_ascii_lowercase()
    }
}

pub(crate) fn validate_merge_clause_order(clauses: &[MergeClause]) -> PlanServiceResult<()> {
    let mut matched_unconditional = false;
    let mut not_matched_by_source_unconditional = false;
    let mut not_matched_by_target_unconditional = false;

    for clause in clauses {
        match clause.kind {
            MergeClauseKind::Matched => {
                if matched_unconditional {
                    return Err(PlanServiceError::InvalidInput(
                        "[NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION] When there are more than one MATCHED clauses in a MERGE statement, only the last MATCHED clause can omit the condition.".to_string(),
                    ));
                }
                matched_unconditional = clause.condition.is_none();
            }
            MergeClauseKind::NotMatchedBySource => {
                if not_matched_by_source_unconditional {
                    return Err(PlanServiceError::InvalidInput(
                        "[NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED BY SOURCE clauses in a MERGE statement, only the last NOT MATCHED BY SOURCE clause can omit the condition.".to_string(),
                    ));
                }
                not_matched_by_source_unconditional = clause.condition.is_none();
            }
            MergeClauseKind::NotMatchedByTarget => {
                if not_matched_by_target_unconditional {
                    return Err(PlanServiceError::InvalidInput(
                        "[NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION] When there are more than one NOT MATCHED [BY TARGET] clauses in a MERGE statement, only the last NOT MATCHED [BY TARGET] clause can omit the condition.".to_string(),
                    ));
                }
                not_matched_by_target_unconditional = clause.condition.is_none();
            }
        }
    }
    Ok(())
}

pub(crate) fn merge_catalog_default_metadata(
    inferred: &Arc<arrow_schema::Schema>,
    catalog: &Arc<arrow_schema::Schema>,
    case_sensitive: bool,
) -> Arc<arrow_schema::Schema> {
    let mut changed = false;
    let fields: Vec<Arc<arrow_schema::Field>> = inferred
        .fields()
        .iter()
        .map(|field| {
            let features = ColumnFeatures::from_field(field);
            if features.current_default().is_some() {
                return Arc::clone(field);
            }
            let catalog_field = catalog.fields().iter().find(|cf| {
                if case_sensitive {
                    cf.name() == field.name()
                } else {
                    cf.name().eq_ignore_ascii_case(field.name())
                }
            });
            let Some(cf) = catalog_field else {
                return Arc::clone(field);
            };
            let cf_features = ColumnFeatures::from_field(cf);
            if cf_features.current_default().is_none() {
                return Arc::clone(field);
            }
            let mut merged_meta: HashMap<String, String> = field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for (k, v) in cf.metadata() {
                merged_meta.entry(k.clone()).or_insert_with(|| v.clone());
            }
            changed = true;
            Arc::new(field.as_ref().clone().with_metadata(merged_meta))
        })
        .collect();
    if changed {
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            inferred.metadata().clone(),
        ))
    } else {
        Arc::clone(inferred)
    }
}

pub(crate) fn merge_target_path<'a>(
    parts: &'a [String],
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    case_sensitive: bool,
) -> &'a [String] {
    if let Some(alias) = target_alias {
        if parts.len() > 1 && are_merge_names_equal(&parts[0], alias, case_sensitive) {
            return &parts[1..];
        }
    } else {
        for ident in [target_table_name, parsed_target_identifier] {
            for len in (1..=ident.len().min(parts.len().saturating_sub(1))).rev() {
                let suffix = &ident[ident.len() - len..];
                if parts[..len]
                    .iter()
                    .zip(suffix)
                    .all(|(a, b)| are_merge_names_equal(a, b, case_sensitive))
                {
                    return &parts[len..];
                }
            }
        }
    }
    parts
}

pub(crate) fn merge_update_target(
    column: &[String],
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    target_names: &[String],
    original_schema: &arrow_schema::Schema,
    evolved: Option<&[Field]>,
    case_sensitive: bool,
) -> PlanServiceResult<(String, Vec<String>, bool)> {
    let mut parts = merge_target_path(
        column,
        target_alias,
        target_table_name,
        parsed_target_identifier,
        case_sensitive,
    );
    let original_root = |part: &String| {
        original_schema
            .fields()
            .iter()
            .any(|f| are_merge_names_equal(f.name(), part, case_sensitive))
    };
    if parts.len() < column.len()
        && !parts.first().is_some_and(original_root)
        && column.first().is_some_and(original_root)
    {
        parts = column;
    }
    let [root, children @ ..] = parts else {
        return Err(PlanServiceError::InvalidInput(
            "Empty MERGE assignment target".to_string(),
        ));
    };
    let Some(idx) = target_names
        .iter()
        .position(|n| are_merge_names_equal(n, root, case_sensitive))
    else {
        if children.is_empty() {
            return Ok((root.clone(), Vec::new(), false));
        }
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot resolve MERGE target column `{}`",
            parts.join(".")
        )));
    };
    let canonical_root = target_names[idx].clone();
    let mut path = Vec::with_capacity(children.len());
    let mut data_type = evolved
        .and_then(|fields| fields.get(idx))
        .map_or_else(|| original_schema.field(idx).data_type(), Field::data_type);
    for (i, part) in children.iter().enumerate() {
        let DataType::Struct(fields) = data_type else {
            return Err(PlanServiceError::InvalidInput(
                "Nested MERGE assignment requires a struct".to_string(),
            ));
        };
        if let Some(field) = fields
            .iter()
            .find(|f| are_merge_names_equal(f.name(), part, case_sensitive))
        {
            path.push(field.name().clone());
            data_type = field.data_type();
        } else if evolved.is_none() && i + 1 == children.len() {
            path.push(part.clone());
        } else {
            return Err(PlanServiceError::InvalidInput(format!(
                "Cannot resolve nested MERGE target field `{}`",
                parts.join(".")
            )));
        }
    }
    Ok((canonical_root, path, true))
}

pub(crate) fn resolve_merge_insert_target_column(
    column: &[String],
    target_schema: &arrow_schema::Schema,
    target_alias: Option<&str>,
    target_table_name: &[String],
    parsed_target_identifier: &[String],
    case_sensitive: bool,
    allow_unresolved_evolution: bool,
) -> PlanServiceResult<String> {
    let parts = merge_target_path(
        column,
        target_alias,
        target_table_name,
        parsed_target_identifier,
        case_sensitive,
    );
    let [col_part] = parts else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Cannot resolve MERGE target column `{}`",
            parts.join(".")
        )));
    };
    if let Some(found) = target_schema
        .fields()
        .iter()
        .find(|f| are_merge_names_equal(f.name(), col_part, case_sensitive))
    {
        return Ok(found.name().clone());
    }
    if allow_unresolved_evolution {
        return Ok(col_part.clone());
    }
    Err(PlanServiceError::InvalidInput(format!(
        "Cannot resolve MERGE target column `{col_part}`"
    )))
}
