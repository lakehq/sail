// SPDX-License-Identifier: Apache-2.0

use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableColumnStatus;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_plan_analyzer::analysis::insert_default_slot_count;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    ColumnMapping, DataType, Expression, ExpressionFragment, ExpressionId, ExpressionKind, Insert,
    Origin, PlanGraph, RelationId, RelationKind, SelectItem, TypedValue,
};

use crate::compile::scalar_value_to_fragment;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::has_default_expression;
use crate::services::command::write::target::find_insert_target_columns;
use crate::services::command::{symbol_string, symbol_strings};

/// Computes portable default `ExpressionFragment`s per input slot for an `Insert` containing
/// `ExpressionKind::DefaultColumnValue`, using the captured operation snapshot.
pub(crate) async fn compute_insert_default_fragments(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    table_parts: &[String],
    insert: &Insert,
) -> PlanServiceResult<Option<Vec<Option<ExpressionFragment>>>> {
    let slot_count = insert_default_slot_count(graph, insert.input.relation);
    if slot_count == 0 {
        return Ok(None);
    }
    let used_slots = collect_insert_default_slots(graph, insert.input.relation, slot_count)?;
    if !used_slots.iter().any(|&used| used) {
        return Ok(None);
    }
    let qualified_parts = op
        .eval_context
        .qualify_object_name(table_parts)
        .unwrap_or_else(|| table_parts.to_vec());
    let target_columns =
        find_insert_target_columns(&op.context, &op.config, &qualified_parts).await?;
    let mode_columns = match &insert.input.mapping {
        ColumnMapping::ByColumns(cols) => Some(symbol_strings(graph, cols)?),
        ColumnMapping::ByPosition | ColumnMapping::ByName => None,
    };
    let mut static_partition_cols = Vec::new();
    for item in &insert.partition.items {
        if item.value.is_some() {
            static_partition_cols.push(symbol_string(graph, item.column)?);
        }
    }
    let mut fragments = Vec::with_capacity(slot_count);
    for (slot_idx, &used) in used_slots.iter().enumerate() {
        if !used {
            fragments.push(None);
            continue;
        }
        let target = map_slot_to_target_column(
            slot_idx,
            &target_columns,
            mode_columns.as_deref(),
            &static_partition_cols,
            op.config.case_sensitive,
        );
        let frag = build_target_default_fragment(op, target)?;
        fragments.push(Some(frag));
    }
    Ok(Some(fragments))
}

pub(crate) fn is_column_omittable(col: &TableColumnStatus) -> bool {
    col.generated_always_as.is_some()
        || col.identity.is_some()
        || col.default.is_some()
        || ColumnFeatures::from_metadata_map(&col.metadata)
            .current_default_value()
            .ok()
            .flatten()
            .is_some()
}

fn collect_insert_default_slots(
    graph: &PlanGraph,
    start_relation: RelationId,
    slot_count: usize,
) -> PlanServiceResult<Vec<bool>> {
    let mut used = vec![false; slot_count];
    let mut stack = vec![start_relation];
    let mut visited = vec![false; graph.relations().len()];
    while let Some(relation_id) = stack.pop() {
        let idx = relation_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(relation_id) else {
            continue;
        };
        match &rel.kind {
            RelationKind::Values(values) => {
                for row in &values.rows {
                    for (slot_idx, &expr_id) in row.iter().enumerate() {
                        if has_default_expression(graph, expr_id) {
                            if !is_standalone_default_expression(graph, expr_id) {
                                return Err(PlanServiceError::InvalidInput(
                                    "DEFAULT must be a standalone INSERT value".to_string(),
                                ));
                            }
                            if slot_idx < used.len() {
                                used[slot_idx] = true;
                            }
                        }
                    }
                }
            }
            RelationKind::Project(project) => {
                for (slot_idx, item) in project.items.iter().enumerate() {
                    if let SelectItem::Expression { expression, .. } = item
                        && has_default_expression(graph, *expression)
                    {
                        if !is_standalone_default_expression(graph, *expression) {
                            return Err(PlanServiceError::InvalidInput(
                                "DEFAULT must be a standalone INSERT value".to_string(),
                            ));
                        }
                        if slot_idx < used.len() {
                            used[slot_idx] = true;
                        }
                    }
                }
                stack.push(project.input);
            }
            RelationKind::SubqueryAlias(s) => stack.push(s.input),
            RelationKind::Limit(l) => stack.push(l.input),
            RelationKind::Sort(s) => stack.push(s.input),
            RelationKind::Filter(f) => stack.push(f.input),
            RelationKind::SetOperation(s) => {
                stack.push(s.left);
                stack.push(s.right);
            }
            _ => {}
        }
    }
    Ok(used)
}

fn is_standalone_default_expression(graph: &PlanGraph, mut cur: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return false;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(cur) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::DefaultColumnValue => return true,
            ExpressionKind::Alias(a) => cur = a.expression,
            ExpressionKind::Cast(c) => cur = c.expression,
            _ => return false,
        }
    }
}

fn build_target_default_fragment(
    op: &mut PlanningOperation,
    col: Option<&TableColumnStatus>,
) -> PlanServiceResult<ExpressionFragment> {
    let make_null = |ctx| -> PlanServiceResult<ExpressionFragment> {
        let mut g = PlanGraph::from_empty(ctx, true, Origin::none());
        let null_dt = g
            .add_data_type(DataType::Null)
            .map_err(PlanBackendError::from)?;
        let expr_id = g
            .add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: null_dt,
                    value: None,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        Ok(g.extract_expression_fragment(&[expr_id], None, Vec::new())
            .map_err(PlanBackendError::from)?)
    };
    let Some(col) = col else {
        return make_null(op.plan_context());
    };
    let features = ColumnFeatures::from_metadata_map(&col.metadata);
    if let Ok(Some(default_val)) = features.current_default_value() {
        return scalar_value_to_fragment(&default_val, op.plan_context());
    }
    if let Some(default_sql) = &col.default {
        let frontend = op.sql_frontend.clone().ok_or_else(|| {
            PlanServiceError::Unsupported(
                "persisted column DEFAULT expression requires a SqlFrontend".to_string(),
            )
        })?;
        frontend
            .translate_sql_expr(default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to parse DEFAULT expression '{default_sql}' for column '{}': {e}",
                    col.name
                ))
            })
    } else {
        make_null(op.plan_context())
    }
}

fn map_slot_to_target_column<'a>(
    slot_idx: usize,
    target_columns: &'a [TableColumnStatus],
    mode_columns: Option<&[String]>,
    static_partition_cols: &[String],
    case_sensitive: bool,
) -> Option<&'a TableColumnStatus> {
    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    if let Some(columns) = mode_columns {
        let col_name = columns.get(slot_idx)?;
        return target_columns
            .iter()
            .find(|c| names_equal(&c.name, col_name));
    }
    let non_static: Vec<&TableColumnStatus> = target_columns
        .iter()
        .filter(|c| {
            !static_partition_cols
                .iter()
                .any(|p| names_equal(&c.name, p))
        })
        .collect();
    non_static.get(slot_idx).copied()
}
