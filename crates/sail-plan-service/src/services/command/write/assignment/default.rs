// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use arrow_schema::{Field, Schema};
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, lit};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_plan_core::graph::{ColumnReference, ExpressionId, ExpressionKind, PlanGraph};

use crate::error::{PlanServiceError, PlanServiceResult};

#[derive(Clone, Copy)]
pub(crate) enum DefaultColumnContext {
    Update,
    MergeUpdate,
    MergeInsert,
}

/// Resolves a column `DEFAULT` expression using pre-analyzed `ColumnDefault` entries from
/// `Command.dynamic_expressions` on the authoritative `PlanGraph` (or a stored literal / NULL
/// fallback), without constructing a temporary graph.
pub(crate) fn resolve_default_column_from_analyzed(
    target_field: &Field,
    analyzed_defaults: &HashMap<String, Expr>,
    ctx: DefaultColumnContext,
) -> PlanServiceResult<Expr> {
    let features = ColumnFeatures::from_field(target_field);
    if features.identity().is_some() {
        return match ctx {
            DefaultColumnContext::MergeUpdate => Err(PlanServiceError::InvalidInput(format!(
                "MERGE UPDATE cannot assign Delta identity column `{}`",
                target_field.name()
            ))),
            DefaultColumnContext::MergeInsert => Err(PlanServiceError::Unsupported(
                "MERGE DEFAULT for an identity column is not supported; omit the column"
                    .to_string(),
            )),
            DefaultColumnContext::Update => Err(PlanServiceError::InvalidInput(format!(
                "UPDATE cannot assign Delta identity column `{}`",
                target_field.name()
            ))),
        };
    }
    if features.generation_expression().is_some() {
        return Err(PlanServiceError::InvalidInput(format!(
            "DEFAULT is not supported for generated column `{}`",
            target_field.name()
        )));
    }
    if let Some(default_value) = features.current_default_value()? {
        return Ok(lit(default_value));
    }
    if let Some(expr) = analyzed_defaults.get(target_field.name()) {
        return Ok(expr.clone());
    }
    if !target_field.is_nullable() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[NO_DEFAULT_COLUMN_VALUE_AVAILABLE] Column '{}' is not nullable and has no default value",
            target_field.name()
        )));
    }
    let null_scalar = ScalarValue::try_from(target_field.data_type())?;
    Ok(lit(null_scalar))
}

pub(crate) fn is_default_column_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    scope_schemas: &[&Schema],
    case_sensitive: bool,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
        return true;
    }
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return false;
    };
    if !u.qualifier.is_empty() || u.plan_id.is_some() || u.is_metadata_column {
        return false;
    }
    let Some(name) = graph.symbols().get(u.name) else {
        return false;
    };
    if !name.eq_ignore_ascii_case("DEFAULT") {
        return false;
    }
    let shadowed_by_column = scope_schemas.iter().any(|schema| {
        schema.fields().iter().any(|f| {
            if case_sensitive {
                f.name() == name
            } else {
                f.name().eq_ignore_ascii_case(name)
            }
        })
    });
    !shadowed_by_column
}

pub(crate) fn expr_contains_unshadowed_default(
    graph: &PlanGraph,
    root: ExpressionId,
    scope_schemas: &[&Schema],
    case_sensitive: bool,
) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if is_default_column_expr(graph, id, scope_schemas, case_sensitive) {
            return true;
        }
        if let Some(expr) = graph.expression(id) {
            expr.push_children(&mut stack);
        }
    }
    false
}
