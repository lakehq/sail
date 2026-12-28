// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{
    ColumnReference, ExpressionId, ExpressionKind, Origin, PlanGraph, RelationSchema,
};

/// Returns `Some(origin)` when `expr_id` is an unshadowed unqualified `DEFAULT` column keyword
/// reference against `active_schema`.
pub fn is_unshadowed_default_keyword(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    active_schema: &RelationSchema,
    case_sensitive: bool,
) -> Option<Origin> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if !u.qualifier.is_empty()
        || u.plan_id.is_some()
        || u.is_metadata_column
        || u.resolved_index.is_some()
    {
        return None;
    }
    let name_str = graph.symbols().get(u.name)?;
    if !name_str.eq_ignore_ascii_case("DEFAULT") {
        return None;
    }
    let mut shadowed = false;
    let mut i = 0usize;
    while i < active_schema.attributes.len() {
        let attr_name = active_schema.attributes[i].field.name;
        if graph.symbols().matches(attr_name, u.name, case_sensitive) {
            shadowed = true;
        }
        i += 1;
    }
    if shadowed { None } else { Some(expr.origin) }
}
