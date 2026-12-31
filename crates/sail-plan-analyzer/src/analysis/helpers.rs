// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::remap::{GraphIdMaps, remap_expression_kind};
use sail_plan_core::graph::{
    Deferred, Expression, ExpressionComparePolicy, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, GroupingSetExpression, Origin, PlanGraph, RelationId,
    RelationKind, SortOrderExpression, WindowFrame, expressions_equal,
};

pub(crate) fn remap_mapped_exprs(
    exprs: &[ExpressionId],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    GraphIdMaps::expressions_only(mapped).expression_list(exprs, origin)
}

pub(crate) fn remap_mapped_opt_expr(
    expr: Option<ExpressionId>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    GraphIdMaps::expressions_only(mapped).opt_expression(expr, origin)
}

pub(crate) fn remap_mapped_sort_orders(
    orders: &[SortOrderExpression],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpression>> {
    GraphIdMaps::expressions_only(mapped).sort_orders(orders, origin)
}

pub(crate) fn remap_mapped_window_frame(
    frame: Option<WindowFrame>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<WindowFrame>> {
    GraphIdMaps::expressions_only(mapped).window_frame(frame, origin)
}

/// Rebuilds an `ExpressionKind` with all child `ExpressionId` values remapped through `mapped`.
pub(crate) fn rebuild_expression_with_mapped_children(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let rebuilt = remap_expression_kind(&kind, GraphIdMaps::expressions_only(mapped), origin)?;
    graph.add_expression(Expression::new(rebuilt, origin))
}

/// Rebuilds an `Expression` with mapped children while preserving `field` and `properties` on
/// already-bound `FunctionCall` nodes across multi-round command reanalysis.
pub(crate) fn rebuild_expression_preserving_bound_fn(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    field: Deferred<Field>,
    properties: Deferred<ExpressionProperties>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let is_bound_fn = match &kind {
        ExpressionKind::FunctionCall(call) => call.function.is_ready(),
        _ => false,
    };
    let keep_meta = is_bound_fn && field.is_ready() && properties.is_ready();
    let rebuilt_id = rebuild_expression_with_mapped_children(graph, kind, mapped, origin)?;
    if keep_meta && let Some(slot) = graph.expression_mut(rebuilt_id) {
        slot.field = field;
        slot.properties = properties;
    }
    Ok(rebuilt_id)
}

/// Checks whether every direct child `RelationId` of `kind` mapped to itself in `mapped`.
pub(crate) fn relation_inputs_unchanged(
    kind: &RelationKind,
    mapped: &[Option<RelationId>],
) -> bool {
    let mut children = Vec::new();
    kind.push_inputs(&mut children);
    let mut i = 0usize;
    let mut unchanged = true;
    while i < children.len() {
        let child = children[i];
        let idx = child.0 as usize;
        let same = if idx < mapped.len() {
            mapped_matches_relation(mapped[idx], child)
        } else {
            false
        };
        if !same {
            unchanged = false;
        }
        i += 1;
    }
    unchanged
}

/// Flattens a list of grouping expressions, expanding `ROLLUP`, `CUBE`, and `GROUPING SETS` while
/// preserving first occurrence, ordering, and whether each expression originated from a grouping
/// set.
pub(crate) fn flatten_grouping_expressions(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    policy: ExpressionComparePolicy,
) -> Vec<(ExpressionId, bool)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < grouping.len() {
        let expression_id = grouping[i];
        match grouping_set_clone(graph, expression_id) {
            Some(grouping_set) => {
                append_grouping_set_exprs(graph, &grouping_set, policy, &mut out);
            }
            None => {
                out.push((expression_id, false));
            }
        }
        i += 1;
    }
    out
}

pub(crate) fn grouping_set_clone(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<GroupingSetExpression> {
    let expression = graph.expression(id)?;
    let ExpressionKind::GroupingSet(grouping_set) = &expression.kind else {
        return None;
    };
    Some(grouping_set.clone())
}

fn mapped_matches_relation(entry: Option<RelationId>, child: RelationId) -> bool {
    match entry {
        Some(mapped) => mapped.0 == child.0,
        None => false,
    }
}

fn append_grouping_set_exprs(
    graph: &PlanGraph,
    grouping_set: &GroupingSetExpression,
    policy: ExpressionComparePolicy,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    match grouping_set {
        GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
            let mut j = 0usize;
            while j < items.len() {
                out.push((items[j], true));
                j += 1;
            }
        }
        GroupingSetExpression::GroupingSets(sets) => {
            let mut s = 0usize;
            while s < sets.len() {
                append_unique_grouping_exprs(graph, sets[s].as_slice(), policy, out);
                s += 1;
            }
        }
    }
}

fn append_unique_grouping_exprs(
    graph: &PlanGraph,
    set: &[ExpressionId],
    policy: ExpressionComparePolicy,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    let mut j = 0usize;
    while j < set.len() {
        let candidate = set[j];
        if !grouping_list_contains(graph, out.as_slice(), candidate, policy) {
            out.push((candidate, true));
        }
        j += 1;
    }
}

fn grouping_list_contains(
    graph: &PlanGraph,
    existing: &[(ExpressionId, bool)],
    target: ExpressionId,
    policy: ExpressionComparePolicy,
) -> bool {
    let mut i = 0usize;
    while i < existing.len() {
        if expressions_equal(graph, existing[i].0, target, policy) {
            return true;
        }
        i += 1;
    }
    false
}
