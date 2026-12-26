// SPDX-License-Identifier: Apache-2.0

use crate::graph::{
    ColumnReference, Deferred, Expression, ExpressionKind, PlanGraph, PlanRoot, Relation,
    RelationKind, SelectItem, WindowSpec,
};
use crate::rule::Constraint;

/// Entry constraint validating frontend syntax and rejecting injected runtime state.
pub struct InputSyntaxValid;

impl Constraint for InputSyntaxValid {
    fn holds(graph: &PlanGraph) -> bool {
        is_input_syntax_valid(graph)
    }
}

/// All surface syntax, including wildcards, aliases, CTEs, and DataFrame sugar, has been desugared.
pub struct Desugared;

impl Constraint for Desugared {
    fn holds(graph: &PlanGraph) -> bool {
        is_desugared(graph)
    }
}

/// Each remaining call has a definition, canonical arguments, and explicit coercions.
pub struct FunctionsResolved;

impl Constraint for FunctionsResolved {
    fn holds(graph: &PlanGraph) -> bool {
        are_functions_resolved(graph)
    }
}

/// No outer references or unresolved subqueries remain.
pub struct Decorrelated;

impl Constraint for Decorrelated {
    fn holds(graph: &PlanGraph) -> bool {
        is_decorrelated(graph)
    }
}

/// Commands, writes, checkpoints, and barriers declare their dependencies and execution policies.
pub struct EffectsPlanned;

impl Constraint for EffectsPlanned {
    fn holds(graph: &PlanGraph) -> bool {
        are_effects_planned(graph)
    }
}

/// Checks frontend syntax validity and rejects injected execution or catalog state.
pub fn is_input_syntax_valid(graph: &PlanGraph) -> bool {
    graph.is_valid_storage()
        && are_relations_input_syntax_valid(graph)
        && are_expressions_input_syntax_valid(graph)
}

/// Checks that all surface syntax has been desugared.
pub fn is_desugared(graph: &PlanGraph) -> bool {
    graph.is_valid_storage() && are_relations_desugared(graph) && are_expressions_desugared(graph)
}

/// Checks that every reachable function call is resolved to a valid `FunctionId` with canonical arguments.
pub fn are_functions_resolved(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !is_expression_function_resolved(graph, expression)
        {
            return false;
        }
    }
    true
}

/// Checks that no unresolved subqueries, lateral joins, or outer references remain.
pub fn is_decorrelated(graph: &PlanGraph) -> bool {
    graph.is_valid_storage()
        && are_relations_decorrelated(graph)
        && are_expressions_decorrelated(graph)
}

fn are_relations_decorrelated(graph: &PlanGraph) -> bool {
    let reachable_relations = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable_relations.len()
            && reachable_relations[i]
            && matches!(relation.kind, RelationKind::LateralJoin(_))
        {
            return false;
        }
    }
    true
}

fn are_expressions_decorrelated(graph: &PlanGraph) -> bool {
    let reachable_expressions = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable_expressions.len()
            && reachable_expressions[i]
            && matches!(
                expression.kind,
                ExpressionKind::OuterReference { .. }
                    | ExpressionKind::ScalarSubquery { .. }
                    | ExpressionKind::Exists { .. }
                    | ExpressionKind::InSubquery { .. }
            )
        {
            return false;
        }
    }
    true
}

/// Checks that every reachable command declares its schema, effect policy, and placement.
pub fn are_effects_planned(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    match graph.root() {
        PlanRoot::Relation(_) => true,
        PlanRoot::Command(command_id) => match graph.command(command_id) {
            Some(command) => {
                command.schema.is_ready()
                    && command.effect.is_ready()
                    && command.placement.is_ready()
            }
            None => false,
        },
    }
}

fn are_relations_input_syntax_valid(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_relation_input_syntax_valid(relation) {
            return false;
        }
    }
    true
}

fn is_relation_input_syntax_valid(relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => false,
        RelationKind::Scan(scan) => !scan.read.is_ready(),
        _ => true,
    }
}

fn are_expressions_input_syntax_valid(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && is_bound_column_expression(expression) {
            return false;
        }
    }
    true
}

fn is_bound_column_expression(expression: &Expression) -> bool {
    match &expression.kind {
        ExpressionKind::Column(column) => matches!(column, ColumnReference::Bound { .. }),
        _ => false,
    }
}

fn are_relations_desugared(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_relation_desugared(relation) {
            return false;
        }
    }
    true
}

fn is_relation_desugared(relation: &Relation) -> bool {
    if relation.kind.is_surface_syntax() {
        return false;
    }
    match &relation.kind {
        RelationKind::Project(project) => has_no_wildcard_items(project.items.as_slice()),
        RelationKind::Aggregate(agg) => agg.having.is_none(),
        _ => true,
    }
}

fn has_no_wildcard_items(items: &[SelectItem]) -> bool {
    for item in items {
        if matches!(item, SelectItem::Wildcard { .. } | SelectItem::Regex { .. }) {
            return false;
        }
    }
    true
}

fn are_expressions_desugared(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_expression_desugared(expression) {
            return false;
        }
    }
    true
}

fn is_expression_desugared(expression: &Expression) -> bool {
    if expression.is_surface_syntax() {
        return false;
    }
    if let ExpressionKind::Window(window) = &expression.kind
        && matches!(window.spec, WindowSpec::Named(_))
    {
        return false;
    }
    true
}

fn is_expression_function_resolved(graph: &PlanGraph, expression: &Expression) -> bool {
    match &expression.kind {
        ExpressionKind::FunctionCall(call) => match call.function {
            Deferred::Ready(function_id) => graph.resources().function(function_id).is_some(),
            Deferred::Pending(_) => false,
        },
        _ => true,
    }
}
