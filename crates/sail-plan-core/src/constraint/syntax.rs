// SPDX-License-Identifier: Apache-2.0

use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, ColumnReference, Expression, ExpressionKind, SelectItem,
};
use crate::graph::relation::{Relation, RelationKind};
use crate::graph::{PlanGraph, PlanRoot};

fn relation_input_syntax_valid(relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => false,
        RelationKind::Scan(scan) => !scan.read.is_ready(),
        RelationKind::Project(_)
        | RelationKind::Filter(_)
        | RelationKind::SubqueryAlias(_)
        | RelationKind::Empty(_) => true,
    }
}

fn expression_is_bound_column(expression: &Expression) -> bool {
    match &expression.kind {
        ExpressionKind::Column(column) => matches!(column, ColumnReference::Bound { .. }),
        _ => false,
    }
}

fn relations_input_syntax_valid(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_input_syntax_valid(relation) {
            return false;
        }
    }
    true
}

fn expressions_input_syntax_valid(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && expression_is_bound_column(expression) {
            return false;
        }
    }
    true
}

/// Checks frontend syntax validity and rejects injected execution/catalog state.
pub fn input_syntax_valid(graph: &PlanGraph) -> bool {
    graph.validate_storage()
        && relations_input_syntax_valid(graph)
        && expressions_input_syntax_valid(graph)
}

fn select_items_have_no_wildcard(items: &[SelectItem]) -> bool {
    for item in items {
        if matches!(item, SelectItem::Wildcard { .. }) {
            return false;
        }
    }
    true
}

fn relation_desugared(relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::SubqueryAlias(_) => false,
        RelationKind::Project(project) => select_items_have_no_wildcard(project.items.as_slice()),
        _ => true,
    }
}

fn relations_desugared(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_desugared(relation) {
            return false;
        }
    }
    true
}

fn expressions_desugared(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && matches!(
                expression.kind,
                ExpressionKind::Alias(_) | ExpressionKind::Between(_)
            )
        {
            return false;
        }
    }
    true
}

/// Checks that all surface syntax (`Wildcard`, `Alias`, `Between`, `SubqueryAlias`) has been lowered.
pub fn desugared(graph: &PlanGraph) -> bool {
    graph.validate_storage() && relations_desugared(graph) && expressions_desugared(graph)
}

/// Checks that no unresolved subqueries or outer references remain.
pub fn decorrelated(graph: &PlanGraph) -> bool {
    graph.validate_storage()
}

/// Checks that every reachable command declares its schema and effect policy.
pub fn effects_planned(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    match graph.root() {
        PlanRoot::Relation(_) => true,
        PlanRoot::Command(command_id) => match graph.command(command_id) {
            Some(command) => command.schema.is_ready() && command.effect.is_ready(),
            None => false,
        },
    }
}

fn arguments_unnamed(arguments: &[CallArgument]) -> bool {
    for argument in arguments {
        if argument.name.is_some() {
            return false;
        }
    }
    true
}

fn expression_function_resolved(graph: &PlanGraph, expression: &Expression) -> bool {
    match &expression.kind {
        ExpressionKind::FunctionCall(call) => match call.function {
            Deferred::Ready(function_id) => {
                graph.resources().function(function_id).is_some()
                    && arguments_unnamed(call.arguments.as_slice())
            }
            Deferred::Pending(_) => false,
        },
        _ => true,
    }
}

/// Checks that every reachable function call is resolved to a valid `FunctionId` with canonical arguments.
pub fn functions_resolved(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !expression_function_resolved(graph, expression) {
            return false;
        }
    }
    true
}
