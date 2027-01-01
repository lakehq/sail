// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::graph::{
    ColumnReference, CommandKind, Deferred, Expression, ExpressionId, ExpressionKind, PlanGraph,
    PlanRoot, Relation, RelationId, RelationKind, SelectItem, WindowSpec, WriteCommand,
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
    let reachable = graph.reachable_analyzed_expressions();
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

/// Checks that every reachable command declares its schema, result contract, effects,
/// executable inputs, and placement.
pub fn are_effects_planned(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_commands();
    for (i, command) in graph.commands().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !(command.schema.is_ready()
                && command.result.is_ready()
                && command.effects.is_ready()
                && command.placement.is_ready()
                && command.executable_inputs.is_ready()
                && !command.defer_command_expressions
                && !command.needs_command_analysis())
        {
            return false;
        }
    }
    true
}

fn are_relations_decorrelated(graph: &PlanGraph) -> bool {
    let reachable_relations = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable_relations.len()
            && reachable_relations[i]
            && relation.kind.is_lateral_join()
        {
            return false;
        }
    }
    true
}

fn delete_or_update_target(graph: &PlanGraph) -> Option<RelationId> {
    let mut current = graph.root();
    let limit = graph.commands().len();
    let mut steps = 0usize;
    let mut result = None;
    while steps <= limit {
        match current {
            PlanRoot::Relation(_) => break,
            PlanRoot::Command(command_id) => match graph.command(command_id) {
                Some(command) => match &command.kind {
                    CommandKind::Explain(explain) => {
                        current = explain.target;
                        steps += 1;
                    }
                    CommandKind::Write(WriteCommand::Delete(command)) => {
                        result = Some(command.target.relation);
                        break;
                    }
                    CommandKind::Write(WriteCommand::Update(command)) => {
                        result = Some(command.target.relation);
                        break;
                    }
                    _ => break,
                },
                None => break,
            },
        }
    }
    result
}

fn are_expressions_decorrelated(graph: &PlanGraph) -> bool {
    if let Some(target) = delete_or_update_target(graph) {
        return are_relation_subtree_expressions_decorrelated(graph, target);
    }
    let reachable_expressions = graph.reachable_analyzed_expressions();
    for (i, expression) in graph.expressions().iter().enumerate() {
        if i < reachable_expressions.len()
            && reachable_expressions[i]
            && expression.kind.is_correlated_or_subquery()
        {
            return false;
        }
    }
    true
}

fn are_relation_subtree_expressions_decorrelated(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visited_relations = vec![false; graph.relations().len()];
    let mut visited_expressions = vec![false; graph.expressions().len()];
    let mut relation_stack = vec![root];
    let mut expression_stack: Vec<ExpressionId> = Vec::new();
    while let Some(relation_id) = relation_stack.pop() {
        let index = relation_id.0 as usize;
        if index >= visited_relations.len() || visited_relations[index] {
            continue;
        }
        visited_relations[index] = true;
        if let Some(relation) = graph.relation(relation_id) {
            relation.kind.push_inputs(&mut relation_stack);
            relation.kind.push_root_expressions(&mut expression_stack);
        }
    }
    while let Some(expression_id) = expression_stack.pop() {
        let index = expression_id.0 as usize;
        if index >= visited_expressions.len() || visited_expressions[index] {
            continue;
        }
        visited_expressions[index] = true;
        if let Some(expression) = graph.expression(expression_id) {
            if expression.kind.is_correlated_or_subquery() {
                return false;
            }
            expression.push_children(&mut expression_stack);
        }
    }
    true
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
        RelationKind::ExchangeWrite(_) | RelationKind::ExchangeRead(_) => false,
        RelationKind::FragmentInput(_) => relation.schema.is_ready(),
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

fn has_deferred_command_expressions(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_commands();
    let mut i = 0usize;
    let mut found = false;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] && graph.commands()[i].defer_command_expressions {
            found = true;
        }
        i += 1;
    }
    found
}

fn is_deferred_wrapper_relation(relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::SubqueryAlias(alias) => alias.columns.is_empty(),
        RelationKind::PlanIdScope(_) | RelationKind::Hint(_) => true,
        _ => false,
    }
}

fn are_relations_desugared(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    let allow_deferred_wrappers = has_deferred_command_expressions(graph);
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !is_relation_desugared(relation, allow_deferred_wrappers)
        {
            return false;
        }
    }
    true
}

fn is_relation_desugared(relation: &Relation, allow_deferred_wrappers: bool) -> bool {
    if allow_deferred_wrappers && is_deferred_wrapper_relation(relation) {
        return true;
    }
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
    let reachable = graph.reachable_analyzed_expressions();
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
