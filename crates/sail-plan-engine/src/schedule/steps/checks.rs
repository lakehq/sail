// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::PendingSourceItem;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, CommandId, CommandKind, Deferred, Expression, ExpressionId, ExpressionKind,
    Origin, PlanGraph, PlanRoot, RelationId, RelationKind, SiteId, Value,
};
use sail_plan_optimizer::physical::ScanReadCandidate;

pub(crate) struct PendingCommandAnalysisItem {
    pub(crate) command: CommandId,
    pub(crate) site: SiteId,
    pub(crate) origin: Origin,
    pub(crate) round: u8,
}

pub(crate) struct PendingCommandPrepareItem {
    pub(crate) command: CommandId,
    pub(crate) site: SiteId,
    pub(crate) origin: Origin,
}

pub(crate) fn pending_source_target(
    item: &PendingSourceItem,
) -> (Option<RelationId>, Option<CommandId>, SiteId) {
    match item {
        PendingSourceItem::Scan { relation, site, .. }
        | PendingSourceItem::LocalRelation { relation, site, .. }
        | PendingSourceItem::Extension { relation, site, .. } => (Some(*relation), None, *site),
        PendingSourceItem::Command { command, site } => (None, Some(*command), *site),
    }
}

pub(crate) fn collect_pending_command_analyses(
    graph: &PlanGraph,
) -> Vec<PendingCommandAnalysisItem> {
    let reachable = graph.reachable_commands();
    let mut items = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let command = &graph.commands()[i];
            if command.needs_command_analysis()
                && let Some(site) = command.site()
            {
                items.push(PendingCommandAnalysisItem {
                    command: CommandId(i as u32),
                    site,
                    origin: command.origin,
                    round: command.analysis_round,
                });
            }
        }
        i += 1;
    }
    items
}

pub(crate) fn collect_pending_command_preparations(
    graph: &PlanGraph,
) -> Vec<PendingCommandPrepareItem> {
    let reachable = graph.reachable_commands();
    let mut items = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let command = &graph.commands()[i];
            if !command.skipped
                && let Some(site) = command.site()
            {
                items.push(PendingCommandPrepareItem {
                    command: CommandId(i as u32),
                    site,
                    origin: command.origin,
                });
            }
        }
        i += 1;
    }
    items
}

pub(super) fn is_explain_root(graph: &PlanGraph) -> bool {
    let PlanRoot::Command(command_id) = graph.root() else {
        return false;
    };
    let Some(command) = graph.command(command_id) else {
        return false;
    };
    matches!(command.kind, CommandKind::Explain(_))
}

pub(super) fn verify_scan_site(graph: &PlanGraph, candidate: &ScanReadCandidate) -> PlanResult<()> {
    let Some(relation) = graph.relation(candidate.scan_relation) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let RelationKind::Scan(scan) = &relation.kind else {
        return Err(PlanError::InvalidGraph {
            origin: relation.origin,
        });
    };
    let Deferred::Ready(source_id) = scan.source else {
        return Err(PlanError::InvalidGraph {
            origin: relation.origin,
        });
    };
    if scan.site != candidate.site || source_id != candidate.source_id {
        return Err(PlanError::InvalidGraph {
            origin: relation.origin,
        });
    }
    Ok(())
}

pub(super) fn is_foldable_constant_candidate(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(expression_id) = stack.pop() {
        let index = expression_id.0 as usize;
        if index >= visited.len() {
            return false;
        }
        if visited[index] {
            continue;
        }
        visited[index] = true;
        let Some(expression) = graph.expression(expression_id) else {
            return false;
        };
        if !is_node_foldable_constant(graph, expression) {
            return false;
        }
        push_live_foldable_children(graph, expression, &mut stack);
    }
    true
}

fn is_node_foldable_constant(graph: &PlanGraph, expression: &Expression) -> bool {
    match &expression.kind {
        ExpressionKind::Column(_)
        | ExpressionKind::OuterReference { .. }
        | ExpressionKind::Lambda(_)
        | ExpressionKind::LambdaVariable { .. }
        | ExpressionKind::Window(_)
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::Wildcard { .. }
        | ExpressionKind::UnresolvedRegex { .. }
        | ExpressionKind::TableArgument { .. }
        | ExpressionKind::ArgumentSlot(_) => false,
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Ready(function_id) = call.function else {
                return false;
            };
            let Some(definition) = graph.resources().function(function_id) else {
                return false;
            };
            definition.options.foldable
                && definition.options.deterministic
                && matches!(
                    expression.properties,
                    Deferred::Ready(properties) if properties.constant && !properties.volatile
                )
        }
        _ => !matches!(
            expression.properties,
            Deferred::Ready(properties) if properties.volatile
        ),
    }
}

fn push_live_foldable_children(
    graph: &PlanGraph,
    expression: &Expression,
    stack: &mut Vec<ExpressionId>,
) {
    match &expression.kind {
        ExpressionKind::Case(case) => {
            if case.operand.is_none() {
                push_live_searched_case_children(
                    graph,
                    case.when_then.as_slice(),
                    case.else_expression,
                    stack,
                );
            } else {
                expression.push_children(stack);
            }
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } => {
            let left_id = *left;
            let right_id = *right;
            stack.push(left_id);
            let left_is_false = matches!(literal_bool_state(graph, left_id), Some(Some(false)));
            if !left_is_false {
                stack.push(right_id);
            }
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } => {
            let left_id = *left;
            let right_id = *right;
            stack.push(left_id);
            let left_is_true = matches!(literal_bool_state(graph, left_id), Some(Some(true)));
            if !left_is_true {
                stack.push(right_id);
            }
        }
        _ => expression.push_children(stack),
    }
}

fn push_live_searched_case_children(
    graph: &PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expression: Option<ExpressionId>,
    stack: &mut Vec<ExpressionId>,
) {
    let mut always_matched = false;
    let mut i = 0usize;
    while i < when_then.len() && !always_matched {
        let (when_id, then_id) = when_then[i];
        stack.push(when_id);
        let (push_then, stop) = match literal_bool_state(graph, when_id) {
            Some(Some(true)) => (true, true),
            Some(Some(false)) | Some(None) => (false, false),
            None => (true, false),
        };
        if push_then {
            stack.push(then_id);
        }
        if stop {
            always_matched = true;
        }
        i += 1;
    }
    if !always_matched && let Some(else_id) = else_expression {
        stack.push(else_id);
    }
}

fn literal_bool_state(graph: &PlanGraph, expression_id: ExpressionId) -> Option<Option<bool>> {
    let expression = graph.expression(expression_id)?;
    let literal = expression.kind.as_literal()?;
    match literal.value {
        None => Some(None),
        Some(value_id) => match graph.value(value_id) {
            Some(Value::Boolean(boolean)) => Some(Some(*boolean)),
            _ => None,
        },
    }
}
