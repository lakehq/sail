// SPDX-License-Identifier: Apache-2.0

use alloc::vec;

use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::expression::ExpressionKind;
use crate::graph::id::ExpressionId;

/// Returns `true` when `root` is deterministic and free of windows or subqueries, so repeated
/// occurrences across grouping sets refer to the same grouping key slot. Volatile occurrences
/// always return `false` and preserve distinct physical grouping slots and evaluations.
pub fn expression_is_deterministic_for_grouping(graph: &PlanGraph, root: ExpressionId) -> bool {
    let count = graph.expressions().len();
    let mut visited = vec![false; count];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let index = id.0 as usize;
        if index >= visited.len() {
            return false;
        }
        if visited[index] {
            continue;
        }
        visited[index] = true;
        let Some(expression) = graph.expression(id) else {
            return false;
        };
        let Deferred::Ready(properties) = expression.properties else {
            return false;
        };
        if properties.volatile {
            return false;
        }
        if matches!(
            expression.kind,
            ExpressionKind::Window(_)
                | ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. }
        ) {
            return false;
        }
        expression.push_children(&mut stack);
    }
    true
}

/// Returns `true` when `root` is deterministic, total (non-fallible), and free of windows or
/// subqueries so distinct occurrences may safely share one evaluation.
pub fn expression_is_safe_to_share(graph: &PlanGraph, root: ExpressionId) -> bool {
    let count = graph.expressions().len();
    let mut visited = vec![false; count];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let index = id.0 as usize;
        if index >= visited.len() {
            return false;
        }
        if visited[index] {
            continue;
        }
        visited[index] = true;
        let Some(expression) = graph.expression(id) else {
            return false;
        };
        let Deferred::Ready(properties) = expression.properties else {
            return false;
        };
        if properties.volatile || properties.fallible {
            return false;
        }
        if matches!(
            expression.kind,
            ExpressionKind::Window(_)
                | ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. }
        ) {
            return false;
        }
        expression.push_children(&mut stack);
    }
    true
}
