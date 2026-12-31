// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{
    CommandId, ExpressionId, ExpressionKind, Origin, PlanGraph, PlanRoot, Relation, RelationId,
};
use crate::rewrite::expression::WalkControl;

/// Statically dispatched pre-order visitor over relation nodes.
pub trait RelationVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: RelationId,
        relation: &Relation,
    ) -> PlanResult<WalkControl>;
}

/// Walks relations starting from `roots` in depth-first pre-order, visiting each unique
/// `RelationId` at most once while distinguishing active ancestors from completed shared nodes.
///
/// Returns `Ok(true)` if the visitor terminated early with `WalkControl::Stop`.
pub fn walk_relations_unique<V: RelationVisitor>(
    graph: &PlanGraph,
    roots: &[RelationId],
    visitor: &mut V,
) -> PlanResult<bool> {
    let count = graph.relations().len();
    let mut state = vec![0u8; count];
    let mut stack: Vec<(RelationId, bool)> = Vec::new();
    let mut i = roots.len();
    while i > 0 {
        i -= 1;
        stack.push((roots[i], false));
    }
    let mut inputs = Vec::new();
    while let Some((relation_id, exiting)) = stack.pop() {
        let index = relation_id.0 as usize;
        if index >= state.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if exiting {
            state[index] = 2;
            continue;
        }
        if state[index] == 2 {
            continue;
        }
        let relation = graph.require_relation(relation_id, Origin::none())?;
        if state[index] == 1 {
            return Err(PlanError::InvalidGraph {
                origin: relation.origin,
            });
        }
        state[index] = 1;
        stack.push((relation_id, true));
        match visitor.visit(graph, relation_id, relation)? {
            WalkControl::Stop => return Ok(true),
            WalkControl::SkipChildren => {}
            WalkControl::Continue => {
                inputs.clear();
                relation.kind.push_inputs(&mut inputs);
                let mut child_index = inputs.len();
                while child_index > 0 {
                    child_index -= 1;
                    stack.push((inputs[child_index], false));
                }
            }
        }
    }
    Ok(false)
}

/// Bottom-up relation rewriter used with `rewrite_relations`.
pub trait RelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId>;
}

/// Returns a remapped `RelationId` from a partial relation table.
pub fn require_mapped_relation(
    mapped: &[Option<RelationId>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some(&Some(mapped_id)) = mapped.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(mapped_id)
}

/// Sets the remapped relation root (or remaps command input relations when rooted at a command).
pub fn set_mapped_relation_root(
    graph: &mut PlanGraph,
    mapped: &[Option<RelationId>],
) -> PlanResult<()> {
    match graph.root() {
        PlanRoot::Relation(root) => {
            let mapped_root = require_mapped_relation(mapped, root, Origin::none())?;
            graph.set_relation_root(mapped_root)?;
        }
        PlanRoot::Command(_) => {
            let reachable_commands = graph.reachable_commands();
            let command_count = graph.commands().len();
            let mut index = 0usize;
            while index < command_count {
                if index < reachable_commands.len() && reachable_commands[index] {
                    let command_id = CommandId(index as u32);
                    let Some(command) = graph.command(command_id).cloned() else {
                        return Err(PlanError::InvalidIndex {
                            origin: Origin::none(),
                        });
                    };
                    let mut expression_roots = Vec::new();
                    command.push_expressions(&mut expression_roots);
                    let mut expression_index = 0usize;
                    while expression_index < expression_roots.len() {
                        remap_subquery_relations_in_expression_tree(
                            graph,
                            expression_roots[expression_index],
                            mapped,
                        );
                        expression_index += 1;
                    }
                    let remapped_command = command.remap_relations(mapped)?;
                    if let Some(slot) = graph.command_mut(command_id) {
                        *slot = remapped_command;
                    }
                }
                index += 1;
            }
        }
    }
    Ok(())
}

/// Rewrites all reachable relations in topological order without updating the root or compacting,
/// returning the partial relation remap table.
pub fn rewrite_relations_without_compact<R: RelationRewriter>(
    graph: &mut PlanGraph,
    rewriter: &mut R,
) -> PlanResult<Vec<Option<RelationId>>> {
    let original_count = graph.relations().len();
    let reachable = graph.reachable_relations();
    let mut mapped = vec![None; original_count];
    rewrite_relations_loop(
        graph,
        original_count,
        reachable.as_slice(),
        mapped.as_mut_slice(),
        rewriter,
    )?;
    Ok(mapped)
}

/// Rewrites all reachable relations in topological order, updates the root, and compacts
/// the resulting graph.
pub fn rewrite_relations<R: RelationRewriter>(
    mut graph: PlanGraph,
    rewriter: &mut R,
) -> PlanResult<PlanGraph> {
    let mapped = rewrite_relations_without_compact(&mut graph, rewriter)?;
    set_mapped_relation_root(&mut graph, mapped.as_slice())?;
    graph.compact()
}

fn find_mapped_relation(mapped: &[Option<RelationId>], relation: RelationId) -> RelationId {
    match mapped.get(relation.0 as usize) {
        Some(&Some(remapped)) => remapped,
        _ => relation,
    }
}

fn remap_subquery_relations_in_expression_tree(
    graph: &mut PlanGraph,
    root: ExpressionId,
    mapped: &[Option<RelationId>],
) {
    let expression_count = graph.expressions().len();
    let mut visited = vec![false; expression_count];
    let mut stack = vec![root];
    while let Some(expression_id) = stack.pop() {
        let index = expression_id.0 as usize;
        if index >= visited.len() || visited[index] {
            continue;
        }
        visited[index] = true;
        if let Some(expression) = graph.expression(expression_id) {
            expression.push_children(&mut stack);
        }
        if let Some(expression_mut) = graph.expression_mut(expression_id) {
            match &mut expression_mut.kind {
                ExpressionKind::ScalarSubquery { subquery } => {
                    *subquery = find_mapped_relation(mapped, *subquery);
                }
                ExpressionKind::Exists { subquery, .. } => {
                    *subquery = find_mapped_relation(mapped, *subquery);
                }
                ExpressionKind::InSubquery { subquery, .. } => {
                    *subquery = find_mapped_relation(mapped, *subquery);
                }
                ExpressionKind::TableArgument { relation } => {
                    *relation = find_mapped_relation(mapped, *relation);
                }
                _ => {}
            }
        }
    }
}

fn rewrite_relations_loop<R: RelationRewriter>(
    graph: &mut PlanGraph,
    original_count: usize,
    reachable: &[bool],
    mapped: &mut [Option<RelationId>],
    rewriter: &mut R,
) -> PlanResult<()> {
    for i in 0..original_count {
        if i < reachable.len() && reachable[i] {
            let id = RelationId(i as u32);
            let relation = graph.require_relation(id, Origin::none())?.clone();
            let rewritten = rewriter.rewrite(graph, id, relation, mapped)?;
            mapped[i] = Some(rewritten);
        }
    }
    Ok(())
}
