// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{
    CommandKind, DmlAssignment, DmlCommand, ExpressionId, ExpressionKind, Origin, PlanGraph,
    PlanRoot, Relation, RelationId,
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
                let mut c = inputs.len();
                while c > 0 {
                    c -= 1;
                    stack.push((inputs[c], false));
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
        PlanRoot::Command(command_id) => {
            let Some(command) = graph.command(command_id).cloned() else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            let remapped_kind = match &command.kind {
                CommandKind::Noop => CommandKind::Noop,
                CommandKind::Explain {
                    target: PlanRoot::Relation(relation_id),
                } => CommandKind::Explain {
                    target: PlanRoot::Relation(require_mapped_relation(
                        mapped,
                        *relation_id,
                        command.origin,
                    )?),
                },
                CommandKind::Explain {
                    target: PlanRoot::Command(id),
                } => CommandKind::Explain {
                    target: PlanRoot::Command(*id),
                },
                CommandKind::ShowString {
                    input,
                    num_rows,
                    truncate,
                    vertical,
                } => CommandKind::ShowString {
                    input: require_mapped_relation(mapped, *input, command.origin)?,
                    num_rows: *num_rows,
                    truncate: *truncate,
                    vertical: *vertical,
                },
                CommandKind::HtmlString {
                    input,
                    num_rows,
                    truncate,
                } => CommandKind::HtmlString {
                    input: require_mapped_relation(mapped, *input, command.origin)?,
                    num_rows: *num_rows,
                    truncate: *truncate,
                },
                CommandKind::Action {
                    site,
                    kind,
                    payload_id,
                    inputs,
                    declared_effect,
                } => CommandKind::Action {
                    site: *site,
                    kind: *kind,
                    payload_id: *payload_id,
                    inputs: remap_command_inputs(inputs.as_slice(), mapped, command.origin)?,
                    declared_effect: *declared_effect,
                },
                CommandKind::Dml(dml) => {
                    let remapped_dml =
                        remap_dml_command_relations(graph, dml, mapped, command.origin)?;
                    CommandKind::Dml(remapped_dml)
                }
            };
            if let Some(slot) = graph.command_mut(command_id) {
                slot.kind = remapped_kind;
            }
        }
    }
    Ok(())
}

fn remap_command_inputs(
    inputs: &[RelationId],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut remapped = Vec::with_capacity(inputs.len());
    for &input in inputs {
        remapped.push(require_mapped_relation(mapped, input, origin)?);
    }
    Ok(remapped)
}

fn remap_dml_command_relations(
    graph: &mut PlanGraph,
    dml: &DmlCommand,
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<DmlCommand> {
    match dml {
        DmlCommand::Delete {
            site,
            payload_id,
            target,
            condition,
        } => {
            if let Some(cond) = condition {
                remap_subquery_relations_in_expr_tree(graph, *cond, mapped);
            }
            Ok(DmlCommand::Delete {
                site: *site,
                payload_id: *payload_id,
                target: require_mapped_relation(mapped, *target, origin)?,
                condition: *condition,
            })
        }
        DmlCommand::Update {
            site,
            payload_id,
            target,
            condition,
            assignments,
        } => {
            if let Some(cond) = condition {
                remap_subquery_relations_in_expr_tree(graph, *cond, mapped);
            }
            remap_subquery_relations_in_assignments(graph, assignments.as_slice(), mapped);
            Ok(DmlCommand::Update {
                site: *site,
                payload_id: *payload_id,
                target: require_mapped_relation(mapped, *target, origin)?,
                condition: *condition,
                assignments: assignments.clone(),
            })
        }
        DmlCommand::Merge {
            site,
            payload_id,
            target,
            source,
            match_condition,
            clauses,
        } => Ok(DmlCommand::Merge {
            site: *site,
            payload_id: *payload_id,
            target: require_mapped_relation(mapped, *target, origin)?,
            source: require_mapped_relation(mapped, *source, origin)?,
            match_condition: *match_condition,
            clauses: clauses.clone(),
        }),
        DmlCommand::ScopedExpressions {
            target,
            source,
            items,
        } => {
            let mapped_source = match source {
                Some(src) => Some(require_mapped_relation(mapped, *src, origin)?),
                None => None,
            };
            Ok(DmlCommand::ScopedExpressions {
                target: require_mapped_relation(mapped, *target, origin)?,
                source: mapped_source,
                items: items.clone(),
            })
        }
    }
}

fn remap_subquery_relations_in_assignments(
    graph: &mut PlanGraph,
    assignments: &[DmlAssignment],
    mapped: &[Option<RelationId>],
) {
    let mut i = 0usize;
    while i < assignments.len() {
        remap_subquery_relations_in_expr_tree(graph, assignments[i].value, mapped);
        i += 1;
    }
}

fn lookup_mapped_relation(mapped: &[Option<RelationId>], rel: RelationId) -> RelationId {
    match mapped.get(rel.0 as usize) {
        Some(&Some(remapped)) => remapped,
        _ => rel,
    }
}

fn remap_subquery_relations_in_expr_tree(
    graph: &mut PlanGraph,
    root: ExpressionId,
    mapped: &[Option<RelationId>],
) {
    let expr_count = graph.expressions().len();
    let mut visited = vec![false; expr_count];
    let mut stack = vec![root];
    while let Some(expr_id) = stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(expr_id) {
            expr.push_children(&mut stack);
        }
        if let Some(expr_mut) = graph.expression_mut(expr_id) {
            match &mut expr_mut.kind {
                ExpressionKind::ScalarSubquery { subquery } => {
                    *subquery = lookup_mapped_relation(mapped, *subquery);
                }
                ExpressionKind::Exists { subquery, .. } => {
                    *subquery = lookup_mapped_relation(mapped, *subquery);
                }
                ExpressionKind::InSubquery { subquery, .. } => {
                    *subquery = lookup_mapped_relation(mapped, *subquery);
                }
                _ => {}
            }
        }
    }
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
