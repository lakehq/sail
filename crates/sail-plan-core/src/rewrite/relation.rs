// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{CommandKind, Origin, PlanGraph, PlanRoot, Relation, RelationId};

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
            let Some(command) = graph.command(command_id) else {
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
                    inputs,
                    declared_effect,
                } => CommandKind::Action {
                    site: *site,
                    kind: *kind,
                    inputs: remap_command_inputs(inputs.as_slice(), mapped, command.origin)?,
                    declared_effect: *declared_effect,
                },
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

/// Rewrites all reachable relations in topological order, updates the root, and compacts
/// the resulting graph.
pub fn rewrite_relations<R: RelationRewriter>(
    mut graph: PlanGraph,
    rewriter: &mut R,
) -> PlanResult<PlanGraph> {
    let original_count = graph.relations().len();
    let reachable = graph.reachable_relations();
    let mut mapped = vec![None; original_count];
    rewrite_relations_loop(
        &mut graph,
        original_count,
        reachable.as_slice(),
        mapped.as_mut_slice(),
        rewriter,
    )?;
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
