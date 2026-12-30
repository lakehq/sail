// SPDX-License-Identifier: Apache-2.0

use alloc::vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{Origin, PlanGraph, PlanRoot, Relation, RelationId};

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

/// Sets the remapped relation root when `graph` is rooted at a relation.
pub fn set_mapped_relation_root(
    graph: &mut PlanGraph,
    mapped: &[Option<RelationId>],
) -> PlanResult<()> {
    if let PlanRoot::Relation(root) = graph.root() {
        let mapped_root = require_mapped_relation(mapped, root, Origin::none())?;
        graph.set_relation_root(mapped_root)?;
    }
    Ok(())
}

/// Rewrites all reachable relations in topological order, updates the relation root, and compacts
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
