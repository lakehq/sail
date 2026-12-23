// SPDX-License-Identifier: Apache-2.0

use alloc::vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::{Origin, PlanGraph, PlanRoot, RelationId};

/// Bottom-up relation rewriter used with `rewrite_reachable_relations`.
pub trait RelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId>;
}

/// Returns a remapped `RelationId` from a partial relation table.
pub fn require_mapped_relation(
    map: &[Option<RelationId>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some(&Some(mapped)) = map.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(mapped)
}

/// Selects the remapped relation root when `graph` is rooted at a relation.
pub fn select_mapped_relation_root(
    graph: &mut PlanGraph,
    relation_map: &[Option<RelationId>],
) -> PlanResult<()> {
    if let PlanRoot::Relation(root) = graph.root() {
        let mapped = require_mapped_relation(relation_map, root, Origin::none())?;
        graph.select_relation_root(mapped)?;
    }
    Ok(())
}

/// Rewrites all reachable relations in topological order, updates the relation root, and compacts
/// the resulting graph.
pub fn rewrite_reachable_relations<R: RelationRewriter>(
    mut graph: PlanGraph,
    rewriter: &mut R,
) -> PlanResult<PlanGraph> {
    let original_count = graph.relations().len();
    let reachable = graph.reachable_relations();
    let mut relation_map = vec![None; original_count];
    rewrite_reachable_relations_loop(
        &mut graph,
        original_count,
        reachable.as_slice(),
        relation_map.as_mut_slice(),
        rewriter,
    )?;
    select_mapped_relation_root(&mut graph, relation_map.as_slice())?;
    graph.compact()
}

fn rewrite_reachable_relations_loop<R: RelationRewriter>(
    graph: &mut PlanGraph,
    original_count: usize,
    reachable: &[bool],
    relation_map: &mut [Option<RelationId>],
    rewriter: &mut R,
) -> PlanResult<()> {
    for i in 0..original_count {
        if i < reachable.len() && reachable[i] {
            let rewritten = rewriter.rewrite_relation(graph, RelationId(i as u32), relation_map)?;
            relation_map[i] = Some(rewritten);
        }
    }
    Ok(())
}
