// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::graph::{AttributeId, ExpressionId, JoinKeyPair, RelationId};

use crate::physical::join_reorder::join_set::JoinSet;

/// A leaf relation participating in a multi-way inner/cross join component.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct QueryRelation {
    pub relation: RelationId,
    pub attributes: Vec<AttributeId>,
    /// Estimated cardinality in fixed-point milli-units (`1000` = `1.0` row).
    pub cardinality_milli: u128,
}

/// A join edge connecting two subsets of relations in the join hypergraph.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct JoinEdge {
    pub left_set: JoinSet,
    pub right_set: JoinSet,
    pub equi_keys: Vec<JoinKeyPair>,
    pub filter: Option<ExpressionId>,
}

/// Join hypergraph over a connected component of inner/cross joins.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct JoinGraph {
    pub relations: Vec<QueryRelation>,
    pub edges: Vec<JoinEdge>,
    /// Precomputed 1-hop neighbor bitmask for each relation index.
    pub neighbors: Vec<JoinSet>,
}

impl JoinGraph {
    pub fn new(relations: Vec<QueryRelation>, edges: Vec<JoinEdge>) -> Self {
        let n = relations.len();
        let mut neighbors = vec![JoinSet::empty(); n];
        let mut e = 0usize;
        while e < edges.len() {
            let combined = edges[e].left_set.union(edges[e].right_set);
            let mut i = 0usize;
            while i < n {
                if combined.contains(i) {
                    let single = JoinSet::singleton(i).unwrap_or(JoinSet::empty());
                    neighbors[i] = neighbors[i].union(combined.difference(single));
                }
                i += 1;
            }
            e += 1;
        }
        Self {
            relations,
            edges,
            neighbors,
        }
    }

    pub fn relation_count(&self) -> usize {
        self.relations.len()
    }

    pub fn full_set(&self) -> JoinSet {
        JoinSet::prefix_mask(self.relations.len())
    }

    /// Returns all direct neighbors of `subset` excluding `excluded`.
    pub fn neighborhood(&self, subset: JoinSet, excluded: JoinSet) -> JoinSet {
        let mut result = JoinSet::empty();
        let mut i = 0usize;
        while i < self.neighbors.len() {
            if subset.contains(i) {
                result = result.union(self.neighbors[i]);
            }
            i += 1;
        }
        result.difference(subset).difference(excluded)
    }

    /// Collects all edge indices that connect `left` and `right` (each edge must be completely
    /// contained in `left U right` and touch both `left` and `right`).
    pub fn connecting_edges(&self, left: JoinSet, right: JoinSet) -> Vec<usize> {
        let union = left.union(right);
        let mut matched = Vec::new();
        let mut e = 0usize;
        while e < self.edges.len() {
            let edge = &self.edges[e];
            let edge_nodes = edge.left_set.union(edge.right_set);
            if edge_nodes.is_subset(union)
                && !edge_nodes.is_disjoint(left)
                && !edge_nodes.is_disjoint(right)
            {
                matched.push(e);
            }
            e += 1;
        }
        matched
    }

    /// Returns true if there is at least one join edge connecting `left` and `right`.
    pub fn has_connecting_edge(&self, left: JoinSet, right: JoinSet) -> bool {
        let union = left.union(right);
        let mut e = 0usize;
        while e < self.edges.len() {
            let edge = &self.edges[e];
            let edge_nodes = edge.left_set.union(edge.right_set);
            if edge_nodes.is_subset(union)
                && !edge_nodes.is_disjoint(left)
                && !edge_nodes.is_disjoint(right)
            {
                return true;
            }
            e += 1;
        }
        false
    }
}
