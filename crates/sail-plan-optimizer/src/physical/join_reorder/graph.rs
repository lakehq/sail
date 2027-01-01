// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::graph::{AttributeId, ExpressionId, JoinKeyPair, RelationId};

use crate::physical::join_reorder::join_set::JoinSet;

/// A leaf relation participating in a multi-way join component.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct QueryRelation {
    pub relation: RelationId,
    pub attributes: Vec<AttributeId>,
    /// Per-attribute estimated domain size (TDom from distinct_count or discrete [min, max]).
    pub column_domains: Vec<Option<u64>>,
    /// Per-attribute flag indicating whether explicit distinct_count statistics were present.
    pub column_has_distinct: Vec<bool>,
    /// Estimated post-filter cardinality in fixed-point milli-units (`1000` = `1.0` row).
    pub cardinality_milli: u128,
    /// Estimated base (pre-local-filter) cardinality in fixed-point milli-units for anchor scoring.
    pub base_cardinality_milli: u128,
}

/// Resolved endpoint metadata for an equi-join key pair, carrying relation index and column index
/// when the key expression is a bare resolved column.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct EquiKeyEndpoint {
    pub relation_idx: Option<usize>,
    pub column_idx: Option<usize>,
}

/// A join hyperedge connecting two subsets of relations in the join hypergraph.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct JoinEdge {
    pub left_set: JoinSet,
    pub right_set: JoinSet,
    pub equi_keys: Vec<JoinKeyPair>,
    pub equi_endpoints: Vec<(EquiKeyEndpoint, EquiKeyEndpoint)>,
    pub filter: Option<ExpressionId>,
}

/// Join hypergraph over a component of inner/cross joins supporting true DPhyp hypernode
/// neighborhoods and per-column TDom/NDV statistics.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct JoinGraph {
    pub relations: Vec<QueryRelation>,
    pub edges: Vec<JoinEdge>,
}

impl JoinGraph {
    pub fn new(relations: Vec<QueryRelation>, edges: Vec<JoinEdge>) -> Self {
        Self { relations, edges }
    }

    pub fn relation_count(&self) -> usize {
        self.relations.len()
    }

    pub fn full_set(&self) -> JoinSet {
        JoinSet::prefix_mask(self.relations.len())
    }

    /// Returns the minimized set of neighbor hypernodes of `subset` excluding `excluded`
    /// (Moerkotte & Neumann DPhyp hypergraph neighborhood).
    pub fn get_neighbors(&self, subset: JoinSet, excluded: JoinSet) -> Vec<JoinSet> {
        let blocked = subset.union(excluded);
        let mut raw: Vec<JoinSet> = Vec::new();
        let mut e = 0usize;
        while e < self.edges.len() {
            let edge = &self.edges[e];
            if edge.left_set.is_subset(subset)
                && edge.right_set.is_disjoint(blocked)
                && !edge.right_set.is_empty()
            {
                raw.push(edge.right_set);
            }
            if edge.right_set.is_subset(subset)
                && edge.left_set.is_disjoint(blocked)
                && !edge.left_set.is_empty()
            {
                raw.push(edge.left_set);
            }
            e += 1;
        }
        minimize_hypernodes(raw)
    }

    /// Collects all edge indices that connect `left` and `right` (each hyperedge must have
    /// one endpoint contained in `left` and the other contained in `right`, or touch both while
    /// being wholly contained in `left U right`).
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

    /// Returns the estimated TDom (distinct-value domain) for a relation column, falling back
    /// to the relation cardinality when column statistics are absent.
    pub fn endpoint_tdom(&self, ep: EquiKeyEndpoint) -> Option<u64> {
        let rel_idx = ep.relation_idx?;
        let rel = self.relations.get(rel_idx)?;
        if let Some(col_idx) = ep.column_idx
            && let Some(Some(dom)) = rel.column_domains.get(col_idx)
            && *dom > 0
        {
            return Some(*dom);
        }
        let rel_rows = rel.cardinality_milli / 1000;
        if rel_rows > 0 {
            Some(if rel_rows > u64::MAX as u128 {
                u64::MAX
            } else {
                rel_rows as u64
            })
        } else {
            Some(1)
        }
    }

    /// Returns whether an equi-join key endpoint has explicit distinct-count statistics.
    pub fn endpoint_has_distinct_stat(&self, ep: EquiKeyEndpoint) -> bool {
        let Some(rel_idx) = ep.relation_idx else {
            return false;
        };
        let Some(col_idx) = ep.column_idx else {
            return false;
        };
        let Some(rel) = self.relations.get(rel_idx) else {
            return false;
        };
        match rel.column_has_distinct.get(col_idx) {
            Some(v) => *v,
            None => false,
        }
    }

    /// Returns true when join-key NDV confidence is low for this edge (at least one equi-key
    /// pair lacks explicit distinct-count statistics on both sides).
    pub fn edge_is_low_confidence(&self, edge_index: usize) -> bool {
        let Some(edge) = self.edges.get(edge_index) else {
            return false;
        };
        if edge.equi_endpoints.is_empty() {
            return false;
        }
        let mut i = 0usize;
        while i < edge.equi_endpoints.len() {
            let (l_ep, r_ep) = edge.equi_endpoints[i];
            if !self.endpoint_has_distinct_stat(l_ep) && !self.endpoint_has_distinct_stat(r_ep) {
                return true;
            }
            i += 1;
        }
        false
    }
}

/// Removes duplicate and superset hypernodes so DPhyp enumerates each minimal neighbor once.
fn minimize_hypernodes(raw: Vec<JoinSet>) -> Vec<JoinSet> {
    let mut result: Vec<JoinSet> = Vec::with_capacity(raw.len());
    let mut i = 0usize;
    while i < raw.len() {
        let cand = raw[i];
        let mut dominated = false;
        let mut j = 0usize;
        while !dominated && j < raw.len() {
            if i != j {
                let other = raw[j];
                if other.is_subset(cand) && (other != cand || j < i) {
                    dominated = true;
                }
            }
            j += 1;
        }
        if !dominated {
            result.push(cand);
        }
        i += 1;
    }
    result
}
