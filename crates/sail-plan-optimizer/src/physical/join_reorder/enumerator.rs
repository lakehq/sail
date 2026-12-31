// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::physical::helpers::min_usize;
use crate::physical::join_reorder::cost_model::CostModel;
use crate::physical::join_reorder::dp_plan::{DpPlan, JoinTree};
use crate::physical::join_reorder::graph::JoinGraph;
use crate::physical::join_reorder::join_set::JoinSet;

/// DPccp + greedy fallback join order enumerator using flat sorted `Vec` storage (Lean-safe,
/// zero `HashMap`, zero floating-point math).
pub struct JoinEnumerator {
    emit_threshold: usize,
    emit_count: usize,
    /// Table mapping `JoinSet` -> best `DpPlan` (stored in a flat Vec for `no_std`/Lean).
    table: Vec<DpPlan>,
}

impl JoinEnumerator {
    pub fn new(emit_threshold: usize) -> Self {
        Self {
            emit_threshold,
            emit_count: 0,
            table: Vec::new(),
        }
    }

    fn lookup_index_from(&self, set: JoinSet, i: usize) -> Option<usize> {
        if i >= self.table.len() {
            return None;
        }
        if self.table[i].join_set == set {
            return Some(i);
        }
        self.lookup_index_from(set, i + 1)
    }

    fn lookup_index(&self, set: JoinSet) -> Option<usize> {
        self.lookup_index_from(set, 0)
    }

    pub fn lookup(&self, set: JoinSet) -> Option<&DpPlan> {
        let idx = self.lookup_index(set)?;
        Some(&self.table[idx])
    }

    fn insert_or_update(&mut self, plan: DpPlan) {
        if let Some(idx) = self.lookup_index(plan.join_set) {
            if plan.cost_milli < self.table[idx].cost_milli {
                self.table[idx] = plan;
            }
            return;
        }
        self.table.push(plan);
    }

    fn init_leaves(&mut self, graph: &JoinGraph, n: usize) -> bool {
        let mut ok = true;
        let mut i = 0usize;
        while ok && i < n {
            let card = graph.relations[i].cardinality_milli;
            match DpPlan::leaf(i, card) {
                Some(leaf) => self.insert_or_update(leaf),
                None => ok = false,
            }
            i += 1;
        }
        ok
    }

    /// Runs DPccp enumeration; if the emit threshold is exceeded or the graph is disconnected,
    /// falls back cleanly to a greedy connected join builder.
    pub fn solve(&mut self, graph: &JoinGraph, cost_model: &CostModel) -> Option<JoinSet> {
        let n = graph.relation_count();
        if !(2..=JoinSet::MAX_RELATIONS).contains(&n) {
            return None;
        }
        if !self.init_leaves(graph, n) {
            return None;
        }

        // Run DPccp from highest index down to 0.
        let mut idx = n;
        let mut keep_going = true;
        while keep_going && idx > 0 {
            idx -= 1;
            if self.emit_count >= self.emit_threshold {
                keep_going = false;
            } else {
                match JoinSet::singleton(idx) {
                    Some(single) => {
                        let excluded = JoinSet::prefix_mask(idx).union(single);
                        self.emit_csg(graph, cost_model, single);
                        self.enumerate_csg_rec(graph, cost_model, single, excluded);
                    }
                    None => keep_going = false,
                }
            }
        }

        let full = graph.full_set();
        if self.lookup(full).is_some() {
            return Some(full);
        }

        // Greedy fallback when threshold was exceeded or graph has disconnected components.
        self.solve_greedy(graph, cost_model)
    }

    fn emit_csg(&mut self, graph: &JoinGraph, cost_model: &CostModel, s1: JoinSet) {
        if self.emit_count >= self.emit_threshold {
            return;
        }
        let Some(min_elem) = s1.min_element() else {
            return;
        };
        let excluded = s1.union(JoinSet::prefix_mask(min_elem));
        let neighborhood = graph.neighborhood(s1, excluded);
        let n = graph.relation_count();
        self.emit_csg_down(graph, cost_model, s1, excluded, neighborhood, n);
    }

    fn emit_csg_down(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        excluded: JoinSet,
        neighborhood: JoinSet,
        idx: usize,
    ) {
        if idx == 0 || self.emit_count >= self.emit_threshold {
            return;
        }
        let next_idx = idx - 1;
        if neighborhood.contains(next_idx)
            && let Some(s2) = JoinSet::singleton(next_idx)
        {
            self.emit_csg_cmp(graph, cost_model, s1, s2);
            let next_excluded =
                excluded.union(neighborhood.intersect(JoinSet::prefix_mask(next_idx)));
            self.enumerate_cmp_rec(graph, cost_model, s1, s2, next_excluded);
        }
        self.emit_csg_down(graph, cost_model, s1, excluded, neighborhood, next_idx);
    }

    fn enumerate_csg_rec(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        excluded: JoinSet,
    ) {
        if self.emit_count >= self.emit_threshold {
            return;
        }
        let neighborhood = graph.neighborhood(s1, excluded);
        if neighborhood.is_empty() {
            return;
        }
        let subsets = non_empty_subsets(neighborhood, graph.relation_count());
        self.emit_csg_subsets(graph, cost_model, s1, subsets.as_slice(), 0);
        let next_excluded = excluded.union(neighborhood);
        self.enumerate_csg_subsets(graph, cost_model, s1, next_excluded, subsets.as_slice(), 0);
    }

    fn emit_csg_subsets(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        subsets: &[JoinSet],
        i: usize,
    ) {
        if i >= subsets.len() || self.emit_count >= self.emit_threshold {
            return;
        }
        let next_s1 = s1.union(subsets[i]);
        if self.lookup(next_s1).is_some() {
            self.emit_csg(graph, cost_model, next_s1);
        }
        self.emit_csg_subsets(graph, cost_model, s1, subsets, i + 1);
    }

    fn enumerate_csg_subsets(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        next_excluded: JoinSet,
        subsets: &[JoinSet],
        j: usize,
    ) {
        if j >= subsets.len() || self.emit_count >= self.emit_threshold {
            return;
        }
        let next_s1 = s1.union(subsets[j]);
        self.enumerate_csg_rec(graph, cost_model, next_s1, next_excluded);
        self.enumerate_csg_subsets(graph, cost_model, s1, next_excluded, subsets, j + 1);
    }

    fn enumerate_cmp_rec(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        s2: JoinSet,
        excluded: JoinSet,
    ) {
        if self.emit_count >= self.emit_threshold {
            return;
        }
        let neighborhood = graph.neighborhood(s2, excluded);
        if neighborhood.is_empty() {
            return;
        }
        let subsets = non_empty_subsets(neighborhood, graph.relation_count());
        let mut i = 0usize;
        while i < subsets.len() && self.emit_count < self.emit_threshold {
            let next_s2 = s2.union(subsets[i]);
            if self.lookup(next_s2).is_some() {
                self.emit_csg_cmp(graph, cost_model, s1, next_s2);
            }
            i += 1;
        }
        let next_excluded = excluded.union(neighborhood);
        self.enumerate_cmp_subsets(
            graph,
            cost_model,
            s1,
            s2,
            next_excluded,
            subsets.as_slice(),
            0,
        );
    }

    fn enumerate_cmp_subsets(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        s2: JoinSet,
        next_excluded: JoinSet,
        subsets: &[JoinSet],
        j: usize,
    ) {
        if j >= subsets.len() || self.emit_count >= self.emit_threshold {
            return;
        }
        let next_s2 = s2.union(subsets[j]);
        self.enumerate_cmp_rec(graph, cost_model, s1, next_s2, next_excluded);
        self.enumerate_cmp_subsets(graph, cost_model, s1, s2, next_excluded, subsets, j + 1);
    }

    fn emit_csg_cmp(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        s2: JoinSet,
    ) {
        if self.emit_count >= self.emit_threshold {
            return;
        }
        let (Some(p1), Some(p2)) = (self.lookup(s1).cloned(), self.lookup(s2).cloned()) else {
            return;
        };
        let edges = graph.connecting_edges(s1, s2);
        if edges.is_empty() {
            return;
        }
        self.emit_count += 1;
        let card = cost_model.estimate_join_cardinality(graph, &p1, &p2, edges.as_slice());

        // Evaluate both orientations (s1 as build vs s2 as build) because build/probe costs differ.
        let cost_12 = cost_model.compute_cost(&p1, &p2, card);
        let cost_21 = cost_model.compute_cost(&p2, &p1, card);
        let union = s1.union(s2);
        let candidate = if cost_12 <= cost_21 {
            DpPlan {
                join_set: union,
                tree: JoinTree::Join {
                    left: s1,
                    right: s2,
                    edge_indices: edges,
                },
                cardinality_milli: card,
                cost_milli: cost_12,
            }
        } else {
            DpPlan {
                join_set: union,
                tree: JoinTree::Join {
                    left: s2,
                    right: s1,
                    edge_indices: edges,
                },
                cardinality_milli: card,
                cost_milli: cost_21,
            }
        };
        self.insert_or_update(candidate);
    }

    fn ensure_greedy_leaf(&mut self, graph: &JoinGraph, i: usize, s: JoinSet) -> bool {
        if self.lookup(s).is_some() {
            return true;
        }
        let card = graph.relations[i].cardinality_milli;
        match DpPlan::leaf(i, card) {
            Some(leaf) => {
                self.insert_or_update(leaf);
                true
            }
            None => false,
        }
    }

    fn init_greedy_active(&mut self, graph: &JoinGraph, n: usize) -> Option<Vec<JoinSet>> {
        let mut active: Vec<JoinSet> = Vec::with_capacity(n);
        let mut ok = true;
        let mut i = 0usize;
        while ok && i < n {
            match JoinSet::singleton(i) {
                Some(s) => {
                    ok = self.ensure_greedy_leaf(graph, i, s);
                    if ok {
                        active.push(s);
                    }
                }
                None => ok = false,
            }
            i += 1;
        }
        if ok { Some(active) } else { None }
    }

    fn evaluate_greedy_pair(
        &self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        sa: JoinSet,
        sb: JoinSet,
    ) -> Option<(bool, DpPlan)> {
        let connected = graph.has_connecting_edge(sa, sb);
        let pa = self.lookup(sa)?.clone();
        let pb = self.lookup(sb)?.clone();
        let edges = graph.connecting_edges(sa, sb);
        let card = cost_model.estimate_join_cardinality(graph, &pa, &pb, edges.as_slice());
        let cost_ab = cost_model.compute_cost(&pa, &pb, card);
        let cost_ba = cost_model.compute_cost(&pb, &pa, card);
        let cand = if cost_ab <= cost_ba {
            DpPlan {
                join_set: sa.union(sb),
                tree: JoinTree::Join {
                    left: sa,
                    right: sb,
                    edge_indices: edges,
                },
                cardinality_milli: card,
                cost_milli: cost_ab,
            }
        } else {
            DpPlan {
                join_set: sa.union(sb),
                tree: JoinTree::Join {
                    left: sb,
                    right: sa,
                    edge_indices: edges,
                },
                cardinality_milli: card,
                cost_milli: cost_ba,
            }
        };
        Some((connected, cand))
    }

    fn find_best_greedy_pair(
        &self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        active: &[JoinSet],
    ) -> Option<(usize, usize, DpPlan)> {
        let mut best: Option<(usize, usize, DpPlan)> = None;
        let mut has_best = false;
        let mut best_cost: u128 = 0;
        let mut prefer_connected = false;
        let mut a = 0usize;
        while a < active.len() {
            let mut b = a + 1;
            while b < active.len() {
                if let Some((connected, cand)) =
                    self.evaluate_greedy_pair(graph, cost_model, active[a], active[b])
                {
                    let allowed = !(prefer_connected & !connected);
                    if allowed {
                        let newly_conn = connected & !prefer_connected;
                        let cheaper = cand.cost_milli < best_cost;
                        let take = !has_best | newly_conn | cheaper;
                        if take {
                            has_best = true;
                            best_cost = cand.cost_milli;
                            prefer_connected |= connected;
                            best = Some((a, b, cand));
                        }
                    }
                }
                b += 1;
            }
            a += 1;
        }
        best
    }

    fn solve_greedy(&mut self, graph: &JoinGraph, cost_model: &CostModel) -> Option<JoinSet> {
        let n = graph.relation_count();
        let mut active = self.init_greedy_active(graph, n)?;
        let mut ok = true;
        while ok && active.len() > 1 {
            match self.find_best_greedy_pair(graph, cost_model, active.as_slice()) {
                Some((idx_a, idx_b, merged)) => {
                    let merged_set = merged.join_set;
                    self.insert_or_update(merged);
                    active.remove(idx_b);
                    active[idx_a] = merged_set;
                }
                None => ok = false,
            }
        }
        if !ok || active.is_empty() {
            return None;
        }
        Some(active[0])
    }
}

/// Enumerates all non-empty subsets of `mask` (bounded so enumeration stays tractable).
fn non_empty_subsets(mask: JoinSet, relation_count: usize) -> Vec<JoinSet> {
    let mut elements = Vec::new();
    let mut i = 0usize;
    while i < relation_count {
        if mask.contains(i) {
            elements.push(i);
        }
        i += 1;
    }
    // Cap direct subset expansion at 10 bits (1023 subsets) per step to prevent blowup.
    let cap = min_usize(elements.len(), 10);
    let total = 1usize << cap;
    let mut result = Vec::with_capacity(total.saturating_sub(1));
    let mut sub = 1usize;
    while sub < total {
        let mut bits = 0u64;
        let mut k = 0usize;
        while k < cap {
            if (sub & (1usize << k)) != 0 {
                bits |= 1u64 << (elements[k] as u32);
            }
            k += 1;
        }
        result.push(JoinSet::from_bits(bits));
        sub += 1;
    }
    result
}
