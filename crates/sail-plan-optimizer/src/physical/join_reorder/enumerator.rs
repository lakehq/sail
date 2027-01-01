// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::physical::helpers::{FIXED_SCALE, max_u128};
use crate::physical::join_reorder::cost_model::CostModel;
use crate::physical::join_reorder::dp_plan::{DpPlan, JoinTree};
use crate::physical::join_reorder::graph::JoinGraph;
use crate::physical::join_reorder::join_set::JoinSet;

/// Fact-anchor heuristic defaults matching `sail-physical-optimizer` (`JoinReorderOptions`).
const FACT_ANCHOR_MIN_RELATIONS: usize = 5;
const FACT_ANCHOR_RELATIVE_THRESHOLD_MILLI: u128 = 250; // 0.25
const FACT_ANCHOR_MIN_SHARE_MILLI: u128 = 550; // 0.55
const FACT_ANCHOR_PENALTY_MULTIPLIER_MILLI: u128 = 8000; // 8.0
const CROSS_JOIN_GREEDY_PENALTY_MILLI: u128 = 1_000_000 * FIXED_SCALE;
const MAX_EXACT_NEIGHBOR_HYPERNODES: usize = 16;

/// DPhyp + left-deep greedy fallback join order enumerator using flat `Vec` storage (Lean-safe,
/// zero `HashMap`, zero floating-point math) with fact-anchor heuristic and unanchored chord
/// penalty.
pub struct JoinEnumerator {
    emit_threshold: usize,
    emit_count: usize,
    threshold_exceeded: bool,
    /// Table mapping `JoinSet` -> best `DpPlan` (stored in a flat Vec for `no_std`/Lean).
    table: Vec<DpPlan>,
    anchor_relations: JoinSet,
    enable_fact_anchor_heuristic: bool,
}

impl JoinEnumerator {
    pub fn new(emit_threshold: usize) -> Self {
        Self {
            emit_threshold,
            emit_count: 0,
            threshold_exceeded: false,
            table: Vec::new(),
            anchor_relations: JoinSet::empty(),
            enable_fact_anchor_heuristic: false,
        }
    }

    fn lookup_index(&self, set: JoinSet) -> Option<usize> {
        let mut i = 0usize;
        while i < self.table.len() {
            if self.table[i].join_set == set {
                return Some(i);
            }
            i += 1;
        }
        None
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

    fn derive_anchor_relations(graph: &JoinGraph) -> (JoinSet, bool) {
        let n = graph.relation_count();
        if n == 0 {
            return (JoinSet::empty(), false);
        }
        let total = sum_base_cardinalities(graph, n);
        let (max_idx, max_base) = find_max_base_relation(graph, n);
        if max_base == 0 || total == 0 {
            return (JoinSet::empty(), false);
        }
        let threshold = max_base.saturating_mul(FACT_ANCHOR_RELATIVE_THRESHOLD_MILLI) / FIXED_SCALE;
        let (mut anchors, mut anchor_total, mut anchor_count) =
            collect_threshold_anchors(graph, n, threshold);
        if anchors.is_empty()
            && let Some(s) = JoinSet::singleton(max_idx)
        {
            anchors = s;
            anchor_total = max_base;
            anchor_count = 1;
        }
        let anchor_share_milli = anchor_total.saturating_mul(FIXED_SCALE) / total;
        let max_allowed = if n / 2 > 1 { n / 2 } else { 1 };
        let enabled = n >= FACT_ANCHOR_MIN_RELATIONS
            && anchor_count > 0
            && anchor_count <= max_allowed
            && anchor_share_milli >= FACT_ANCHOR_MIN_SHARE_MILLI;
        (anchors, enabled)
    }

    fn should_apply_fact_anchor_penalty(
        &self,
        graph: &JoinGraph,
        parent: JoinSet,
        edge_indices: &[usize],
    ) -> bool {
        if !self.enable_fact_anchor_heuristic {
            return false;
        }
        if !parent.is_disjoint(self.anchor_relations) {
            return false;
        }
        let mut i = 0usize;
        while i < edge_indices.len() {
            if graph.edge_is_low_confidence(edge_indices[i]) {
                return true;
            }
            i += 1;
        }
        false
    }

    /// Returns true when joining `left` and `right` speculates on a chord of an external
    /// equi-join cycle whose alternate path passes through an anchor relation.
    fn is_unanchored_equi_chord(
        &self,
        graph: &JoinGraph,
        left: JoinSet,
        right: JoinSet,
        parent: JoinSet,
    ) -> bool {
        let mut remaining_anchors = self.anchor_relations.difference(parent);
        let mut found = false;
        let mut keep_going = true;
        while keep_going && !found {
            match remaining_anchors.min_element() {
                None => keep_going = false,
                Some(seed_rel) => match JoinSet::singleton(seed_rel) {
                    None => keep_going = false,
                    Some(seed_set) => {
                        let comp = expand_anchor_component(graph, seed_set, parent);
                        remaining_anchors = remaining_anchors.difference(comp);
                        if component_touches_side(graph, comp, left)
                            && component_touches_side(graph, comp, right)
                        {
                            found = true;
                        }
                    }
                },
            }
        }
        found
    }

    /// Runs DPhyp enumeration. If the emit threshold is exceeded or the graph is disconnected,
    /// falls back cleanly to a strict left-deep greedy join builder anchored at the largest
    /// relation.
    pub fn solve(&mut self, graph: &JoinGraph, cost_model: &CostModel) -> Option<JoinSet> {
        let n = graph.relation_count();
        if !(2..=JoinSet::MAX_RELATIONS).contains(&n) {
            return None;
        }
        let (anchors, enabled) = Self::derive_anchor_relations(graph);
        self.anchor_relations = anchors;
        self.enable_fact_anchor_heuristic = enabled;

        if !self.init_leaves(graph, n) {
            return None;
        }

        // Run DPhyp from highest index down to 0.
        let mut idx = n;
        let mut keep_going = true;
        while keep_going && idx > 0 {
            idx -= 1;
            if self.threshold_exceeded || self.emit_count >= self.emit_threshold {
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

        // Left-deep greedy fallback when threshold was exceeded or graph is disconnected.
        self.solve_greedy(graph, cost_model)
    }

    fn emit_csg(&mut self, graph: &JoinGraph, cost_model: &CostModel, s1: JoinSet) {
        if self.threshold_exceeded || self.emit_count >= self.emit_threshold {
            return;
        }
        let Some(min_elem) = s1.min_element() else {
            return;
        };
        let excluded = s1.union(JoinSet::prefix_mask(min_elem));
        let neighbors = graph.get_neighbors(s1, excluded);
        if neighbors.is_empty() {
            return;
        }
        let mut i = neighbors.len();
        while i > 0 && !self.threshold_exceeded && self.emit_count < self.emit_threshold {
            i -= 1;
            let s2 = neighbors[i];
            if self.lookup(s2).is_some() {
                self.emit_csg_cmp(graph, cost_model, s1, s2);
            }
            let mut next_excluded = excluded;
            let mut j = 0usize;
            while j < i {
                next_excluded = next_excluded.union(neighbors[j]);
                j += 1;
            }
            next_excluded = next_excluded.union(s2);
            self.enumerate_cmp_rec(graph, cost_model, s1, s2, next_excluded);
        }
    }

    fn enumerate_csg_rec(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        initial_s1: JoinSet,
        initial_excluded: JoinSet,
    ) {
        let mut stack: Vec<(JoinSet, JoinSet)> = Vec::new();
        stack.push((initial_s1, initial_excluded));
        let mut keep_going = true;
        while keep_going && !self.threshold_exceeded && self.emit_count < self.emit_threshold {
            match stack.pop() {
                None => keep_going = false,
                Some((s1, excluded)) => {
                    let neighbors = graph.get_neighbors(s1, excluded);
                    if neighbors.len() > MAX_EXACT_NEIGHBOR_HYPERNODES {
                        self.threshold_exceeded = true;
                    } else if !neighbors.is_empty() {
                        let unions = neighbor_subset_unions(neighbors.as_slice());
                        let mut i = 0usize;
                        while i < unions.len()
                            && !self.threshold_exceeded
                            && self.emit_count < self.emit_threshold
                        {
                            let next_s1 = s1.union(unions[i]);
                            if self.lookup(next_s1).is_some() {
                                self.emit_csg(graph, cost_model, next_s1);
                            }
                            i += 1;
                        }
                        let next_excluded = excluded.union(union_all(neighbors.as_slice()));
                        let mut j = unions.len();
                        while j > 0
                            && !self.threshold_exceeded
                            && self.emit_count < self.emit_threshold
                        {
                            j -= 1;
                            let next_s1 = s1.union(unions[j]);
                            stack.push((next_s1, next_excluded));
                        }
                    }
                }
            }
        }
    }

    fn enumerate_cmp_rec(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        initial_s2: JoinSet,
        initial_excluded: JoinSet,
    ) {
        let mut stack: Vec<(JoinSet, JoinSet)> = Vec::new();
        stack.push((initial_s2, initial_excluded));
        let mut keep_going = true;
        while keep_going && !self.threshold_exceeded && self.emit_count < self.emit_threshold {
            match stack.pop() {
                None => keep_going = false,
                Some((s2, excluded)) => {
                    let neighbors = graph.get_neighbors(s2, excluded);
                    if neighbors.len() > MAX_EXACT_NEIGHBOR_HYPERNODES {
                        self.threshold_exceeded = true;
                    } else if !neighbors.is_empty() {
                        let unions = neighbor_subset_unions(neighbors.as_slice());
                        let mut i = 0usize;
                        while i < unions.len()
                            && !self.threshold_exceeded
                            && self.emit_count < self.emit_threshold
                        {
                            let next_s2 = s2.union(unions[i]);
                            if self.lookup(next_s2).is_some() {
                                self.emit_csg_cmp(graph, cost_model, s1, next_s2);
                            }
                            i += 1;
                        }
                        let next_excluded = excluded.union(union_all(neighbors.as_slice()));
                        let mut j = unions.len();
                        while j > 0
                            && !self.threshold_exceeded
                            && self.emit_count < self.emit_threshold
                        {
                            j -= 1;
                            let next_s2 = s2.union(unions[j]);
                            stack.push((next_s2, next_excluded));
                        }
                    }
                }
            }
        }
    }

    fn emit_csg_cmp(
        &mut self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        s1: JoinSet,
        s2: JoinSet,
    ) {
        if self.threshold_exceeded || self.emit_count >= self.emit_threshold {
            self.threshold_exceeded = true;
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
        let (phys_left, phys_right, mut new_cost) = if cost_21 < cost_12 {
            (s2, s1, cost_21)
        } else {
            (s1, s2, cost_12)
        };

        if self.should_apply_fact_anchor_penalty(graph, union, edges.as_slice()) {
            let mut penalty =
                card.saturating_mul(FACT_ANCHOR_PENALTY_MULTIPLIER_MILLI) / FIXED_SCALE;
            if self.is_unanchored_equi_chord(graph, phys_left, phys_right, union) {
                let exposure =
                    p1.cardinality_milli.saturating_mul(p2.cardinality_milli) / (FIXED_SCALE * 10);
                let chord_penalty =
                    exposure.saturating_mul(FACT_ANCHOR_PENALTY_MULTIPLIER_MILLI) / FIXED_SCALE;
                penalty = max_u128(penalty, chord_penalty);
            }
            new_cost = new_cost.saturating_add(penalty);
        }

        let candidate = DpPlan {
            join_set: union,
            tree: JoinTree::Join {
                left: phys_left,
                right: phys_right,
                edge_indices: edges,
            },
            cardinality_milli: card,
            cost_milli: new_cost,
        };
        self.insert_or_update(candidate);
    }

    fn find_best_greedy_connected(
        &self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        current_set: JoinSet,
        current_plan: &DpPlan,
        remaining: JoinSet,
        n: usize,
    ) -> Option<(usize, u128, u128)> {
        let mut best: Option<(usize, u128, u128)> = None;
        let mut cand = 0usize;
        while cand < n {
            let next_best = if remaining.contains(cand) {
                match JoinSet::singleton(cand) {
                    Some(next_set) => match self.lookup(next_set) {
                        Some(next_plan) => {
                            let edges = graph.connecting_edges(current_set, next_set);
                            if edges.is_empty() {
                                best
                            } else {
                                let new_card = cost_model.estimate_join_cardinality(
                                    graph,
                                    current_plan,
                                    next_plan,
                                    edges.as_slice(),
                                );
                                let new_cost =
                                    cost_model.compute_cost(current_plan, next_plan, new_card);
                                pick_better_greedy(best, (cand, new_card, new_cost))
                            }
                        }
                        None => best,
                    },
                    None => best,
                }
            } else {
                best
            };
            best = next_best;
            cand += 1;
        }
        best
    }

    fn find_best_greedy_cross(
        &self,
        cost_model: &CostModel,
        current_plan: &DpPlan,
        remaining: JoinSet,
        n: usize,
    ) -> Option<(usize, u128, u128)> {
        let mut best: Option<(usize, u128, u128)> = None;
        let mut cand = 0usize;
        while cand < n {
            let next_best = if remaining.contains(cand) {
                match JoinSet::singleton(cand) {
                    Some(next_set) => match self.lookup(next_set) {
                        Some(next_plan) => {
                            let new_card = max_u128(
                                current_plan
                                    .cardinality_milli
                                    .saturating_mul(next_plan.cardinality_milli)
                                    / FIXED_SCALE,
                                FIXED_SCALE,
                            );
                            let new_cost = cost_model
                                .compute_cost(current_plan, next_plan, new_card)
                                .saturating_add(CROSS_JOIN_GREEDY_PENALTY_MILLI);
                            pick_better_greedy(best, (cand, new_card, new_cost))
                        }
                        None => best,
                    },
                    None => best,
                }
            } else {
                best
            };
            best = next_best;
            cand += 1;
        }
        best
    }

    fn find_next_greedy_step(
        &self,
        graph: &JoinGraph,
        cost_model: &CostModel,
        current_set: JoinSet,
        current_plan: &DpPlan,
        remaining: JoinSet,
        n: usize,
    ) -> Option<(usize, u128, u128, bool)> {
        if let Some((rel, card, cost)) = self.find_best_greedy_connected(
            graph,
            cost_model,
            current_set,
            current_plan,
            remaining,
            n,
        ) {
            return Some((rel, card, cost, true));
        }
        let (rel, card, cost) =
            self.find_best_greedy_cross(cost_model, current_plan, remaining, n)?;
        Some((rel, card, cost, false))
    }

    /// Strict left-deep greedy fallback anchored at the largest base relation (matching
    /// `sail-physical-optimizer` `PlanEnumerator::solve_greedy`).
    fn solve_greedy(&mut self, graph: &JoinGraph, cost_model: &CostModel) -> Option<JoinSet> {
        let n = graph.relation_count();
        if n == 0 {
            return None;
        }
        let full = graph.full_set();
        if self.lookup(full).is_some() {
            return Some(full);
        }

        // Start from the largest base relation (typically fact table in star/snowflake schemas).
        let start_rel = find_max_cardinality_relation(graph, n);

        let mut current_set = JoinSet::singleton(start_rel)?;
        let mut current_plan = self.lookup(current_set)?.clone();
        let mut remaining = full.difference(current_set);
        let mut ok = true;

        while ok && !remaining.is_empty() {
            let step = self.find_next_greedy_step(
                graph,
                cost_model,
                current_set,
                &current_plan,
                remaining,
                n,
            );
            match step {
                None => ok = false,
                Some((best_next_rel, best_card, best_cost, _is_connected)) => {
                    match JoinSet::singleton(best_next_rel) {
                        None => ok = false,
                        Some(next_set) => {
                            let best_edges = graph.connecting_edges(current_set, next_set);
                            let next_union = current_set.union(next_set);
                            let new_plan = DpPlan {
                                join_set: next_union,
                                tree: JoinTree::Join {
                                    left: current_set,
                                    right: next_set,
                                    edge_indices: best_edges,
                                },
                                cardinality_milli: best_card,
                                cost_milli: best_cost,
                            };
                            self.insert_or_update(new_plan.clone());
                            current_set = next_union;
                            current_plan = new_plan;
                            remaining = remaining.difference(next_set);
                        }
                    }
                }
            }
        }

        if ok { Some(current_set) } else { None }
    }
}

fn pick_max_pair(current: Option<(usize, u128)>, idx: usize, val: u128) -> Option<(usize, u128)> {
    match current {
        None => Some((idx, val)),
        Some((cur_idx, cur_val)) => {
            if val > cur_val {
                Some((idx, val))
            } else {
                Some((cur_idx, cur_val))
            }
        }
    }
}

fn sum_base_cardinalities(graph: &JoinGraph, n: usize) -> u128 {
    let mut total: u128 = 0;
    let mut i = 0usize;
    while i < n {
        total = total.saturating_add(graph.relations[i].base_cardinality_milli);
        i += 1;
    }
    total
}

fn find_max_base_relation(graph: &JoinGraph, n: usize) -> (usize, u128) {
    let mut best: Option<(usize, u128)> = None;
    let mut i = 0usize;
    while i < n {
        best = pick_max_pair(best, i, graph.relations[i].base_cardinality_milli);
        i += 1;
    }
    let Some(pair) = best else {
        return (0, 0);
    };
    pair
}

fn find_max_cardinality_relation(graph: &JoinGraph, n: usize) -> usize {
    let mut best: Option<(usize, u128)> = None;
    let mut i = 0usize;
    while i < n {
        best = pick_max_pair(best, i, graph.relations[i].cardinality_milli);
        i += 1;
    }
    match best {
        Some((idx, _)) => idx,
        None => 0,
    }
}

fn add_threshold_anchor(
    acc: (JoinSet, u128, usize),
    idx: usize,
    base: u128,
    threshold: u128,
) -> (JoinSet, u128, usize) {
    if base >= threshold {
        match JoinSet::singleton(idx) {
            Some(s) => (acc.0.union(s), acc.1.saturating_add(base), acc.2 + 1),
            None => acc,
        }
    } else {
        acc
    }
}

fn collect_threshold_anchors(
    graph: &JoinGraph,
    n: usize,
    threshold: u128,
) -> (JoinSet, u128, usize) {
    let mut acc = (JoinSet::empty(), 0u128, 0usize);
    let mut j = 0usize;
    while j < n {
        let base = graph.relations[j].base_cardinality_milli;
        acc = add_threshold_anchor(acc, j, base, threshold);
        j += 1;
    }
    acc
}

fn pick_better_greedy(
    current: Option<(usize, u128, u128)>,
    candidate: (usize, u128, u128),
) -> Option<(usize, u128, u128)> {
    match current {
        None => Some(candidate),
        Some((cur_rel, cur_card, cur_cost)) => {
            if candidate.1 < cur_card || (candidate.1 == cur_card && candidate.2 < cur_cost) {
                Some(candidate)
            } else {
                Some((cur_rel, cur_card, cur_cost))
            }
        }
    }
}

fn expand_anchor_component(graph: &JoinGraph, seed: JoinSet, parent: JoinSet) -> JoinSet {
    let mut comp = seed;
    let mut grew = true;
    while grew {
        grew = false;
        let mut e = 0usize;
        while e < graph.edges.len() {
            let ep_len = graph.edges[e].equi_endpoints.len();
            let mut k = 0usize;
            while k < ep_len {
                let (ep_a, ep_b) = graph.edges[e].equi_endpoints[k];
                if let Some(ra) = ep_a.relation_idx
                    && let Some(rb) = ep_b.relation_idx
                    && let Some(sa) = JoinSet::singleton(ra)
                    && let Some(sb) = JoinSet::singleton(rb)
                    && parent.is_disjoint(sa)
                    && parent.is_disjoint(sb)
                {
                    if !comp.is_disjoint(sa) && comp.is_disjoint(sb) {
                        comp = comp.union(sb);
                        grew = true;
                    } else if !comp.is_disjoint(sb) && comp.is_disjoint(sa) {
                        comp = comp.union(sa);
                        grew = true;
                    }
                }
                k += 1;
            }
            e += 1;
        }
    }
    comp
}

fn edge_touches_comp_and_side(
    endpoints: &[(
        crate::physical::join_reorder::graph::EquiKeyEndpoint,
        crate::physical::join_reorder::graph::EquiKeyEndpoint,
    )],
    comp: JoinSet,
    side: JoinSet,
) -> bool {
    let mut touched = false;
    let mut k = 0usize;
    while !touched && k < endpoints.len() {
        let (ep_a, ep_b) = endpoints[k];
        if let Some(ra) = ep_a.relation_idx
            && let Some(rb) = ep_b.relation_idx
            && let Some(sa) = JoinSet::singleton(ra)
            && let Some(sb) = JoinSet::singleton(rb)
            && ((!comp.is_disjoint(sa) && !side.is_disjoint(sb))
                || (!comp.is_disjoint(sb) && !side.is_disjoint(sa)))
        {
            touched = true;
        }
        k += 1;
    }
    touched
}

fn component_touches_side(graph: &JoinGraph, comp: JoinSet, side: JoinSet) -> bool {
    let mut touched = false;
    let mut e = 0usize;
    while !touched && e < graph.edges.len() {
        if edge_touches_comp_and_side(graph.edges[e].equi_endpoints.as_slice(), comp, side) {
            touched = true;
        }
        e += 1;
    }
    touched
}

fn union_all(sets: &[JoinSet]) -> JoinSet {
    let mut acc = JoinSet::empty();
    let mut i = 0usize;
    while i < sets.len() {
        acc = acc.union(sets[i]);
        i += 1;
    }
    acc
}

/// Enumerates all distinct non-empty unions of neighbor hypernodes.
fn neighbor_subset_unions(neighbors: &[JoinSet]) -> Vec<JoinSet> {
    let count = neighbors.len();
    if count == 0 {
        return Vec::new();
    }
    let total = 1usize << count;
    let mut result: Vec<JoinSet> = Vec::with_capacity(total.saturating_sub(1));
    let mut mask = 1usize;
    while mask < total {
        let mut union = JoinSet::empty();
        let mut k = 0usize;
        while k < count {
            if (mask & (1usize << k)) != 0 {
                union = union.union(neighbors[k]);
            }
            k += 1;
        }
        if !union.is_empty() && !join_set_vec_contains(result.as_slice(), union) {
            result.push(union);
        }
        mask += 1;
    }
    result
}

fn join_set_vec_contains(sets: &[JoinSet], needle: JoinSet) -> bool {
    let mut i = 0usize;
    while i < sets.len() {
        if sets[i] == needle {
            return true;
        }
        i += 1;
    }
    false
}
