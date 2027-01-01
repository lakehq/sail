// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::physical::helpers::{FIXED_SCALE, max_u64, max_u128, min_u128};
use crate::physical::join_reorder::dp_plan::DpPlan;
use crate::physical::join_reorder::graph::{EquiKeyEndpoint, JoinGraph};

/// Pure integer fixed-point cost model matching the Sail HashJoin build/probe/output weights
/// and TDom/NDV-based cardinality estimation.
///
/// Weights are expressed in milli-units (`1000` = `1.0`, `100` = `0.1`).
pub struct CostModel {
    pub build_side_weight_milli: u128,
    pub probe_side_weight_milli: u128,
    pub output_weight_milli: u128,
}

impl Default for CostModel {
    fn default() -> Self {
        Self {
            build_side_weight_milli: 1000,
            probe_side_weight_milli: 100,
            output_weight_milli: 1000,
        }
    }
}

impl CostModel {
    pub fn compute_cost(
        &self,
        left: &DpPlan,
        right: &DpPlan,
        output_cardinality_milli: u128,
    ) -> u128 {
        let output_term =
            output_cardinality_milli.saturating_mul(self.output_weight_milli) / FIXED_SCALE;
        let build_term = left
            .cardinality_milli
            .saturating_mul(self.build_side_weight_milli)
            / FIXED_SCALE;
        let probe_term = right
            .cardinality_milli
            .saturating_mul(self.probe_side_weight_milli)
            / FIXED_SCALE;
        left.cost_milli
            .saturating_add(right.cost_milli)
            .saturating_add(output_term)
            .saturating_add(build_term)
            .saturating_add(probe_term)
    }

    /// Estimates output cardinality in milli-units when joining `left` and `right` across
    /// `edge_indices` using TDom/NDV containment (`|L| * |R| / max(tdom_L, tdom_R)`) with
    /// spanning-forest cycle deduplication and residual filter selectivity.
    pub fn estimate_join_cardinality(
        &self,
        graph: &JoinGraph,
        left: &DpPlan,
        right: &DpPlan,
        edge_indices: &[usize],
    ) -> u128 {
        let l = max_u128(left.cardinality_milli, FIXED_SCALE);
        let r = max_u128(right.cardinality_milli, FIXED_SCALE);
        let cross_card = max_u128(l.saturating_mul(r) / FIXED_SCALE, FIXED_SCALE);

        let mut equi_denoms: Vec<u128> = Vec::new();
        let mut seen_rel_pairs: Vec<(usize, usize)> = Vec::new();
        let mut filter_count = 0usize;

        let mut i = 0usize;
        while i < edge_indices.len() {
            let edge_idx = edge_indices[i];
            if graph.edges[edge_idx].filter.is_some() {
                filter_count += 1;
            }
            let ep_len = graph.edges[edge_idx].equi_endpoints.len();
            let mut k = 0usize;
            while k < ep_len {
                let (l_ep, r_ep) = graph.edges[edge_idx].equi_endpoints[k];
                let denom = compute_equi_pair_denom(graph, l, r, l_ep, r_ep);
                // Track relation-pair edges to avoid double-counting redundant transitive cycle
                // predicates on the same pair of relations when multiple equi-keys appear.
                let is_dup_cycle = is_redundant_relation_pair(&mut seen_rel_pairs, l_ep, r_ep);
                if !is_dup_cycle {
                    equi_denoms.push(denom);
                } else {
                    // Secondary equi-key on an already-joined relation pair applies a gentle
                    // independence damping factor rather than full denominator division.
                    let damped = max_u128(denom / 4, 2);
                    equi_denoms.push(damped);
                }
                k += 1;
            }
            i += 1;
        }

        let mut card = if equi_denoms.is_empty() {
            cross_card
        } else {
            // Sort denominators descending so the most selective key anchors the primary TDom
            // division and additional keys apply diminishing damping.
            let sorted_denoms = sort_u128_desc(equi_denoms.as_slice());
            let primary_denom = max_u128(sorted_denoms[0], 1);
            let mut est = max_u128(cross_card / primary_denom, FIXED_SCALE);
            let mut idx = 1usize;
            while idx < sorted_denoms.len() {
                // Additional independent equi-keys damp cardinality by sqrt-like / 0.5x factor
                // bounded by their own domain so multi-key joins remain realistic.
                let extra_denom = min_u128(max_u128(sorted_denoms[idx], 2), 4);
                est = max_u128(est / extra_denom, FIXED_SCALE);
                idx += 1;
            }
            min_u128(est, cross_card)
        };

        // Residual filter selectivity: 0.8 when combined with equi-keys (matching legacy
        // CardinalityEstimator), or 0.2 for pure theta joins without equi-keys.
        let filter_milli: u128 = if equi_denoms.is_empty() { 200 } else { 800 };
        let mut f = 0usize;
        while f < filter_count {
            card = max_u128(card.saturating_mul(filter_milli) / FIXED_SCALE, FIXED_SCALE);
            f += 1;
        }
        max_u128(card, FIXED_SCALE)
    }
}

fn compute_equi_pair_denom(
    graph: &JoinGraph,
    left_card_milli: u128,
    right_card_milli: u128,
    l_ep: EquiKeyEndpoint,
    r_ep: EquiKeyEndpoint,
) -> u128 {
    let l_rows = max_u128(left_card_milli / FIXED_SCALE, 1);
    let r_rows = max_u128(right_card_milli / FIXED_SCALE, 1);
    let ld = match graph.endpoint_tdom(l_ep) {
        Some(d) => max_u64(d, 1) as u128,
        None => l_rows,
    };
    let rd = match graph.endpoint_tdom(r_ep) {
        Some(d) => max_u64(d, 1) as u128,
        None => r_rows,
    };
    max_u128(ld, rd)
}

fn is_redundant_relation_pair(
    seen: &mut Vec<(usize, usize)>,
    l_ep: EquiKeyEndpoint,
    r_ep: EquiKeyEndpoint,
) -> bool {
    let (Some(a), Some(b)) = (l_ep.relation_idx, r_ep.relation_idx) else {
        return false;
    };
    let pair = if a <= b { (a, b) } else { (b, a) };
    let mut i = 0usize;
    while i < seen.len() {
        if seen[i] == pair {
            return true;
        }
        i += 1;
    }
    seen.push(pair);
    false
}

fn find_max_unused_u128(values: &[u128], used: &[bool]) -> Option<(usize, u128)> {
    let mut best: Option<(usize, u128)> = None;
    let mut i = 0usize;
    while i < values.len() {
        best = if !used[i] {
            match best {
                Some((_, best_val)) if values[i] <= best_val => best,
                _ => Some((i, values[i])),
            }
        } else {
            best
        };
        i += 1;
    }
    best
}

fn sort_u128_desc(values: &[u128]) -> Vec<u128> {
    let n = values.len();
    let mut used = alloc::vec![false; n];
    let mut out = Vec::with_capacity(n);
    let mut count = 0usize;
    while count < n {
        if let Some((best_idx, best_val)) = find_max_unused_u128(values, used.as_slice()) {
            used[best_idx] = true;
            out.push(best_val);
        }
        count += 1;
    }
    out
}
