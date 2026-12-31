// SPDX-License-Identifier: Apache-2.0

use crate::physical::helpers::{FIXED_SCALE, max_u128, min_u128};
use crate::physical::join_reorder::dp_plan::DpPlan;
use crate::physical::join_reorder::graph::JoinGraph;

/// Pure integer fixed-point cost model matching Sail's HashJoin build/probe/output weights.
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
    /// `edge_indices` using pure integer arithmetic.
    pub fn estimate_join_cardinality(
        &self,
        graph: &JoinGraph,
        left: &DpPlan,
        right: &DpPlan,
        edge_indices: &[usize],
    ) -> u128 {
        let mut equi_count = 0usize;
        let mut filter_count = 0usize;
        let mut i = 0usize;
        while i < edge_indices.len() {
            let edge_idx = edge_indices[i];
            let edge_equi = graph.edges[edge_idx].equi_keys.len();
            let has_filter = graph.edges[edge_idx].filter.is_some();
            equi_count += edge_equi;
            filter_count += usize::from(has_filter);
            i += 1;
        }

        // Cross join: |L| * |R|
        let l = max_u128(left.cardinality_milli, FIXED_SCALE);
        let r = max_u128(right.cardinality_milli, FIXED_SCALE);
        let mut card = if equi_count == 0 {
            l.saturating_mul(r) / FIXED_SCALE
        } else {
            // Standard containment join estimate: (|L| * |R|) / max(|L|, |R|) = min(|L|, |R|)
            // damped for additional equi-keys.
            let mut est = min_u128(l, r);
            let mut extra = 1usize;
            while extra < equi_count {
                // Additional equi-key reduces cardinality by factor 0.5.
                est = max_u128(est.saturating_mul(500) / FIXED_SCALE, FIXED_SCALE);
                extra += 1;
            }
            est
        };

        let mut f = 0usize;
        while f < filter_count {
            // Residual filter selectivity ~ 0.2.
            card = max_u128(card.saturating_mul(200) / FIXED_SCALE, FIXED_SCALE);
            f += 1;
        }
        max_u128(card, FIXED_SCALE)
    }
}
