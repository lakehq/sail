// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;

/// Compares two compacted graphs for structural equality, used to stop fixed-point optimization.
pub fn has_same_structure(left: &PlanGraph, right: &PlanGraph) -> bool {
    left == right
}
