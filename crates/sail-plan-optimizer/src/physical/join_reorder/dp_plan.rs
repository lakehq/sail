// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::physical::helpers::max_u128;
use crate::physical::join_reorder::join_set::JoinSet;

/// Dynamic-programming join plan entry using integer fixed-point milli-units (`1000` = `1.0`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub struct DpPlan {
    pub join_set: JoinSet,
    pub tree: JoinTree,
    /// Estimated cardinality in fixed-point milli-units.
    pub cardinality_milli: u128,
    /// Estimated cumulative execution cost in fixed-point milli-units.
    pub cost_milli: u128,
}

/// Binary join tree produced by DPccp or greedy fallback.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug))]
pub enum JoinTree {
    Leaf(usize),
    Join {
        left: JoinSet,
        right: JoinSet,
        edge_indices: Vec<usize>,
    },
}

impl DpPlan {
    pub fn leaf(index: usize, cardinality_milli: u128) -> Option<Self> {
        let join_set = JoinSet::singleton(index)?;
        Some(Self {
            join_set,
            tree: JoinTree::Leaf(index),
            cardinality_milli: max_u128(cardinality_milli, 1000),
            cost_milli: 0,
        })
    }
}
