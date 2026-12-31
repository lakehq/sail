// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::expression::SortOrderExpression;
use crate::graph::id::{ExpressionId, RelationId, SymbolId};

/// Window evaluation item producing one output column over the input relation.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WindowItem {
    pub expression: ExpressionId,
    pub alias: SymbolId,
}

/// Window relation operator appending window expression outputs to its input relation.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WindowRelation {
    pub input: RelationId,
    pub items: Vec<WindowItem>,
}

/// Ranking function kind supported by `PartitionedTopK`.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum WindowTopNKind {
    RowNumber,
    Rank,
    DenseRank,
}

/// Physical per-partition top-K window operator (`PartitionedTopKExec`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PartitionedTopK {
    pub input: RelationId,
    pub function: WindowTopNKind,
    pub partition_by: Vec<ExpressionId>,
    pub order_by: Vec<SortOrderExpression>,
    pub fetch: u64,
    /// When `Some`, emits the ranking column with this name directly without an enclosing `Window`.
    pub emit_rank_column: Option<SymbolId>,
}
