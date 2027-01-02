// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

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
