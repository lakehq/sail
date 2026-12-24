// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::{ExpressionId, RelationId, SymbolId};

/// Physical aggregation mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateMode {
    Single,
    Partial,
    Final,
}

/// Aggregate relation operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Aggregate {
    pub input: RelationId,
    pub grouping: Vec<ExpressionId>,
    pub aggregates: Vec<ExpressionId>,
    pub aggregate_aliases: Vec<Option<SymbolId>>,
    pub having: Option<ExpressionId>,
    pub with_grouping_expressions: bool,
    pub mode: AggregateMode,
}

/// Distinct / deduplicate operator on all columns or a specified key expression list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Distinct {
    pub input: RelationId,
    pub on_exprs: Option<Vec<ExpressionId>>,
}
