// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::expression::SortOrderExpression;
use crate::graph::id::{ExpressionId, RelationId};

/// Sort relation operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Sort {
    pub input: RelationId,
    pub order: Vec<SortOrderExpression>,
    pub is_global: bool,
    pub fetch: Option<u64>,
}

/// Limit and offset relation operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Limit {
    pub input: RelationId,
    pub skip: Option<ExpressionId>,
    pub fetch: Option<ExpressionId>,
    pub resolved_skip: Option<u64>,
    pub resolved_fetch: Option<u64>,
}

/// Partition-local row limit (`LocalLimitExec`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct LocalLimit {
    pub input: RelationId,
    pub fetch: u64,
}

/// Tail relation operator returning the last `limit` rows.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Tail {
    pub input: RelationId,
    pub limit: ExpressionId,
    pub resolved_limit: Option<u64>,
}
