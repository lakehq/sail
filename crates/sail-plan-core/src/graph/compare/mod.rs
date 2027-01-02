// SPDX-License-Identifier: Apache-2.0

mod determinism;
mod expression;

pub use crate::graph::compare::determinism::{
    expression_is_deterministic_for_grouping, expression_is_safe_to_share,
};
pub use crate::graph::compare::expression::{
    expressions_equal, expressions_equal_bound, expressions_equal_bound_display_key,
    expressions_equal_syntax,
};

/// Comparison policy separating unresolved surface syntax equality from bound semantic structure.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExpressionComparePolicy {
    UnresolvedSyntax { case_sensitive: bool },
    BoundStructure,
    BoundDisplayKey,
}
