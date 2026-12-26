// SPDX-License-Identifier: Apache-2.0

mod expression;
mod predicate;
mod relation;

pub use crate::rewrite::expression::{
    ExpressionRewriter, collect_referenced_attributes, push_unique_attribute,
    push_unique_attributes, remap_call_arguments, require_mapped_expression, rewrite_expression,
};
pub use crate::rewrite::predicate::{
    combine_and, combine_conjuncts, is_pure_total_expression, split_conjuncts,
};
pub use crate::rewrite::relation::{
    RelationRewriter, require_mapped_relation, rewrite_relations,
    rewrite_relations_without_compact, set_mapped_relation_root,
};
