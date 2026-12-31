// SPDX-License-Identifier: Apache-2.0

mod expression;
mod predicate;
mod relation;

use crate::error::PlanResult;
use crate::graph::{CommandId, ExpressionId, ExpressionScope, ExpressionUseContext, PlanGraph};
pub use crate::rewrite::expression::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, collect_referenced_attributes,
    push_unique_attribute, push_unique_attributes, remap_call_arguments, require_mapped_expression,
    rewrite_expression, walk_expression_unique, walk_expressions_unique,
};
pub use crate::rewrite::predicate::{
    combine_and, combine_conjuncts, is_pure_total_expression, split_conjuncts,
};
pub use crate::rewrite::relation::{
    RelationRewriter, RelationVisitor, require_mapped_relation, rewrite_relations,
    rewrite_relations_without_compact, set_mapped_relation_root, walk_relations_unique,
};

/// Rewriter for expressions attached directly to any native `Command` node.
pub trait CommandExpressionRewriter {
    fn rewrite_expression(
        &mut self,
        graph: &mut PlanGraph,
        command_id: CommandId,
        expr: ExpressionId,
        scope: &ExpressionScope,
        context: ExpressionUseContext,
    ) -> PlanResult<ExpressionId>;
}
