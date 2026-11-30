// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRewriter};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{BinaryExpr, Expr, LogicalPlan, Operator};
use sail_common::spec;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::PlanRewriter;
use crate::resolver::tree::exists::ExistsRewriter;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_filter(
        &self,
        input: spec::QueryPlan,
        condition: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let output_schema = Arc::clone(input.schema());
        let (predicate, input) = self
            .resolve_expressions_with_missing_inputs(vec![condition], input, state)
            .await?;
        let (input, predicate) = self.rewrite_partition_expressions(input, predicate, state)?;
        let mut rewriter = ExistsRewriter::new_from_plan(input, state);
        let predicate = rewrite_filter_in(predicate.one()?, true, &mut rewriter)?;
        let filter =
            self.rewrite_seeded_random_filter(rewriter.into_plan()?, predicate, false, state)?;
        Self::restore_missing_input_output(filter, output_schema)
    }
}

/// Spark lowers value-observing IN contexts to existence marks, not SQL UNKNOWN.
/// Leave truth-only predicates to the optimizer's semi/anti and mark join paths.
fn rewrite_filter_in(
    expr: Expr,
    truth_only: bool,
    rewriter: &mut ExistsRewriter<'_>,
) -> Result<Expr> {
    if !expr.exists(|expr| Ok(matches!(expr, Expr::InSubquery(_))))? {
        return Ok(expr);
    }
    // Spark simplifies Boolean comparisons before rewriting predicate subqueries.
    // In particular, `IN = false` is null-aware NOT IN, unlike `IN <=> false`.
    if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr
        && matches!(op, Operator::Eq | Operator::NotEq)
    {
        let comparison = match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(ScalarValue::Boolean(Some(value)), _), child)
            | (child, Expr::Literal(ScalarValue::Boolean(Some(value)), _)) => {
                Some((child, *value == (*op == Operator::NotEq)))
            }
            _ => None,
        };
        if let Some((child, negated)) = comparison {
            if truth_only {
                return Ok(expr
                    .map_children(|child| {
                        Ok(Transformed::yes(rewrite_filter_in(child, true, rewriter)?))
                    })?
                    .data);
            }
            return rewrite_filter_in(
                if negated {
                    !child.clone()
                } else {
                    child.clone()
                },
                false,
                rewriter,
            );
        }
    }
    match expr {
        Expr::InSubquery(mut query) => {
            query.expr = Box::new(rewrite_filter_in(*query.expr, false, rewriter)?);
            let expr = Expr::InSubquery(query);
            if truth_only {
                return Ok(expr);
            }
            Ok(rewriter.f_up(expr)?.data)
        }
        Expr::Not(inner) if !truth_only => match *inner {
            Expr::InSubquery(mut query) => {
                query.negated = !query.negated;
                rewrite_filter_in(Expr::InSubquery(query), false, rewriter)
            }
            Expr::Not(inner) => rewrite_filter_in(*inner, false, rewriter),
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if matches!(op, Operator::And | Operator::Or) =>
            {
                let left = rewrite_filter_in(!*left, false, rewriter)?;
                let right = rewrite_filter_in(!*right, false, rewriter)?;
                Ok(if op == Operator::And {
                    left.or(right)
                } else {
                    left.and(right)
                })
            }
            inner => Ok(!rewrite_filter_in(inner, false, rewriter)?),
        },
        expr => {
            let truth_only = truth_only
                && matches!(
                    &expr,
                    Expr::Not(_)
                        | Expr::BinaryExpr(BinaryExpr {
                            op: Operator::And | Operator::Or,
                            ..
                        })
                );
            Ok(expr
                .map_children(|child| {
                    Ok(Transformed::yes(rewrite_filter_in(
                        child, truth_only, rewriter,
                    )?))
                })?
                .data)
        }
    }
}
