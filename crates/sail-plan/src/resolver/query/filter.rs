// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRewriter};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Volatility};
use sail_common::spec;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_python_udf::udf::expr_contains_python_udf;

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
        let schema = Arc::clone(input.schema());
        let mut rewriter = ExistsRewriter::new_from_plan(input, state);
        let predicate = rewrite_filter_in(predicate.one()?, true, &schema, &mut rewriter)?;
        let filter =
            self.rewrite_seeded_random_filter(rewriter.into_plan()?, predicate, false, state)?;
        Self::restore_missing_input_output(filter, output_schema)
    }
}

fn fold_boolean(expr: &Expr) -> Result<Option<bool>> {
    if let Expr::Literal(value, _) = expr {
        return Ok(match value {
            ScalarValue::Boolean(value) => *value,
            _ => None,
        });
    }
    // Only evaluate constants that are independent of the input and session.
    if expr.exists(|node| {
        Ok(match node {
            Expr::ScalarFunction(f) => f.func.signature().volatility != Volatility::Immutable,
            Expr::HigherOrderFunction(f) => f.func.signature().volatility != Volatility::Immutable,
            Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::ScalarVariable(..)
            | Expr::InSubquery(_)
            | Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::SetComparison(_)
            | Expr::Placeholder(_) => true,
            _ => false,
        })
    })? || expr_contains_python_udf(expr)?
    {
        return Ok(None);
    }
    Ok(match LiteralEvaluator::new().evaluate(expr) {
        Ok(ScalarValue::Boolean(value)) => value,
        _ => None,
    })
}

/// Spark lowers value-observing IN contexts to existence marks, not SQL UNKNOWN.
/// Leave truth-only predicates to the optimizer's semi/anti and mark join paths.
fn rewrite_filter_in(
    expr: Expr,
    truth_only: bool,
    schema: &DFSchema,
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
        for (constant, child) in [(right, left), (left, right)] {
            if let Some(value) = fold_boolean(constant)?
                && child
                    .get_type(schema)
                    .is_ok_and(|ty| ty == DataType::Boolean)
            {
                let child = *child.clone();
                let negated = value == (*op == Operator::NotEq);
                return rewrite_filter_in(
                    if negated { !child } else { child },
                    truth_only,
                    schema,
                    rewriter,
                );
            }
        }
    }
    match expr {
        Expr::InSubquery(mut query) => {
            query.expr = Box::new(rewrite_filter_in(*query.expr, false, schema, rewriter)?);
            let expr = Expr::InSubquery(query);
            if truth_only {
                return Ok(expr);
            }
            Ok(rewriter.f_up(expr)?.data)
        }
        Expr::Not(inner) if !truth_only => match *inner {
            Expr::InSubquery(mut query) => {
                query.negated = !query.negated;
                rewrite_filter_in(Expr::InSubquery(query), false, schema, rewriter)
            }
            Expr::Not(inner) => rewrite_filter_in(*inner, false, schema, rewriter),
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if matches!(op, Operator::And | Operator::Or) =>
            {
                let left = rewrite_filter_in(!*left, false, schema, rewriter)?;
                let right = rewrite_filter_in(!*right, false, schema, rewriter)?;
                Ok(if op == Operator::And {
                    left.or(right)
                } else {
                    left.and(right)
                })
            }
            inner => Ok(!rewrite_filter_in(inner, false, schema, rewriter)?),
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
                        child, truth_only, schema, rewriter,
                    )?))
                })?
                .data)
        }
    }
}
