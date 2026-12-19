// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::execution::SessionState;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, Volatility};
use sail_common::spec;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_python_udf::udf::expr_contains_python_udf;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::PlanRewriter;
use crate::resolver::tree::exists::ExistsRewriter;
use crate::scalar_subquery_key::ScalarSubqueryKey;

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
        let predicate =
            simplify_in_predicate(predicate.one()?, input.schema(), state.session_state())?;
        let mut rewriter = ExistsRewriter::new_from_plan(input, state);
        let predicate = rewrite_filter_in(predicate, true, &mut rewriter)?;
        let filter =
            self.rewrite_seeded_random_filter(rewriter.into_plan()?, predicate, false, state)?;
        Self::restore_missing_input_output(filter, output_schema)
    }
}

fn fold_constant(
    expr: &Expr,
    schema: &DFSchema,
    session: Option<&SessionState>,
) -> Result<Option<ScalarValue>> {
    if let Expr::Literal(value, _) = expr {
        return Ok(Some(value.clone()));
    }
    // Spark also folds null checks when the input schema proves the result.
    if let Expr::IsNotNull(child) | Expr::IsNull(child) = expr
        && !child.nullable(schema)?
    {
        return Ok(Some(ScalarValue::Boolean(Some(matches!(
            expr,
            Expr::IsNotNull(_)
        )))));
    }
    let reject_volatility = |v: Volatility| {
        if session.is_some() {
            v == Volatility::Volatile
        } else {
            v != Volatility::Immutable
        }
    };
    if expr.exists(|node| {
        Ok(match node {
            Expr::ScalarFunction(f) => reject_volatility(f.func.signature().volatility),
            Expr::HigherOrderFunction(f) => reject_volatility(f.func.signature().volatility),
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
    if let Some(session) = session {
        return Ok(PlanResolver::evaluate_constant_expr_with_session(
            session,
            schema,
            expr.clone(),
        )
        .ok());
    }
    Ok(LiteralEvaluator::new().evaluate(expr).ok())
}

/// Spark simplifies Boolean identities before lowering predicate subqueries.
fn simplify_in_predicate(
    expr: Expr,
    schema: &DFSchema,
    session: Option<&SessionState>,
) -> Result<Expr> {
    let is_boolean = |expr: &Expr| {
        expr.get_type(schema)
            .is_ok_and(|ty| ty == DataType::Boolean)
    };
    if !contains_in_subquery(&expr)? {
        return Ok(expr);
    }
    Ok(expr
        .transform_up(|expr| {
            // Predicate aliases only name the result. Remove them before comparing
            // conditional branches or deciding how to lower IN under NOT. Keep
            // metadata on non-Boolean operands since it can describe their type.
            if let Expr::Alias(alias) = &expr
                && (alias.metadata.is_none() || is_boolean(&alias.expr))
            {
                return Ok(Transformed::yes(expr.unalias()));
            }

            if !contains_in_subquery(&expr)? || !is_boolean(&expr) {
                return Ok(Transformed::no(expr));
            }
            match &expr {
                Expr::BinaryExpr(BinaryExpr { left, op, right })
                    if matches!(op, Operator::Eq | Operator::NotEq) =>
                {
                    for (constant, child) in [(right, left), (left, right)] {
                        if is_boolean(child)
                            && let Some(ScalarValue::Boolean(Some(value))) =
                                fold_constant(constant, schema, session)?
                        {
                            let child = *child.clone();
                            let negated = value == (*op == Operator::NotEq);
                            return Ok(Transformed::yes(if negated { !child } else { child }));
                        }
                    }
                }
                Expr::Cast(cast) if is_boolean(&cast.expr) => {
                    return Ok(Transformed::yes(*cast.expr.clone()));
                }
                Expr::TryCast(cast) if is_boolean(&cast.expr) => {
                    return Ok(Transformed::yes(*cast.expr.clone()));
                }
                Expr::Case(case) if case.expr.is_none() => {
                    let mut branches = Vec::new();
                    let mut fallback = case.else_expr.as_deref();
                    for (condition, value) in &case.when_then_expr {
                        match fold_constant(condition, schema, session)? {
                            Some(ScalarValue::Boolean(Some(true))) => {
                                if branches.is_empty() {
                                    fallback = Some(value);
                                } else {
                                    // Spark keeps a trailing WHEN true after dynamic arms
                                    // and drops the unreachable ELSE.
                                    branches.push((condition, value));
                                    fallback = None;
                                }
                                break;
                            }
                            Some(ScalarValue::Boolean(Some(false))) => continue,
                            Some(value) if value.is_null() => continue,
                            _ => branches.push((condition, value)),
                        }
                    }
                    if let Some(value) = fallback.filter(|value| is_boolean(value)) {
                        if branches.is_empty() {
                            return Ok(Transformed::yes(value.clone()));
                        }
                        if let Some(key) = MembershipBranch::try_new(value)? {
                            let mut all_equal = true;
                            for (condition, branch) in &branches {
                                if condition.is_volatile()
                                    || MembershipBranch::try_new(branch)?.as_ref() != Some(&key)
                                {
                                    all_equal = false;
                                    break;
                                }
                            }
                            if all_equal {
                                return Ok(Transformed::yes(value.clone()));
                            }
                        }
                    }
                    if !branches.is_empty()
                        && (branches.len() != case.when_then_expr.len()
                            || fallback != case.else_expr.as_deref())
                    {
                        let mut case = case.clone();
                        case.when_then_expr = branches
                            .into_iter()
                            .map(|(c, v)| (c.clone(), v.clone()))
                            .collect();
                        case.else_expr = fallback.cloned().map(Box::new);
                        return Ok(Transformed::yes(Expr::Case(case)));
                    }
                }
                Expr::ScalarFunction(f) if f.func.inner().is::<CoalesceFunc>() => {
                    let mut remaining = None;
                    for arg in &f.args {
                        if fold_constant(arg, schema, session)?.is_some_and(|value| value.is_null())
                        {
                            continue;
                        }
                        if remaining.replace(arg).is_some() {
                            return Ok(Transformed::no(expr));
                        }
                    }
                    if let Some(value) = remaining
                        && is_boolean(value)
                    {
                        return Ok(Transformed::yes(value.clone()));
                    }
                }
                _ => {}
            }
            Ok(Transformed::no(expr))
        })?
        .data)
}

/// Generated column names can differ between occurrences of the same subquery.
#[derive(PartialEq, Eq)]
struct MembershipBranch {
    predicate: Expr,
    subqueries: Vec<ScalarSubqueryKey>,
    literal_types: Vec<DataType>,
}

impl MembershipBranch {
    fn try_new(expr: &Expr) -> Result<Option<Self>> {
        let mut subqueries = Vec::new();
        let mut literal_types = Vec::new();
        let mut comparable = true;
        let predicate = expr
            .clone()
            .transform_down(|expr| {
                if expr.is_volatile_node()
                    || matches!(
                        &expr,
                        Expr::Exists(_) | Expr::ScalarSubquery(_) | Expr::SetComparison(_)
                    )
                {
                    comparable = false;
                    return Ok(Transformed::new(expr, false, TreeNodeRecursion::Stop));
                }
                match expr {
                    Expr::InSubquery(mut query) => {
                        let Some(key) = ScalarSubqueryKey::for_membership_branch(&query.subquery)?
                        else {
                            comparable = false;
                            return Ok(Transformed::new(
                                Expr::InSubquery(query),
                                false,
                                TreeNodeRecursion::Stop,
                            ));
                        };
                        subqueries.push(key);
                        // Keep the probe and negation in the expression. Compare each
                        // RHS separately by its canonical plan and scanned sources.
                        query.subquery = query.subquery.with_plan(Arc::default());
                        Ok(Transformed::yes(Expr::InSubquery(query)))
                    }
                    Expr::Literal(ref value, _) => {
                        literal_types.push(value.data_type());
                        Ok(Transformed::no(expr))
                    }
                    _ => Ok(Transformed::no(expr)),
                }
            })?
            .data;
        Ok((comparable && !subqueries.is_empty()).then_some(Self {
            predicate,
            subqueries,
            literal_types,
        }))
    }
}

fn contains_in_subquery(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| Ok(matches!(expr, Expr::InSubquery(_))))
}

/// Spark lowers value-observing IN contexts to existence marks, not SQL UNKNOWN.
/// Leave truth-only predicates to the optimizer's semi/anti and mark join paths.
fn rewrite_filter_in(
    expr: Expr,
    truth_only: bool,
    rewriter: &mut ExistsRewriter<'_>,
) -> Result<Expr> {
    if !contains_in_subquery(&expr)? {
        return Ok(expr);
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
