// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::mem;
use std::sync::Arc;

use datafusion::functions_nested::expr_fn::{array_element, make_array};
use datafusion::optimizer::decorrelate::PullUpCorrelatedExpr;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion_common::{Column, Result, not_impl_err, plan_datafusion_err};
use datafusion_expr::logical_plan::{FetchType, SkipType};
use datafusion_expr::utils::{conjunction, split_conjunction};
use datafusion_expr::{
    Expr, JoinType, LogicalPlan, LogicalPlanBuilder, ScalarUDF, expr_fn, ident, lit,
};
use sail_common_datafusion::literal::{LiteralEvaluator, LiteralValue};
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_logical_optimizer::{
    exists_by_count, prepare_scalar_subquery, pull_up_correlated_filters_in_predicate_subquery,
};
use sail_logical_plan::join_hint::JoinHintNode;

use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::{PlanRewriter, empty_logical_plan};
use crate::shared_cte::{CteReference, exists_in_plan_or_cte_definitions};

pub(crate) struct ExistsRewriter<'s> {
    plan: LogicalPlan,
    state: &'s mut PlanResolverState,
}

/// Pulling up a filter can add a correlation column to a projection below a join.
/// Refresh the join output before the DataFusion rewriter visits its parent.
struct PredicatePullUp<'a>(&'a mut PullUpCorrelatedExpr);

impl TreeNodeRewriter for PredicatePullUp<'_> {
    type Node = LogicalPlan;

    fn f_down(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        self.0.f_down(plan)
    }

    fn f_up(&mut self, plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let plan = if matches!(plan, LogicalPlan::Join(_)) && !self.0.join_filters.is_empty() {
            plan.recompute_schema()?
        } else {
            plan
        };
        self.0.f_up(plan)
    }
}

impl<'s> PlanRewriter<'s> for ExistsRewriter<'s> {
    fn new_from_plan(plan: LogicalPlan, state: &'s mut PlanResolverState) -> Self {
        Self { plan, state }
    }

    fn into_plan(self) -> Result<LogicalPlan> {
        Ok(self.plan)
    }
}

impl TreeNodeRewriter for ExistsRewriter<'_> {
    type Node = Expr;

    fn f_up(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        if let Expr::InSubquery(query) = expr {
            let inner = query.subquery.subquery;
            if inner.schema().fields().len() != 1 {
                return Err(plan_datafusion_err!(
                    "IN subquery must return exactly one column"
                ));
            }
            let column = inner
                .schema()
                .columns()
                .into_iter()
                .next()
                .ok_or_else(|| plan_datafusion_err!("IN subquery has no output"))?;
            if inner.all_out_ref_exprs().is_empty() {
                // Evaluate an uncorrelated RHS in full before testing membership.
                // In particular, its scalar aggregate must retain its empty-input row.
                let alias = self.state.register_field_name("");
                let equal =
                    Expr::Column(Column::new(Some(alias.clone()), column.name)).eq(*query.expr);
                let predicate = if query.negated {
                    equal.clone().or(equal.is_null())
                } else {
                    equal
                };
                let inner = LogicalPlanBuilder::from(inner)
                    .alias(alias.clone())?
                    .build()?;
                let result = self.mark_join(inner, predicate, alias)?;
                return Ok(Transformed::yes(if query.negated {
                    !result
                } else {
                    result
                }));
            }
            if let Some(filtered) = Self::scalar_aggregate_has_filter(&inner) {
                let inner = prepare_scalar_subquery(Arc::unwrap_or_clone(inner))?;
                if !filtered {
                    // A global aggregate produces exactly one row even when its
                    // correlated input is empty. Let scalar decorrelation preserve
                    // that row before applying the membership comparison.
                    let equal = (*query.expr).eq(expr_fn::scalar_subquery(Arc::new(inner)));
                    return Ok(Transformed::yes(ScalarUDF::from(CoalesceFunc::new()).call(
                        vec![if query.negated { !equal } else { equal }, lit(false)],
                    )));
                }
                // A scalar subquery uses NULL both for a missing row and for
                // a null value. A singleton array distinguishes HAVING's rejected
                // rows (NULL) from retained null values ([NULL]). Use DataFusion's
                // nullable make_array result so scalar-subquery nullability does
                // not let simplification discard the missing-row check.
                let packed = make_array(vec![Expr::Column(column)]);
                let inner = LogicalPlanBuilder::from(inner)
                    .project(vec![packed])?
                    .build()?;
                let field = self.state.register_field_name("");
                let mut expressions = self
                    .plan
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect::<Vec<_>>();
                expressions.push(expr_fn::scalar_subquery(Arc::new(inner)).alias(&field));
                let input = mem::replace(&mut self.plan, empty_logical_plan());
                self.plan = LogicalPlanBuilder::from(input)
                    .project(expressions)?
                    .build()?;
                let packed = ident(field);
                let value = array_element(packed.clone(), lit(1_i64));
                let equal = (*query.expr).eq(value);
                return Ok(Transformed::yes(
                    datafusion_expr::when(packed.is_null(), lit(query.negated)).otherwise(
                        ScalarUDF::from(CoalesceFunc::new())
                            .call(vec![if query.negated { !equal } else { equal }, lit(false)]),
                    )?,
                ));
            }
            let outer = query
                .expr
                .transform_up(|expr| {
                    if let Expr::Column(column) = expr {
                        let (_, field) = self.plan.schema().qualified_field_from_column(&column)?;
                        Ok(Transformed::yes(Expr::OuterReferenceColumn(
                            field.clone(),
                            column,
                        )))
                    } else {
                        Ok(Transformed::no(expr))
                    }
                })?
                .data;
            let equal = Expr::Column(column).eq(outer);
            // Spark projects IN as an existence test. NOT IN additionally excludes
            // rows whose comparison can be unknown because either operand is null.
            let predicate = if query.negated {
                equal.clone().or(equal.is_null())
            } else {
                equal
            };
            let result = self
                .correlated_exists(LogicalPlanBuilder::from(inner).filter(predicate)?.build()?)?;
            return Ok(Transformed::yes(if query.negated {
                !result
            } else {
                result
            }));
        }
        let Expr::Exists(exists) = expr else {
            return Ok(Transformed::no(expr));
        };
        let result = if exists.subquery.outer_ref_columns.is_empty() {
            let query = LogicalPlanBuilder::from(exists.subquery.subquery)
                .project(Vec::<Expr>::new())?
                .limit(0, Some(1))?
                .build()?;
            self.count_rows(query, 0)?
        } else {
            self.correlated_exists(Arc::unwrap_or_clone(exists.subquery.subquery))?
        };
        Ok(Transformed::yes(if exists.negated {
            !result
        } else {
            result
        }))
    }
}

impl ExistsRewriter<'_> {
    /// Returns whether the rewrite of a correlated EXISTS subquery stops in the plan,
    /// without a decision from an aggregation or a limit at the top of the plan
    /// that does not depend on the rows of its input.
    fn stops_in(plan: &LogicalPlan) -> bool {
        match plan {
            LogicalPlan::Projection(projection) => Self::stops_in(&projection.input),
            LogicalPlan::SubqueryAlias(alias) => Self::stops_in(&alias.input),
            LogicalPlan::Sort(sort) => Self::stops_in(&sort.input),
            plan if let Some(hint) = JoinHintNode::from_plan(plan) => Self::stops_in(&hint.input),
            LogicalPlan::Aggregate(aggregate) => !aggregate.group_expr.is_empty(),
            LogicalPlan::Limit(limit) => {
                if matches!(limit.get_fetch_type(), Ok(FetchType::Literal(Some(0)))) {
                    false
                } else if matches!(limit.get_skip_type(), Ok(SkipType::Literal(0))) {
                    Self::stops_in(&limit.input)
                } else {
                    // The rows are counted after skipping some of them.
                    true
                }
            }
            LogicalPlan::TableScan(scan) => match CteReference::try_from_scan(scan) {
                Some(reference) => Self::stops_in(reference.definition().resolved()),
                None => true,
            },
            _ => true,
        }
    }

    /// Returns the plan in which the bounds of each limit are integer literals.
    fn literal_limits(plan: LogicalPlan) -> Result<LogicalPlan> {
        plan.transform_up(|plan| {
            let LogicalPlan::Limit(mut limit) = plan else {
                return Ok(Transformed::no(plan));
            };
            let evaluator = LiteralEvaluator::new();
            for bound in [&mut limit.skip, &mut limit.fetch].into_iter().flatten() {
                if bound.is_volatile() {
                    return Err(plan_datafusion_err!("LIMIT/OFFSET must be constant"));
                }
                let value = evaluator.evaluate(bound)?;
                **bound = lit(LiteralValue(&value).try_to_i64()?);
            }
            Ok(Transformed::yes(LogicalPlan::Limit(limit)))
        })
        .data()
    }

    fn count_rows(&mut self, query: LogicalPlan, skip: usize) -> Result<Expr> {
        let output = self.state.register_field_name("");
        exists_by_count(query, skip, &output, Self::validate_correlated_operators)
    }

    fn correlated_exists(&mut self, query: LogicalPlan) -> Result<Expr> {
        // The subquery output becomes the right input of the mark join. Keep its
        // strategy there while correlated predicates move out of the subquery.
        let (query, strategy) = JoinHintNode::take_from_input(query)?;
        let mut query =
            Self::literal_limits(pull_up_correlated_filters_in_predicate_subquery(query)?.data)?;
        let query = loop {
            query = match query {
                LogicalPlan::Projection(projection) => Arc::unwrap_or_clone(projection.input),
                LogicalPlan::SubqueryAlias(alias) => Arc::unwrap_or_clone(alias.input),
                LogicalPlan::Sort(sort) => Arc::unwrap_or_clone(sort.input),
                ref plan if let Some(hint) = JoinHintNode::from_plan(plan) => {
                    hint.input.as_ref().clone()
                }
                LogicalPlan::Aggregate(ref aggregate) if aggregate.group_expr.is_empty() => {
                    return Ok(lit(true));
                }
                LogicalPlan::Limit(limit) => {
                    if matches!(limit.get_fetch_type()?, FetchType::Literal(Some(0))) {
                        return Ok(lit(false));
                    }
                    match limit.get_skip_type()? {
                        SkipType::Literal(0) => Arc::unwrap_or_clone(limit.input),
                        SkipType::Literal(skip) => {
                            if Self::scalar_aggregate_has_filter(&limit.input).is_some() {
                                return Ok(lit(false));
                            }
                            if exists_in_plan_or_cte_definitions(&limit.input, &mut |plan| {
                                Ok(
                                    matches!(plan, LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty()),
                                )
                            })? {
                                return not_impl_err!(
                                    "projected correlated EXISTS with OFFSET over nested scalar aggregation"
                                );
                            }
                            let input = match strategy {
                                Some(strategy) => prepare_scalar_subquery(JoinHintNode::wrap(
                                    Arc::unwrap_or_clone(limit.input),
                                    strategy,
                                ))?,
                                None => Arc::unwrap_or_clone(limit.input),
                            };
                            return self.count_rows(input, skip);
                        }
                        _ => {
                            return not_impl_err!(
                                "projected correlated EXISTS with non-literal OFFSET"
                            );
                        }
                    }
                }
                // The rewrite looks at a CTE reference as at its definition, except that
                // a reference to a volatile definition is kept when the rewrite would
                // stop in the definition, so that it reads the evaluation of the other
                // references.
                LogicalPlan::TableScan(scan) => match CteReference::try_from_scan(&scan) {
                    Some(reference)
                        if !(reference.definition().volatile()
                            && Self::stops_in(reference.definition().resolved())) =>
                    {
                        Self::literal_limits(reference.definition().resolved().as_ref().clone())?
                    }
                    _ => break LogicalPlan::TableScan(scan),
                },
                query => break query,
            };
        };
        // Pulling these operators above correlation would change empty-input semantics.
        // The definition of a CTE reference does not refer to the outer query, so the
        // correlation is not pulled up through it.
        if query.exists(|plan| {
            Ok(match plan {
                LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.is_empty(),
                LogicalPlan::Limit(limit) => {
                    !matches!(limit.get_skip_type()?, SkipType::Literal(0))
                        || !limit.input.all_out_ref_exprs().is_empty()
                }
                _ => false,
            })
        })? {
            return not_impl_err!(
                "projected correlated EXISTS with nested scalar aggregation or LIMIT/OFFSET"
            );
        }
        Self::validate_correlated_operators(&query)?;
        let mut pull_up = PullUpCorrelatedExpr::new();
        let query = query.rewrite(&mut PredicatePullUp(&mut pull_up)).data()?;
        if !pull_up.can_pull_up {
            return not_impl_err!("projected EXISTS with unsupported correlation");
        }
        let columns: BTreeSet<_> = pull_up
            .correlated_subquery_cols_map
            .into_values()
            .flatten()
            .collect();
        let alias = self.state.register_field_name("");
        let predicate = conjunction(pull_up.join_filters).unwrap_or_else(|| lit(true));
        let predicate = predicate
            .transform_up(|expr| match expr {
                Expr::Column(column) if columns.contains(&column) => Ok(Transformed::yes(
                    Expr::Column(Column::new(Some(alias.clone()), column.name)),
                )),
                Expr::OuterReferenceColumn(_, column) => Ok(Transformed::yes(Expr::Column(column))),
                expr => Ok(Transformed::no(expr)),
            })
            .data()?;
        let query = LogicalPlanBuilder::from(query)
            .alias(alias.clone())?
            .build()?;
        let query = match strategy {
            Some(strategy) => JoinHintNode::wrap(query, strategy),
            None => query,
        };
        self.mark_join(query, predicate, alias)
    }

    fn mark_join(&mut self, query: LogicalPlan, predicate: Expr, alias: String) -> Result<Expr> {
        let input = mem::replace(&mut self.plan, empty_logical_plan());
        self.plan = LogicalPlanBuilder::from(input)
            .join_on(query, JoinType::LeftMark, Some(predicate))?
            .build()?;
        Ok(ScalarUDF::from(CoalesceFunc::new()).call(vec![
            Expr::Column(Column::new(Some(alias), "mark")),
            lit(false),
        ]))
    }

    fn validate_correlated_operators(query: &LogicalPlan) -> Result<()> {
        query.apply(|plan| {
            match plan {
                LogicalPlan::Window(window) if !window.input.all_out_ref_exprs().is_empty() => {
                    // Correlation must remain part of the window's input or partitioning.
                    return not_impl_err!(
                        "projected correlated EXISTS with correlation below a window"
                    );
                }
                LogicalPlan::Aggregate(aggregate) => {
                    let has_correlated_cast = aggregate.input.exists(|plan| {
                        let LogicalPlan::Filter(filter) = plan else {
                            return Ok(false);
                        };
                        for predicate in split_conjunction(&filter.predicate) {
                            if predicate.contains_outer()
                                && predicate.exists(|expr| {
                                    Ok(match expr {
                                        Expr::Cast(cast) => cast.expr.any_column_refs(),
                                        Expr::TryCast(cast) => cast.expr.any_column_refs(),
                                        _ => false,
                                    })
                                })?
                            {
                                return Ok(true);
                            }
                        }
                        Ok(false)
                    })?;
                    if has_correlated_cast {
                        // Grouping by the source column can split equal cast results.
                        return not_impl_err!(
                            "projected correlated EXISTS with cast correlation below aggregation"
                        );
                    }
                }
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }

    /// Identify a scalar aggregate and whether a filter can remove its output row.
    fn scalar_aggregate_has_filter(query: &LogicalPlan) -> Option<bool> {
        match query {
            LogicalPlan::Projection(projection) => {
                Self::scalar_aggregate_has_filter(&projection.input)
            }
            LogicalPlan::SubqueryAlias(alias) => Self::scalar_aggregate_has_filter(&alias.input),
            LogicalPlan::Sort(sort) => Self::scalar_aggregate_has_filter(&sort.input),
            LogicalPlan::Filter(filter) => {
                Self::scalar_aggregate_has_filter(&filter.input).map(|_| true)
            }
            LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.is_empty().then_some(false),
            LogicalPlan::Extension(_) => JoinHintNode::from_plan(query)
                .and_then(|hint| Self::scalar_aggregate_has_filter(&hint.input)),
            _ => None,
        }
    }
}
