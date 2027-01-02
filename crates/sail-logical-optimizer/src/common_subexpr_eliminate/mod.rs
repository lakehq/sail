// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/common_subexpr_eliminate.rs

//! [`CommonSubexprEliminate`] to avoid redundant computation of common sub-expressions

mod cse;

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::cse::{HashNode, NormalizeEq, Normalizeable};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, internal_datafusion_err, qualified_name,
};
use datafusion_expr::expr::{
    AggregateFunction, AggregateFunctionParams, Alias, Between, Cast, Exists, GroupingSet,
    HigherOrderFunction, InList, InSubquery, Lambda, Like, ScalarFunction, SetComparison, TryCast,
    Unnest, WindowFunction, WindowFunctionParams,
};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Aggregate, Filter, LogicalPlan, Projection, Sort, Window};
use datafusion_expr::{BinaryExpr, Case, Expr, ExpressionPlacement, Operator, SortExpr, col};

use self::cse::{CSEController, Cse, FoundCommonNodes};

const CSE_PREFIX: &str = "__common_expr";

/// Performs Common Sub-expression Elimination optimization.
///
/// This optimization improves query performance by computing expressions that
/// appear more than once and reusing those results rather than re-computing the
/// same value
///
/// Currently only common sub-expressions within a single `LogicalPlan` are
/// eliminated.
///
/// # Example
///
/// Given a projection that computes the same expensive expression
/// multiple times such as parsing as string as a date with `to_date` twice:
///
/// ```text
/// ProjectionExec(expr=[extract (day from to_date(c1)), extract (year from to_date(c1))])
/// ```
///
/// This optimization will rewrite the plan to compute the common expression once
/// using a new `ProjectionExec` and then rewrite the original expressions to
/// refer to that new column.
///
/// ```text
/// ProjectionExec(exprs=[extract (day from new_col), extract (year from new_col)]) <-- reuse here
///   ProjectionExec(exprs=[to_date(c1) as new_col]) <-- compute to_date once
/// ```
#[derive(Debug)]
pub struct CommonSubexprEliminate {}

impl CommonSubexprEliminate {
    pub fn new() -> Self {
        Self {}
    }

    fn try_optimize_proj(
        &self,
        projection: Projection,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Projection {
            expr,
            input,
            schema,
            ..
        } = projection;
        let input = Arc::unwrap_or_clone(input);
        let rewritten = self.try_unary_plan(expr, input, config)?;
        let transformed = rewritten.transformed;
        rewritten.map_data(|(new_expr, new_input)| {
            let new_input = Arc::new(new_input);
            // The rewritten expressions keep their names, but their fields can
            // differ: a CASE whose `WHEN x IS NOT NULL THEN x` guard is split
            // into two common subexpressions can no longer be proven non-null.
            // Derive the schema from the new expressions so it matches what
            // the physical planner will compute from them.
            if transformed {
                Projection::try_new(new_expr, new_input)
            } else {
                Projection::try_new_with_schema(new_expr, new_input, schema)
            }
            .map(LogicalPlan::Projection)
        })
    }

    fn try_optimize_sort(
        &self,
        sort: Sort,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Sort { expr, input, fetch } = sort;
        let input = Arc::unwrap_or_clone(input);
        let (sort_expressions, sort_params): (Vec<_>, Vec<(_, _)>) = expr
            .into_iter()
            .map(|sort| (sort.expr, (sort.asc, sort.nulls_first)))
            .unzip();
        let new_sort = self
            .try_unary_plan(sort_expressions, input, config)?
            .update_data(|(new_expr, new_input)| {
                LogicalPlan::Sort(Sort {
                    expr: new_expr
                        .into_iter()
                        .zip(sort_params)
                        .map(|(expr, (asc, nulls_first))| SortExpr {
                            expr,
                            asc,
                            nulls_first,
                        })
                        .collect(),
                    input: Arc::new(new_input),
                    fetch,
                })
            });
        Ok(new_sort)
    }

    fn try_optimize_filter(
        &self,
        filter: Filter,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Filter {
            predicate, input, ..
        } = filter;
        let input = Arc::unwrap_or_clone(input);
        let expr = vec![predicate];
        self.try_unary_plan(expr, input, config)?
            .map_data(|(new_expr, new_input)| {
                let [new_predicate]: [Expr; 1] = new_expr.try_into().map_err(|_| {
                    internal_datafusion_err!("CSE filter expected a single predicate expression")
                })?;
                Filter::try_new(new_predicate, Arc::new(new_input)).map(LogicalPlan::Filter)
            })
    }

    fn try_optimize_window(
        &self,
        window: Window,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // Collects window expressions from consecutive `LogicalPlan::Window` nodes into
        // a list.
        let (window_expr_list, window_schemas, input) = get_consecutive_window_exprs(window);

        // Extract common sub-expressions from the list.

        match Cse::new(ExprCSEController::new(
            config.alias_generator().as_ref(),
            ExprMask::Normal,
        ))
        .extract_common_nodes(window_expr_list)?
        {
            // If there are common sub-expressions, then the insert a projection node
            // with the common expressions between the new window nodes and the
            // original input.
            FoundCommonNodes::Yes {
                common_nodes: common_exprs,
                new_nodes_list: new_exprs_list,
                original_nodes_list: original_exprs_list,
            } => build_common_expr_project_plan(input, common_exprs).map(|new_input| {
                Transformed::yes((new_exprs_list, new_input, Some(original_exprs_list)))
            }),
            FoundCommonNodes::No {
                original_nodes_list: original_exprs_list,
            } => Ok(Transformed::no((original_exprs_list, input, None))),
        }?
        // Recurse into the new input.
        // (This is similar to what a `ApplyOrder::TopDown` optimizer rule would do.)
        .transform_data(|(new_window_expr_list, new_input, window_expr_list)| {
            self.rewrite(new_input, config)?
                .map_data(|new_input| Ok((new_window_expr_list, new_input, window_expr_list)))
        })?
        // Rebuild the consecutive window nodes.
        .map_data(|(new_window_expr_list, new_input, window_expr_list)| {
            // If there were common expressions extracted, then we need to make sure
            // we restore the original column names.
            // TODO: Although `find_common_exprs()` inserts aliases around extracted
            //  common expressions this doesn't mean that the original column names
            //  (schema) are preserved due to the inserted aliases are not always at
            //  the top of the expression.
            //  Let's consider improving `find_common_exprs()` to always keep column
            //  names and get rid of additional name preserving logic here.
            if let Some(window_expr_list) = window_expr_list {
                let name_preserver = NamePreserver::new_for_projection();
                let saved_names = window_expr_list
                    .iter()
                    .map(|exprs| {
                        exprs
                            .iter()
                            .map(|expr| name_preserver.save(expr))
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>();
                new_window_expr_list.into_iter().zip(saved_names).try_rfold(
                    new_input,
                    |plan, (new_window_expr, saved_names)| {
                        let new_window_expr = new_window_expr
                            .into_iter()
                            .zip(saved_names)
                            .map(|(new_window_expr, saved_name)| {
                                saved_name.restore(new_window_expr)
                            })
                            .collect::<Vec<_>>();
                        Window::try_new(new_window_expr, Arc::new(plan)).map(LogicalPlan::Window)
                    },
                )
            } else {
                new_window_expr_list
                    .into_iter()
                    .zip(window_schemas)
                    .try_rfold(new_input, |plan, (new_window_expr, schema)| {
                        Window::try_new_with_schema(new_window_expr, Arc::new(plan), schema)
                            .map(LogicalPlan::Window)
                    })
            }
        })
    }

    fn try_optimize_aggregate(
        &self,
        aggregate: Aggregate,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Aggregate {
            group_expr,
            aggr_expr,
            input,
            schema,
            ..
        } = aggregate;
        let input = Arc::unwrap_or_clone(input);
        // Extract common sub-expressions from the aggregate and grouping expressions.
        match Cse::new(ExprCSEController::new(
            config.alias_generator().as_ref(),
            ExprMask::Normal,
        ))
        .extract_common_nodes(vec![group_expr, aggr_expr])?
        {
            // If there are common sub-expressions, then insert a projection node
            // with the common expressions between the new aggregate node and the
            // original input.
            FoundCommonNodes::Yes {
                common_nodes: common_exprs,
                new_nodes_list: mut new_exprs_list,
                original_nodes_list: mut original_exprs_list,
            } => {
                let new_aggr_expr = new_exprs_list.pop().ok_or_else(|| {
                    internal_datafusion_err!(
                        "CSE aggregate missing rewritten aggregate expressions"
                    )
                })?;
                let new_group_expr = new_exprs_list.pop().ok_or_else(|| {
                    internal_datafusion_err!("CSE aggregate missing rewritten grouping expressions")
                })?;

                build_common_expr_project_plan(input, common_exprs).and_then(|new_input| {
                    let aggr_expr = original_exprs_list.pop().ok_or_else(|| {
                        internal_datafusion_err!(
                            "CSE aggregate missing original aggregate expressions"
                        )
                    })?;
                    Ok(Transformed::yes((
                        new_aggr_expr,
                        new_group_expr,
                        new_input,
                        Some(aggr_expr),
                    )))
                })
            }

            FoundCommonNodes::No {
                original_nodes_list: mut original_exprs_list,
            } => {
                let new_aggr_expr = original_exprs_list.pop().ok_or_else(|| {
                    internal_datafusion_err!("CSE aggregate missing original aggregate expressions")
                })?;
                let new_group_expr = original_exprs_list.pop().ok_or_else(|| {
                    internal_datafusion_err!("CSE aggregate missing original grouping expressions")
                })?;

                Ok(Transformed::no((
                    new_aggr_expr,
                    new_group_expr,
                    input,
                    None,
                )))
            }
        }?
        // Recurse into the new input.
        // (This is similar to what a `ApplyOrder::TopDown` optimizer rule would do.)
        .transform_data(|(new_aggr_expr, new_group_expr, new_input, aggr_expr)| {
            self.rewrite(new_input, config)?.map_data(|new_input| {
                Ok((
                    new_aggr_expr,
                    new_group_expr,
                    aggr_expr,
                    Arc::new(new_input),
                ))
            })
        })?
        // Try extracting common aggregate expressions and rebuild the aggregate node.
        .transform_data(|(new_aggr_expr, new_group_expr, aggr_expr, new_input)| {
            // Extract common aggregate sub-expressions from the aggregate expressions.
            match Cse::new(ExprCSEController::new(
                config.alias_generator().as_ref(),
                ExprMask::NormalAndAggregates,
            ))
            .extract_common_nodes(vec![new_aggr_expr])?
            {
                FoundCommonNodes::Yes {
                    common_nodes: common_exprs,
                    new_nodes_list: mut new_exprs_list,
                    original_nodes_list: mut original_exprs_list,
                } => {
                    let rewritten_aggr_expr = new_exprs_list.pop().ok_or_else(|| {
                        internal_datafusion_err!(
                            "CSE aggregate missing rewritten aggregate expressions"
                        )
                    })?;
                    let new_aggr_expr = original_exprs_list.pop().ok_or_else(|| {
                        internal_datafusion_err!(
                            "CSE aggregate missing original aggregate expressions"
                        )
                    })?;
                    let saved_names = if let Some(aggr_expr) = aggr_expr {
                        let name_preserver = NamePreserver::new_for_projection();
                        aggr_expr
                            .iter()
                            .map(|expr| Some(name_preserver.save(expr)))
                            .collect::<Vec<_>>()
                    } else {
                        (0..new_aggr_expr.len()).map(|_| None).collect()
                    };

                    let mut agg_exprs = common_exprs
                        .into_iter()
                        .map(|(expr, expr_alias)| expr.alias(expr_alias))
                        .collect::<Vec<_>>();

                    let mut proj_exprs =
                        Vec::with_capacity(new_group_expr.len() + rewritten_aggr_expr.len());
                    for expr in &new_group_expr {
                        extract_expressions(expr, &mut proj_exprs)
                    }
                    for ((expr_rewritten, expr_orig), saved_name) in rewritten_aggr_expr
                        .into_iter()
                        .zip(new_aggr_expr)
                        .zip(saved_names)
                    {
                        if expr_rewritten == expr_orig {
                            let expr_rewritten = if let Some(saved_name) = saved_name {
                                saved_name.restore(expr_rewritten)
                            } else {
                                expr_rewritten
                            };
                            if let Expr::Alias(Alias { expr, name, .. }) = expr_rewritten {
                                agg_exprs.push(expr.alias(&name));
                                proj_exprs.push(Expr::Column(Column::from_name(name)));
                            } else {
                                let expr_alias = config.alias_generator().next(CSE_PREFIX);
                                let (qualifier, field_name) = expr_rewritten.qualified_name();
                                let out_name = qualified_name(qualifier.as_ref(), &field_name);

                                agg_exprs.push(expr_rewritten.alias(&expr_alias));
                                proj_exprs.push(
                                    Expr::Column(Column::from_name(expr_alias)).alias(out_name),
                                );
                            }
                        } else {
                            proj_exprs.push(expr_rewritten);
                        }
                    }

                    let agg = LogicalPlan::Aggregate(Aggregate::try_new(
                        new_input,
                        new_group_expr,
                        agg_exprs,
                    )?);
                    Projection::try_new(proj_exprs, Arc::new(agg))
                        .map(|p| Transformed::yes(LogicalPlan::Projection(p)))
                }

                // If there aren't any common aggregate sub-expressions, then just
                // rebuild the aggregate node.
                FoundCommonNodes::No {
                    original_nodes_list: mut original_exprs_list,
                } => {
                    let rewritten_aggr_expr = original_exprs_list.pop().ok_or_else(|| {
                        internal_datafusion_err!(
                            "CSE aggregate missing original aggregate expressions"
                        )
                    })?;

                    // If there were common expressions extracted, then we need to
                    // make sure we restore the original column names.
                    // TODO: Although `find_common_exprs()` inserts aliases around
                    //  extracted common expressions this doesn't mean that the
                    //  original column names (schema) are preserved due to the
                    //  inserted aliases are not always at the top of the
                    //  expression.
                    //  Let's consider improving `find_common_exprs()` to always
                    //  keep column names and get rid of additional name
                    //  preserving logic here.
                    if let Some(aggr_expr) = aggr_expr {
                        let name_preserver = NamePreserver::new_for_projection();
                        let saved_names = aggr_expr
                            .iter()
                            .map(|expr| name_preserver.save(expr))
                            .collect::<Vec<_>>();
                        let new_aggr_expr = rewritten_aggr_expr
                            .into_iter()
                            .zip(saved_names)
                            .map(|(new_expr, saved_name)| saved_name.restore(new_expr))
                            .collect::<Vec<Expr>>();

                        // Since `group_expr` may have changed, schema may also.
                        // Use `try_new()` method.
                        Aggregate::try_new(new_input, new_group_expr, new_aggr_expr)
                            .map(LogicalPlan::Aggregate)
                            .map(Transformed::no)
                    } else {
                        Aggregate::try_new_with_schema(
                            new_input,
                            new_group_expr,
                            rewritten_aggr_expr,
                            schema,
                        )
                        .map(LogicalPlan::Aggregate)
                        .map(Transformed::no)
                    }
                }
            }
        })
    }

    /// Rewrites the expr list and input to remove common subexpressions
    ///
    /// # Parameters
    ///
    /// * `exprs`: List of expressions in the node
    /// * `input`: input plan (that produces the columns referred to in `exprs`)
    ///
    /// # Return value
    ///
    ///  Returns `(rewritten_exprs, new_input)`. `new_input` is either:
    ///
    /// 1. The original `input` of no common subexpressions were extracted
    /// 2. A newly added projection on top of the original input
    ///    that computes the common subexpressions
    fn try_unary_plan(
        &self,
        exprs: Vec<Expr>,
        input: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<(Vec<Expr>, LogicalPlan)>> {
        // Extract common sub-expressions from the expressions.
        match Cse::new(ExprCSEController::new(
            config.alias_generator().as_ref(),
            ExprMask::Normal,
        ))
        .extract_common_nodes(vec![exprs])?
        {
            FoundCommonNodes::Yes {
                common_nodes: common_exprs,
                new_nodes_list: mut new_exprs_list,
                original_nodes_list: _,
            } => {
                let new_exprs = new_exprs_list.pop().ok_or_else(|| {
                    internal_datafusion_err!("CSE unary plan missing rewritten expressions")
                })?;
                build_common_expr_project_plan(input, common_exprs)
                    .map(|new_input| Transformed::yes((new_exprs, new_input)))
            }
            FoundCommonNodes::No {
                original_nodes_list: mut original_exprs_list,
            } => {
                let new_exprs = original_exprs_list.pop().ok_or_else(|| {
                    internal_datafusion_err!("CSE unary plan missing original expressions")
                })?;
                Ok(Transformed::no((new_exprs, input)))
            }
        }?
        // Recurse into the new input.
        // (This is similar to what a `ApplyOrder::TopDown` optimizer rule would do.)
        .transform_data(|(new_exprs, new_input)| {
            self.rewrite(new_input, config)?
                .map_data(|new_input| Ok((new_exprs, new_input)))
        })
    }
}

/// Get all window expressions inside the consecutive window operators.
///
/// Returns the window expressions, and the input to the deepest child
/// LogicalPlan.
///
/// For example, if the input window looks like
///
/// ```text
///   LogicalPlan::Window(exprs=[a, b, c])
///     LogicalPlan::Window(exprs=[d])
///       InputPlan
/// ```
///
/// Returns:
/// *  `window_exprs`: `[[a, b, c], [d]]`
/// * InputPlan
///
/// Consecutive window expressions may refer to same complex expression.
///
/// If same complex expression is referred more than once by subsequent
/// `WindowAggr`s, we can cache complex expression by evaluating it with a
/// projection before the first WindowAggr.
///
/// This enables us to cache complex expression "c3+c4" for following plan:
///
/// ```text
/// WindowAggr: windowExpr=[[sum(c9) ORDER BY [c3 + c4] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
/// --WindowAggr: windowExpr=[[sum(c9) ORDER BY [c3 + c4] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
/// ```
///
/// where, it is referred once by each `WindowAggr` (total of 2) in the plan.
fn get_consecutive_window_exprs(window: Window) -> (Vec<Vec<Expr>>, Vec<DFSchemaRef>, LogicalPlan) {
    let mut window_expr_list = vec![];
    let mut window_schemas = vec![];
    let mut plan = LogicalPlan::Window(window);
    while let LogicalPlan::Window(Window {
        input,
        window_expr,
        schema,
    }) = plan
    {
        window_expr_list.push(window_expr);
        window_schemas.push(schema);

        plan = Arc::unwrap_or_clone(input);
    }
    (window_expr_list, window_schemas, plan)
}

impl OptimizerRule for CommonSubexprEliminate {
    fn apply_order(&self) -> Option<ApplyOrder> {
        // This rule handles recursion itself in a `ApplyOrder::TopDown` like manner.
        // This is because in some cases adjacent nodes are collected (e.g. `Window`) and
        // CSEd as a group, which can't be done in a simple `ApplyOrder::TopDown` rule.
        None
    }

    #[recursive::recursive]
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let original_schema = Arc::clone(plan.schema());

        let optimized_plan = match plan {
            LogicalPlan::Projection(proj) => self.try_optimize_proj(proj, config)?,
            LogicalPlan::Sort(sort) => self.try_optimize_sort(sort, config)?,
            LogicalPlan::Filter(filter) => self.try_optimize_filter(filter, config)?,
            LogicalPlan::Window(window) => self.try_optimize_window(window, config)?,
            LogicalPlan::Aggregate(agg) => self.try_optimize_aggregate(agg, config)?,
            LogicalPlan::Join(_)
            | LogicalPlan::AsOfJoin(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::TableScan(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::Extension(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::MaterializedCte(_) => {
                // This rule handles recursion itself in a `ApplyOrder::TopDown` like
                // manner. Process uncorrelated subqueries in expressions
                // (e.g., Expr::ScalarSubquery), then direct children.
                plan.map_uncorrelated_subqueries(|c| self.rewrite(c, config))?
                    .transform_sibling(|plan| plan.map_children(|c| self.rewrite(c, config)))?
            }
        };

        // If we rewrote the plan, ensure the schema stays the same
        if optimized_plan.transformed && optimized_plan.data.schema() != &original_schema {
            optimized_plan.map_data(|optimized_plan| {
                build_recover_project_plan(&original_schema, optimized_plan)
            })
        } else {
            Ok(optimized_plan)
        }
    }

    fn name(&self) -> &str {
        "common_sub_expression_eliminate"
    }
}

/// Which type of [expressions](Expr) should be considered for rewriting?
#[derive(Debug, Clone, Copy)]
enum ExprMask {
    /// Ignores:
    ///
    /// - [`Literal`](Expr::Literal)
    /// - [`Columns`](Expr::Column)
    /// - [`ScalarVariable`](Expr::ScalarVariable)
    /// - [`Alias`](Expr::Alias)
    /// - [`Wildcard`](Expr::Wildcard)
    /// - [`AggregateFunction`](Expr::AggregateFunction)
    Normal,

    /// Like [`Normal`](Self::Normal), but includes [`AggregateFunction`](Expr::AggregateFunction).
    NormalAndAggregates,
}

struct ExprCSEController<'a> {
    alias_generator: &'a AliasGenerator,
    mask: ExprMask,

    // how many aliases have we seen so far
    alias_counter: usize,
}

impl<'a> ExprCSEController<'a> {
    fn new(alias_generator: &'a AliasGenerator, mask: ExprMask) -> Self {
        Self {
            alias_generator,
            mask,
            alias_counter: 0,
        }
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/expr/src/expr.rs
/// Compares two expressions for CSE equivalence in a single pass, additionally checking
/// literal Arrow `DataType` (including `Timestamp` timezones and nested literal types) and
/// `FieldMetadata` on `Expr::Literal` / `Expr::Alias`, which `ScalarValue::PartialEq` and
/// `Expr::normalize_eq` otherwise ignore.
#[recursive::recursive]
fn expr_normalize_eq(left: &Expr, right: &Expr) -> bool {
    match (left, right) {
        (Expr::Literal(l_val, l_meta), Expr::Literal(r_val, r_meta)) => {
            l_val == r_val && l_val.data_type() == r_val.data_type() && l_meta == r_meta
        }
        (Expr::BinaryExpr(l), Expr::BinaryExpr(r)) => {
            l.op == r.op
                && ((expr_normalize_eq(&l.left, &r.left) && expr_normalize_eq(&l.right, &r.right))
                    || (left.can_normalize()
                        && expr_normalize_eq(&l.left, &r.right)
                        && expr_normalize_eq(&l.right, &r.left)))
        }
        (
            Expr::Alias(Alias {
                expr: l_expr,
                relation: l_relation,
                name: l_name,
                metadata: l_metadata,
            }),
            Expr::Alias(Alias {
                expr: r_expr,
                relation: r_relation,
                name: r_name,
                metadata: r_metadata,
            }),
        ) => {
            l_name == r_name
                && l_relation == r_relation
                && l_metadata == r_metadata
                && expr_normalize_eq(l_expr, r_expr)
        }
        (
            Expr::Like(Like {
                negated: l_negated,
                expr: l_expr,
                pattern: l_pattern,
                escape_char: l_escape_char,
                case_insensitive: l_case_insensitive,
            }),
            Expr::Like(Like {
                negated: r_negated,
                expr: r_expr,
                pattern: r_pattern,
                escape_char: r_escape_char,
                case_insensitive: r_case_insensitive,
            }),
        )
        | (
            Expr::SimilarTo(Like {
                negated: l_negated,
                expr: l_expr,
                pattern: l_pattern,
                escape_char: l_escape_char,
                case_insensitive: l_case_insensitive,
            }),
            Expr::SimilarTo(Like {
                negated: r_negated,
                expr: r_expr,
                pattern: r_pattern,
                escape_char: r_escape_char,
                case_insensitive: r_case_insensitive,
            }),
        ) => {
            l_negated == r_negated
                && l_escape_char == r_escape_char
                && l_case_insensitive == r_case_insensitive
                && expr_normalize_eq(l_expr, r_expr)
                && expr_normalize_eq(l_pattern, r_pattern)
        }
        (Expr::Not(l), Expr::Not(r))
        | (Expr::IsNotNull(l), Expr::IsNotNull(r))
        | (Expr::IsNull(l), Expr::IsNull(r))
        | (Expr::IsTrue(l), Expr::IsTrue(r))
        | (Expr::IsFalse(l), Expr::IsFalse(r))
        | (Expr::IsUnknown(l), Expr::IsUnknown(r))
        | (Expr::IsNotTrue(l), Expr::IsNotTrue(r))
        | (Expr::IsNotFalse(l), Expr::IsNotFalse(r))
        | (Expr::IsNotUnknown(l), Expr::IsNotUnknown(r))
        | (Expr::Negative(l), Expr::Negative(r)) => expr_normalize_eq(l, r),
        (
            Expr::Unnest(Unnest {
                expr: l_expr,
                outer: l_outer,
            }),
            Expr::Unnest(Unnest {
                expr: r_expr,
                outer: r_outer,
            }),
        ) => l_outer == r_outer && expr_normalize_eq(l_expr, r_expr),
        (
            Expr::Between(Between {
                expr: l_expr,
                negated: l_negated,
                low: l_low,
                high: l_high,
            }),
            Expr::Between(Between {
                expr: r_expr,
                negated: r_negated,
                low: r_low,
                high: r_high,
            }),
        ) => {
            l_negated == r_negated
                && expr_normalize_eq(l_expr, r_expr)
                && expr_normalize_eq(l_low, r_low)
                && expr_normalize_eq(l_high, r_high)
        }
        (
            Expr::Cast(Cast {
                expr: l_expr,
                field: l_field,
            }),
            Expr::Cast(Cast {
                expr: r_expr,
                field: r_field,
            }),
        )
        | (
            Expr::TryCast(TryCast {
                expr: l_expr,
                field: l_field,
            }),
            Expr::TryCast(TryCast {
                expr: r_expr,
                field: r_field,
            }),
        ) => l_field == r_field && expr_normalize_eq(l_expr, r_expr),
        (
            Expr::ScalarFunction(ScalarFunction {
                func: l_func,
                args: l_args,
            }),
            Expr::ScalarFunction(ScalarFunction {
                func: r_func,
                args: r_args,
            }),
        ) => {
            l_func == r_func
                && l_args.len() == r_args.len()
                && l_args
                    .iter()
                    .zip(r_args.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
        }
        (
            Expr::HigherOrderFunction(HigherOrderFunction {
                func: l_func,
                args: l_args,
            }),
            Expr::HigherOrderFunction(HigherOrderFunction {
                func: r_func,
                args: r_args,
            }),
        ) => {
            l_func == r_func
                && l_args.len() == r_args.len()
                && l_args
                    .iter()
                    .zip(r_args.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
        }
        (
            Expr::Lambda(Lambda {
                params: l_params,
                body: l_body,
            }),
            Expr::Lambda(Lambda {
                params: r_params,
                body: r_body,
            }),
        ) => l_params == r_params && expr_normalize_eq(l_body, r_body),
        (
            Expr::AggregateFunction(AggregateFunction {
                func: l_func,
                params:
                    AggregateFunctionParams {
                        args: l_args,
                        distinct: l_distinct,
                        filter: l_filter,
                        order_by: l_order_by,
                        null_treatment: l_null_treatment,
                    },
            }),
            Expr::AggregateFunction(AggregateFunction {
                func: r_func,
                params:
                    AggregateFunctionParams {
                        args: r_args,
                        distinct: r_distinct,
                        filter: r_filter,
                        order_by: r_order_by,
                        null_treatment: r_null_treatment,
                    },
            }),
        ) => {
            l_func == r_func
                && l_distinct == r_distinct
                && l_null_treatment == r_null_treatment
                && l_args.len() == r_args.len()
                && l_args
                    .iter()
                    .zip(r_args.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
                && match (l_filter, r_filter) {
                    (Some(lf), Some(rf)) => expr_normalize_eq(lf, rf),
                    (None, None) => true,
                    _ => false,
                }
                && l_order_by.len() == r_order_by.len()
                && l_order_by.iter().zip(r_order_by.iter()).all(|(a, b)| {
                    a.asc == b.asc
                        && a.nulls_first == b.nulls_first
                        && expr_normalize_eq(&a.expr, &b.expr)
                })
        }
        (Expr::WindowFunction(l), Expr::WindowFunction(r)) => {
            let WindowFunction {
                fun: l_fun,
                params:
                    WindowFunctionParams {
                        args: l_args,
                        window_frame: l_window_frame,
                        partition_by: l_partition_by,
                        order_by: l_order_by,
                        filter: l_filter,
                        null_treatment: l_null_treatment,
                        distinct: l_distinct,
                    },
            } = l.as_ref();
            let WindowFunction {
                fun: r_fun,
                params:
                    WindowFunctionParams {
                        args: r_args,
                        window_frame: r_window_frame,
                        partition_by: r_partition_by,
                        order_by: r_order_by,
                        filter: r_filter,
                        null_treatment: r_null_treatment,
                        distinct: r_distinct,
                    },
            } = r.as_ref();
            l_fun == r_fun
                && l_window_frame == r_window_frame
                && match (l_filter, r_filter) {
                    (Some(a), Some(b)) => expr_normalize_eq(a, b),
                    (None, None) => true,
                    _ => false,
                }
                && l_null_treatment == r_null_treatment
                && l_args.len() == r_args.len()
                && l_args
                    .iter()
                    .zip(r_args.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
                && l_partition_by.len() == r_partition_by.len()
                && l_partition_by
                    .iter()
                    .zip(r_partition_by.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
                && l_order_by.len() == r_order_by.len()
                && l_order_by.iter().zip(r_order_by.iter()).all(|(a, b)| {
                    a.asc == b.asc
                        && a.nulls_first == b.nulls_first
                        && expr_normalize_eq(&a.expr, &b.expr)
                })
                && l_distinct == r_distinct
        }
        (
            Expr::Exists(Exists {
                subquery: l_subquery,
                negated: l_negated,
            }),
            Expr::Exists(Exists {
                subquery: r_subquery,
                negated: r_negated,
            }),
        ) => l_negated == r_negated && l_subquery.normalize_eq(r_subquery),
        (
            Expr::InSubquery(InSubquery {
                expr: l_expr,
                subquery: l_subquery,
                negated: l_negated,
            }),
            Expr::InSubquery(InSubquery {
                expr: r_expr,
                subquery: r_subquery,
                negated: r_negated,
            }),
        ) => {
            l_negated == r_negated
                && expr_normalize_eq(l_expr, r_expr)
                && l_subquery.normalize_eq(r_subquery)
        }
        (
            Expr::SetComparison(SetComparison {
                expr: l_expr,
                subquery: l_subquery,
                op: l_op,
                quantifier: l_quantifier,
            }),
            Expr::SetComparison(SetComparison {
                expr: r_expr,
                subquery: r_subquery,
                op: r_op,
                quantifier: r_quantifier,
            }),
        ) => {
            l_op == r_op
                && l_quantifier == r_quantifier
                && expr_normalize_eq(l_expr, r_expr)
                && l_subquery.normalize_eq(r_subquery)
        }
        (Expr::ScalarSubquery(l_subquery), Expr::ScalarSubquery(r_subquery)) => {
            l_subquery.normalize_eq(r_subquery)
        }
        (
            Expr::GroupingSet(GroupingSet::Rollup(l_exprs)),
            Expr::GroupingSet(GroupingSet::Rollup(r_exprs)),
        )
        | (
            Expr::GroupingSet(GroupingSet::Cube(l_exprs)),
            Expr::GroupingSet(GroupingSet::Cube(r_exprs)),
        ) => {
            l_exprs.len() == r_exprs.len()
                && l_exprs
                    .iter()
                    .zip(r_exprs.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
        }
        (
            Expr::GroupingSet(GroupingSet::GroupingSets(l_exprs)),
            Expr::GroupingSet(GroupingSet::GroupingSets(r_exprs)),
        ) => {
            l_exprs.len() == r_exprs.len()
                && l_exprs.iter().zip(r_exprs.iter()).all(|(a, b)| {
                    a.len() == b.len()
                        && a.iter().zip(b.iter()).all(|(x, y)| expr_normalize_eq(x, y))
                })
        }
        (
            Expr::InList(InList {
                expr: l_expr,
                list: l_list,
                negated: l_negated,
            }),
            Expr::InList(InList {
                expr: r_expr,
                list: r_list,
                negated: r_negated,
            }),
        ) => {
            l_negated == r_negated
                && expr_normalize_eq(l_expr, r_expr)
                && l_list.len() == r_list.len()
                && l_list
                    .iter()
                    .zip(r_list.iter())
                    .all(|(a, b)| expr_normalize_eq(a, b))
        }
        (
            Expr::Case(Case {
                expr: l_expr,
                when_then_expr: l_when_then_expr,
                else_expr: l_else_expr,
            }),
            Expr::Case(Case {
                expr: r_expr,
                when_then_expr: r_when_then_expr,
                else_expr: r_else_expr,
            }),
        ) => {
            l_when_then_expr.len() == r_when_then_expr.len()
                && l_when_then_expr.iter().zip(r_when_then_expr.iter()).all(
                    |((lw, lt), (rw, rt))| expr_normalize_eq(lw, rw) && expr_normalize_eq(lt, rt),
                )
                && match (l_expr, r_expr) {
                    (Some(le), Some(re)) => expr_normalize_eq(le, re),
                    (None, None) => true,
                    (_, _) => false,
                }
                && match (l_else_expr, r_else_expr) {
                    (Some(le), Some(re)) => expr_normalize_eq(le, re),
                    (None, None) => true,
                    (_, _) => false,
                }
        }
        (_, _) => left == right,
    }
}
// SPDX-SnippetEnd

impl CSEController for ExprCSEController<'_> {
    type Node = Expr;

    fn hash_node<H: Hasher>(node: &Expr, state: &mut H) {
        node.hash_node(state);
        match node {
            // `ScalarValue::Hash` ignores `Timestamp` timezones and `Expr::hash_node` ignores
            // literal `FieldMetadata`; include both so CSE never equates `TIMESTAMP` and
            // `TIMESTAMP_NTZ` (or literals with distinct type metadata).
            Expr::Literal(scalar_value, metadata) => {
                scalar_value.data_type().hash(state);
                metadata.hash(state);
            }
            Expr::Alias(Alias { metadata, .. }) => {
                metadata.hash(state);
            }
            _ => {}
        }
    }

    fn normalize_eq(left: &Expr, right: &Expr) -> bool {
        expr_normalize_eq(left, right)
    }

    fn conditional_children(node: &Expr) -> Option<(Vec<&Expr>, Vec<&Expr>)> {
        match node {
            // In case of `ScalarFunction`s and `HigherOrderFunction`s we don't know which children are surely
            // executed so start visiting all children conditionally and stop the
            // recursion with `TreeNodeRecursion::Jump`.
            Expr::ScalarFunction(ScalarFunction { func, args }) => func.conditional_arguments(args),
            Expr::HigherOrderFunction(HigherOrderFunction { func, args }) => {
                func.conditional_arguments(args)
            }

            // In case of `And` and `Or` the first child is surely executed, but we
            // account subexpressions as conditional in the second.
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::And | Operator::Or,
                right,
            }) => Some((vec![left.as_ref()], vec![right.as_ref()])),

            // In case of `Case` the optional base expression and the first when
            // expressions are surely executed, but we account subexpressions as
            // conditional in the others.
            Expr::Case(Case {
                expr,
                when_then_expr,
                else_expr,
            }) => Some((
                expr.iter()
                    .map(|e| e.as_ref())
                    .chain(when_then_expr.iter().take(1).map(|(when, _)| when.as_ref()))
                    .collect(),
                when_then_expr
                    .iter()
                    .take(1)
                    .map(|(_, then)| then.as_ref())
                    .chain(
                        when_then_expr
                            .iter()
                            .skip(1)
                            .flat_map(|(when, then)| [when.as_ref(), then.as_ref()]),
                    )
                    .chain(else_expr.iter().map(|e| e.as_ref()))
                    .collect(),
            )),

            // An aggregate function with a `FILTER` clause evaluates the filter for
            // every input row, but it evaluates its arguments only for the rows that
            // pass the filter. Extracting an argument subexpression into a projection
            // below the aggregate would evaluate it for the rejected rows too, which
            // can raise an error (for example a failed cast or a division by zero)
            // that the filter must prevent. The `ORDER BY` expressions of the
            // aggregate are conservatively handled like the arguments.
            Expr::AggregateFunction(AggregateFunction {
                params:
                    AggregateFunctionParams {
                        args,
                        filter: Some(filter),
                        order_by,
                        ..
                    },
                ..
            }) => Some((
                vec![filter.as_ref()],
                args.iter()
                    .chain(order_by.iter().map(|sort| &sort.expr))
                    .collect(),
            )),

            // The arguments of a window function with a `FILTER` clause are
            // conservatively handled like the arguments of a filtered aggregate.
            // The window executor does not guarantee the same today:
            // `AggregateWindowExpr::get_result_column` evaluates the arguments
            // before it applies the filter. This rule must not rely on that order,
            // so it does not extract a subexpression that occurs only in such
            // arguments. The `PARTITION BY` and `ORDER BY` expressions of the
            // window are evaluated for every input row.
            Expr::WindowFunction(window_function) => {
                let WindowFunction {
                    params:
                        WindowFunctionParams {
                            args,
                            partition_by,
                            order_by,
                            filter: Some(filter),
                            ..
                        },
                    ..
                } = window_function.as_ref()
                else {
                    return None;
                };
                Some((
                    partition_by
                        .iter()
                        .chain(order_by.iter().map(|sort| &sort.expr))
                        .chain([filter.as_ref()])
                        .collect(),
                    args.iter().collect(),
                ))
            }
            _ => None,
        }
    }

    fn is_valid(node: &Expr) -> bool {
        !node.is_volatile_node() && !matches!(node, Expr::Lambda(_) | Expr::LambdaVariable(_))
    }

    fn is_ignored(&self, node: &Expr) -> bool {
        // MoveTowardsLeafNodes expressions (e.g. get_field) are cheap struct
        // field accesses that the ExtractLeafExpressions / PushDownLeafProjections
        // rules deliberately duplicate when needed (one copy for a filter
        // predicate, another for an output column). CSE deduplicating them
        // creates intermediate projections that fight with those rules,
        // causing optimizer instability — ExtractLeafExpressions will undo
        // the dedup, creating an infinite loop that runs until the iteration
        // limit is hit. Skip them.
        if node.placement() == ExpressionPlacement::MoveTowardsLeafNodes {
            return true;
        }

        // TODO: remove the next line after `Expr::Wildcard` is removed
        #[expect(deprecated)]
        let is_normal_minus_aggregates = matches!(
            node,
            // TODO: there's an argument for removing `Literal` from here,
            // maybe using `Expr::placemement().should_push_to_leaves()` instead
            // so that we extract common literals and don't broadcast them to num_batch_rows multiple times.
            // However that currently breaks things like `percentile_cont()` which expect literal arguments
            // (and would instead be getting `col(__common_expr_n)`).
            Expr::Literal(..)
                | Expr::Column(..)
                | Expr::ScalarVariable(..)
                | Expr::Alias(..)
                | Expr::Wildcard { .. }
                | Expr::Lambda(_)
                | Expr::LambdaVariable(_)
                | Expr::WindowFunction(..)
        );

        let is_aggr = matches!(node, Expr::AggregateFunction(..));

        match self.mask {
            ExprMask::Normal => is_normal_minus_aggregates || is_aggr,
            ExprMask::NormalAndAggregates => is_normal_minus_aggregates,
        }
    }

    fn generate_alias(&self) -> String {
        self.alias_generator.next(CSE_PREFIX)
    }

    fn rewrite(&mut self, node: &Self::Node, alias: &str) -> Self::Node {
        // alias the expressions without an `Alias` ancestor node
        if self.alias_counter > 0 {
            col(alias)
        } else {
            self.alias_counter += 1;
            col(alias).alias(node.schema_name().to_string())
        }
    }

    fn rewrite_f_down(&mut self, node: &Expr) {
        if matches!(node, Expr::Alias(_)) {
            self.alias_counter += 1;
        }
    }
    fn rewrite_f_up(&mut self, node: &Expr) {
        if matches!(node, Expr::Alias(_)) {
            self.alias_counter -= 1
        }
    }
}

impl Default for CommonSubexprEliminate {
    fn default() -> Self {
        Self::new()
    }
}

/// Build the "intermediate" projection plan that evaluates the extracted common
/// expressions.
///
/// # Arguments
/// input: the input plan
///
/// common_exprs: which common subexpressions were used (and thus are added to
/// intermediate projection)
///
/// expr_stats: the set of common subexpressions
fn build_common_expr_project_plan(
    input: LogicalPlan,
    common_exprs: Vec<(Expr, String)>,
) -> Result<LogicalPlan> {
    let mut fields_set = BTreeSet::new();
    let mut project_exprs = common_exprs
        .into_iter()
        .map(|(expr, expr_alias)| {
            fields_set.insert(expr_alias.clone());
            Ok(expr.alias(expr_alias))
        })
        .collect::<Result<Vec<_>>>()?;

    for (qualifier, field) in input.schema().iter() {
        if fields_set.insert(qualified_name(qualifier, field.name())) {
            project_exprs.push(Expr::from((qualifier, field)));
        }
    }

    Projection::try_new(project_exprs, Arc::new(input)).map(LogicalPlan::Projection)
}

/// Build the projection plan to eliminate unnecessary columns produced by
/// the "intermediate" projection plan built in [build_common_expr_project_plan].
///
/// This is required to keep the schema the same for plans that pass the input
/// on to the output, such as `Filter` or `Sort`.
fn build_recover_project_plan(schema: &DFSchema, input: LogicalPlan) -> Result<LogicalPlan> {
    let col_exprs = schema.iter().map(Expr::from).collect();
    Projection::try_new(col_exprs, Arc::new(input)).map(LogicalPlan::Projection)
}

fn extract_expressions(expr: &Expr, result: &mut Vec<Expr>) {
    if let Expr::GroupingSet(groupings) = expr {
        for e in groupings.distinct_expr() {
            let (qualifier, field_name) = e.qualified_name();
            let col = Column::new(qualifier, field_name);
            result.push(Expr::Column(col))
        }
        result.push(Expr::Column(Column::from_name(
            Aggregate::INTERNAL_GROUPING_ID,
        )));
    } else {
        let (qualifier, field_name) = expr.qualified_name();
        let col = Column::new(qualifier, field_name);
        result.push(Expr::Column(col));
    }
}
