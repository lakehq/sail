// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/push_down_filter.rs

//! [`PushDownFilter`] applies filters as early as possible
//!
//! # Precedence: pure extraction projections win
//!
//! [`PushDownLeafProjections`] moves a *pure extraction projection* towards the
//! leaves. Such a projection has only `__datafusion_extracted_N` aliases and
//! pass-through columns. [`PushDownFilter`] moves filters towards the leaves
//! too. For an adjacent filter and pure extraction projection the two rules
//! want the opposite order, so they undo each other on every optimizer pass.
//!
//! **Invariant: `PushDownFilter` yields to a pure extraction projection.** A
//! filter is never moved below such a projection. The extraction projection
//! stays at the bottom of the plan, next to the scan, and the filter stays
//! above it.
//!
//! The reason is that the extraction projection is the node a source absorbs.
//! A Parquet scan merges it into the file projection and reads only the struct
//! leaf, which is what the rule exists for. Keeping the filter one node higher
//! costs nothing at the scan, because `PushDownFilter` records the predicate in
//! [`TableScan::filters`](datafusion_expr::logical_plan::TableScan) in the pass
//! that runs before the extraction projection exists.
//!
//! [`PushDownLeafProjections`]: crate::extract_leaf_expressions::PushDownLeafProjections

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::optimizer::simplify_expressions::simplify_predicates;
use datafusion::optimizer::utils::is_restrict_null_predicate;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::instant::Instant;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, Result, ScalarValue, assert_eq_or_internal_err, internal_err, plan_err,
    qualified_name,
};
use datafusion_expr::expr_rewriter::replace_col;
use datafusion_expr::logical_plan::{Join, JoinType, LogicalPlan, MaterializedCtePlan};
use datafusion_expr::utils::{
    conjunction, expr_to_columns, split_conjunction, split_conjunction_owned,
};
use datafusion_expr::{
    BinaryExpr, Distinct, EmptyRelation, Expr, ExpressionPlacement, Filter, Operator, Projection,
    TableProviderFilterPushDown, and, or,
};
use indexmap::IndexSet;
use itertools::Itertools;
use log::{Level, debug, log_enabled};

use crate::push_down_helpers::{
    ColumnReference, expr_can_fail, expr_needs_short_circuit, has_all_column_refs,
    is_pure_extraction_projection, reorder_predicates, schema_columns,
    split_pushable_with_fallibility_barrier,
};

/// Optimizer rule for pushing (moving) filter expressions down in a plan so
/// they are applied as early as possible.
///
/// # Introduction
///
/// The goal of this rule is to improve query performance by eliminating
/// redundant work.
///
/// For example, given a plan that sorts all values where `a > 10`:
///
/// ```text
///  Filter (a > 10)
///    Sort (a, b)
/// ```
///
/// A better plan is to filter the data *before* the Sort, which sorts fewer
/// rows and therefore does less work overall:
///
/// ```text
///  Sort (a, b)
///    Filter (a > 10)  <-- Filter is moved before the sort
/// ```
///
/// However it is not always possible to push filters down. For example, given a
/// plan that finds the top 3 values and then keeps only those that are greater
/// than 10, if the filter is pushed below the limit it would produce a
/// different result.
///
/// ```text
///  Filter (a > 10)   <-- cannot move this Filter before the limit
///    Limit (fetch=3)
///      Sort (a, b)
/// ```
///
///
/// More formally, a filter-commutative operation is an operation `op` that
/// satisfies `filter(op(data)) = op(filter(data))`.
///
/// The filter-commutative property is plan and column-specific. A filter on `a`
/// can be pushed through a `Aggregate(group_by = [a], agg=[sum(b)])`. However, a
/// filter on `sum(b)` cannot be pushed through the same aggregate.
///
/// # Handling Conjunctions
///
/// It is possible to only push down **part** of a filter expression if it is
/// connected with `AND`s (more formally if it is a "conjunction").
///
/// For example, given the following plan:
///
/// ```text
/// Filter(a > 10 AND sum(b) < 5)
///   Aggregate(group_by = [a], agg = [sum(b)])
/// ```
///
/// The `a > 10` is commutative with the `Aggregate` but `sum(b) < 5` is not.
/// Therefore it is possible to only push down part of the expression, resulting in:
///
/// ```text
/// Filter(sum(b) < 5)
///   Aggregate(group_by = [a], agg = [sum(b)])
///     Filter(a > 10)
/// ```
///
/// # Handling Column Aliases
///
/// This optimizer must sometimes handle rewriting filter expressions when they are
/// pushed. For example, consider a projection that aliases `a+1` to `"b"`:
///
/// ```text
/// Filter (b > 10)
///     Projection: [a+1 AS "b"]  <-- changes the name of `a+1` to `b`
/// ```
///
/// To push this filter below the `Projection`, all references to `b` must be
/// rewritten to `a+1`:
///
/// ```text
/// Projection: [a+1 AS "b"]
///     Filter: (a+1 > 10)  <--- changed from b to a+1
/// ```
/// # Implementation Notes
///
/// This implementation performs a single pass through the plan, "pushing" down
/// filters. When it passes through a filter, it stores that filter, and when it
/// reaches a plan node that does not commute with that filter, it adds the
/// filter to that place. When it passes through a projection, it re-writes the
/// filter's expression taking into account that projection.
#[derive(Default, Debug)]
pub struct PushDownFilter {}

/// For a given JOIN type, determine whether each input of the join is preserved
/// for post-join (`WHERE` clause) filters.
///
/// It is only correct to push filters below a join for preserved inputs.
///
/// # Return Value
/// A tuple of booleans - (left_preserved, right_preserved).
///
/// # "Preserved" input definition
///
/// We say a join side is preserved if the join returns all or a subset of the rows from
/// the relevant side, such that each row of the output table directly maps to a row of
/// the preserved input table. If a table is not preserved, it can provide extra null rows.
/// That is, there may be rows in the output table that don't directly map to a row in the
/// input table.
///
/// For example:
///   - In an inner join, both sides are preserved, because each row of the output
///     maps directly to a row from each side.
///
///   - In a left join, the left side is preserved (we can push predicates) but
///     the right is not, because there may be rows in the output that don't
///     directly map to a row in the right input (due to nulls filling where there
///     is no match on the right).
fn lr_is_preserved(join_type: JoinType) -> (bool, bool) {
    match join_type {
        JoinType::Inner => (true, true),
        JoinType::Left => (true, false),
        JoinType::Right => (false, true),
        JoinType::Full => (false, false),
        // No columns from the right side of the join can be referenced in output
        // predicates for semi/anti joins. The right side must stay `false`:
        // `PullUpCorrelatedExpr` uses it to refuse to pull a correlated filter
        // out of a side that the join does not output.
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (true, false),
        // No columns from the left side of the join can be referenced in output
        // predicates for semi/anti joins. The left side must stay `false`:
        // `PullUpCorrelatedExpr` uses it to refuse to pull a correlated filter
        // out of a side that the join does not output.
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (false, true),
    }
}

/// See [`JoinType::on_lr_is_preserved`] for details.
fn on_lr_is_preserved(join_type: JoinType) -> (bool, bool) {
    join_type.on_lr_is_preserved()
}

/// Evaluates the columns referenced in the given expression to see if they refer
/// only to the left or right columns
#[derive(Debug)]
struct ColumnChecker<'a> {
    /// schema of left join input
    left_schema: &'a DFSchema,
    /// columns in left_schema, computed on demand
    left_columns: Option<HashSet<ColumnReference<'a>>>,
    /// schema of right join input
    right_schema: &'a DFSchema,
    /// columns in left_schema, computed on demand
    right_columns: Option<HashSet<ColumnReference<'a>>>,
}

impl<'a> ColumnChecker<'a> {
    fn new(left_schema: &'a DFSchema, right_schema: &'a DFSchema) -> Self {
        Self {
            left_schema,
            left_columns: None,
            right_schema,
            right_columns: None,
        }
    }

    /// Return true if the expression references only columns from the left side of the join
    fn is_left_only(&mut self, predicate: &Expr) -> bool {
        let left_columns = self
            .left_columns
            .get_or_insert_with(|| schema_columns(self.left_schema));
        has_all_column_refs(predicate, left_columns)
    }

    /// Return true if the expression references only columns from the right side of the join
    fn is_right_only(&mut self, predicate: &Expr) -> bool {
        let right_columns = self
            .right_columns
            .get_or_insert_with(|| schema_columns(self.right_schema));
        has_all_column_refs(predicate, right_columns)
    }
}

/// Determine whether the predicate can evaluate as the join conditions
fn can_evaluate_as_join_condition(predicate: &Expr) -> Result<bool> {
    Ok(!predicate.exists(|expr| match expr {
        Expr::Exists { .. }
        | Expr::InSubquery(_)
        | Expr::SetComparison(_)
        | Expr::ScalarSubquery(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::Unnest(_) => Ok(true),
        Expr::Column(_)
        | Expr::Literal(_, _)
        | Expr::Placeholder(_)
        | Expr::ScalarVariable(_, _)
        | Expr::Alias(_)
        | Expr::BinaryExpr(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Negative(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::InList { .. }
        | Expr::ScalarFunction(_)
        | Expr::HigherOrderFunction(_)
        | Expr::Lambda(_)
        | Expr::LambdaVariable(_) => Ok(false),
        // TODO: remove the next line after `Expr::Wildcard` is removed
        #[expect(deprecated)]
        Expr::AggregateFunction(_)
        | Expr::WindowFunction(_)
        | Expr::Wildcard { .. }
        | Expr::GroupingSet(_) => internal_err!("Unsupported predicate type"),
    })?)
}

/// examine OR clause to see if any useful clauses can be extracted and push down.
/// extract at least one qual from each sub clauses of OR clause, then form the quals
/// to new OR clause as predicate.
///
/// # Example
/// ```text
/// Filter: (a = c and a < 20) or (b = d and b > 10)
///     join/crossjoin:
///          TableScan: projection=[a, b]
///          TableScan: projection=[c, d]
/// ```
///
/// is optimized to
///
/// ```text
/// Filter: (a = c and a < 20) or (b = d and b > 10)
///     join/crossjoin:
///          Filter: (a < 20) or (b > 10)
///              TableScan: projection=[a, b]
///          TableScan: projection=[c, d]
/// ```
///
/// In general, predicates of this form:
///
/// ```sql
/// (A AND B) OR (C AND D)
/// ```
///
/// will be transformed to one of:
///
/// * `((A AND B) OR (C AND D)) AND (A OR C)`
/// * `((A AND B) OR (C AND D)) AND ((A AND B) OR C)`
/// * do nothing.
fn extract_or_clauses_for_join<'a>(
    filters: &'a [Expr],
    schema_cols: &'a HashSet<ColumnReference>,
    join_schema: &'a DFSchema,
    ansi_mode: bool,
) -> impl Iterator<Item = Expr> + 'a {
    // new formed OR clauses and their column references
    filters.iter().filter_map(move |expr| {
        if expr_can_fail(expr, Some(join_schema), ansi_mode) {
            return None;
        }
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) = expr
        {
            let left_expr = extract_or_clause(left.as_ref(), schema_cols);
            let right_expr = extract_or_clause(right.as_ref(), schema_cols);

            // If nothing can be extracted from any sub clauses, do nothing for this OR clause.
            if let (Some(left_expr), Some(right_expr)) = (left_expr, right_expr) {
                return Some(or(left_expr, right_expr));
            }
        }
        None
    })
}

/// extract qual from OR sub-clause.
///
/// A qual is extracted if it only contains set of column references in schema_columns.
///
/// For AND clause, we extract from both sub-clauses, then make new AND clause by extracted
/// clauses if both extracted; Otherwise, use the extracted clause from any sub-clauses or None.
///
/// For OR clause, we extract from both sub-clauses, then make new OR clause by extracted clauses if both extracted;
/// Otherwise, return None.
///
/// For other clause, apply the rule above to extract clause.
fn extract_or_clause(expr: &Expr, schema_columns: &HashSet<ColumnReference>) -> Option<Expr> {
    let mut predicate = None;

    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left: l_expr,
            op: Operator::Or,
            right: r_expr,
        }) => {
            let l_expr = extract_or_clause(l_expr, schema_columns);
            let r_expr = extract_or_clause(r_expr, schema_columns);

            if let (Some(l_expr), Some(r_expr)) = (l_expr, r_expr) {
                predicate = Some(or(l_expr, r_expr));
            }
        }
        Expr::BinaryExpr(BinaryExpr {
            left: l_expr,
            op: Operator::And,
            right: r_expr,
        }) => {
            let l_expr = extract_or_clause(l_expr, schema_columns);
            let r_expr = extract_or_clause(r_expr, schema_columns);

            match (l_expr, r_expr) {
                (Some(l_expr), Some(r_expr)) => {
                    predicate = Some(and(l_expr, r_expr));
                }
                (Some(l_expr), None) => {
                    predicate = Some(l_expr);
                }
                (None, Some(r_expr)) => {
                    predicate = Some(r_expr);
                }
                (None, None) => {
                    predicate = None;
                }
            }
        }
        _ => {
            if has_all_column_refs(expr, schema_columns) {
                predicate = Some(expr.clone());
            }
        }
    }

    predicate
}

/// Returns `true` when `plan` is an `Inner` join or a passthrough wrapper above one,
/// meaning physical `JoinReorder` may reorder inner joins within this subtree.
fn plan_is_inner_join_chain(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join(join) => join.join_type == JoinType::Inner,
        LogicalPlan::Projection(p) => plan_is_inner_join_chain(p.input.as_ref()),
        LogicalPlan::SubqueryAlias(a) => plan_is_inner_join_chain(a.input.as_ref()),
        LogicalPlan::Filter(f) => plan_is_inner_join_chain(f.input.as_ref()),
        LogicalPlan::Repartition(r) => plan_is_inner_join_chain(r.input.as_ref()),
        _ => false,
    }
}

/// Collects conjuncts already enforced by `Filter` and `Inner` `Join` filters in `plan`
/// without crossing nodes that rename columns (`Projection`, `SubqueryAlias`, etc.).
fn collect_existing_conjuncts<'a>(plan: &'a LogicalPlan, out: &mut HashSet<&'a Expr>) {
    match plan {
        LogicalPlan::Filter(filter) => {
            out.extend(split_conjunction(&filter.predicate));
            collect_existing_conjuncts(filter.input.as_ref(), out);
        }
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            if let Some(filter) = &join.filter {
                out.extend(split_conjunction(filter));
            }
            collect_existing_conjuncts(join.left.as_ref(), out);
            collect_existing_conjuncts(join.right.as_ref(), out);
        }
        _ => {}
    }
}

/// push down join/cross-join
fn push_down_all_join(
    predicates: Vec<Expr>,
    inferred_join_predicates: Vec<Expr>,
    mut join: Join,
    on_filter: Vec<Expr>,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    let is_inner_join = join.join_type == JoinType::Inner;
    // Get pushable predicates from current optimizer state
    let (left_preserved, mut right_preserved) = lr_is_preserved(join.join_type);
    let (on_left_preserved, mut on_right_preserved) = on_lr_is_preserved(join.join_type);

    // Null-aware joins (e.g. `NOT IN` with a nullable subquery) implement SQL
    // three-valued logic: a NULL join key on the right/subquery side makes the
    // predicate UNKNOWN and empties the result. Anything pushed into the right
    // input runs before the join can observe those NULLs, so a null-rejecting
    // predicate would drop them and silently produce wrong results.
    // `infer_join_predicates` skips null-aware joins for the same reason.
    //
    // `on_right_preserved` is what actually matters here: it is what lets a
    // right-only join filter — the shape `<constant> NOT IN (<subquery>)`
    // produces — reach the subquery. `right_preserved` is already false for
    // every join type that can carry `null_aware` today, so clearing it is
    // defence in depth.
    if join.null_aware {
        right_preserved = false;
        on_right_preserved = false;
    }

    // The predicates can be divided to three categories:
    // 1) can push through join to its children(left or right)
    // 2) can be converted to join conditions if the join type is Inner
    // 3) should be kept as filter conditions
    let left_schema = join.left.schema();
    let right_schema = join.right.schema();
    let join_schema = Arc::clone(&join.schema);

    let left_schema_columns = schema_columns(left_schema.as_ref());
    let right_schema_columns = schema_columns(right_schema.as_ref());

    let mut left_push = vec![];
    let mut right_push = vec![];
    let mut keep_predicates = vec![];
    let mut join_conditions = vec![];
    let mut checker = ColumnChecker::new(left_schema, right_schema);
    let can_absorb_unguarded_multi_side = is_inner_join
        && on_filter.is_empty()
        && !plan_is_inner_join_chain(join.left.as_ref())
        && !plan_is_inner_join_chain(join.right.as_ref());
    for predicate in predicates {
        // Never move a fallible parent WHERE conjunct into left_push, right_push, or
        // join_conditions: it must remain above the Join so it cannot execute before
        // join matching, ON filters, or on unmatched rows, nor be hoisted onto TableScan
        // via ExtractEquijoinPredicate + FilterNullJoinKeys on subsequent passes.
        // Exception: an unguarded, non-equijoin, genuinely multi-side Inner join predicate
        // with no prior ON/WHERE guards and no child inner-join chain evaluates on the
        // exact same matched pairs inside `join.filter` as in a `Filter` above the join.
        if expr_can_fail(&predicate, Some(join_schema.as_ref()), ansi_mode) {
            if can_absorb_unguarded_multi_side
                && keep_predicates.is_empty()
                && join_conditions.is_empty()
                && !checker.is_left_only(&predicate)
                && !checker.is_right_only(&predicate)
                && !matches!(
                    predicate,
                    Expr::BinaryExpr(BinaryExpr {
                        op: Operator::Eq | Operator::IsNotDistinctFrom,
                        ..
                    })
                )
                && can_evaluate_as_join_condition(&predicate)?
            {
                join_conditions.push(predicate);
            } else {
                keep_predicates.push(predicate);
            }
        } else if left_preserved && checker.is_left_only(&predicate) {
            left_push.push(predicate);
        } else if right_preserved && checker.is_right_only(&predicate) {
            right_push.push(predicate);
        } else if is_inner_join && can_evaluate_as_join_condition(&predicate)? {
            // Here we do not differ it is eq or non-eq predicate, ExtractEquijoinPredicate will extract the eq predicate
            // and convert to the join on condition
            join_conditions.push(predicate);
        } else {
            keep_predicates.push(predicate);
        }
    }

    // Push predicates inferred from the join expression
    for predicate in inferred_join_predicates {
        if checker.is_left_only(&predicate) {
            if !expr_can_fail(&predicate, Some(left_schema.as_ref()), ansi_mode) {
                left_push.push(predicate);
            }
        } else if checker.is_right_only(&predicate)
            && !expr_can_fail(&predicate, Some(right_schema.as_ref()), ansi_mode)
        {
            right_push.push(predicate);
        }
    }

    let mut on_filter_join_conditions = vec![];
    for on in on_filter {
        if expr_can_fail(&on, Some(join_schema.as_ref()), ansi_mode) {
            on_filter_join_conditions.push(on);
        } else if on_left_preserved && checker.is_left_only(&on) {
            left_push.push(on)
        } else if on_right_preserved && checker.is_right_only(&on) {
            right_push.push(on)
        } else {
            on_filter_join_conditions.push(on)
        }
    }

    let mut existing_left = HashSet::new();
    collect_existing_conjuncts(join.left.as_ref(), &mut existing_left);
    let mut existing_right = HashSet::new();
    collect_existing_conjuncts(join.right.as_ref(), &mut existing_right);

    // Extract from OR clause, generate new predicates for both side of join if possible.
    // We only track the unpushable predicates above, skipping clauses already enforced on
    // the target child so subsequent optimizer passes do not re-push duplicates.
    if left_preserved {
        left_push.extend(
            extract_or_clauses_for_join(
                &keep_predicates,
                &left_schema_columns,
                join_schema.as_ref(),
                ansi_mode,
            )
            .filter(|e| e.is_volatile() || !existing_left.contains(e)),
        );
        left_push.extend(
            extract_or_clauses_for_join(
                &join_conditions,
                &left_schema_columns,
                join_schema.as_ref(),
                ansi_mode,
            )
            .filter(|e| e.is_volatile() || !existing_left.contains(e)),
        );
    }
    if right_preserved {
        right_push.extend(
            extract_or_clauses_for_join(
                &keep_predicates,
                &right_schema_columns,
                join_schema.as_ref(),
                ansi_mode,
            )
            .filter(|e| e.is_volatile() || !existing_right.contains(e)),
        );
        right_push.extend(
            extract_or_clauses_for_join(
                &join_conditions,
                &right_schema_columns,
                join_schema.as_ref(),
                ansi_mode,
            )
            .filter(|e| e.is_volatile() || !existing_right.contains(e)),
        );
    }

    // For predicates from join filter, we should check with if a join side is preserved
    // in term of join filtering.
    if on_left_preserved {
        left_push.extend(
            extract_or_clauses_for_join(
                &on_filter_join_conditions,
                &left_schema_columns,
                join_schema.as_ref(),
                ansi_mode,
            )
            .filter(|e| e.is_volatile() || !existing_left.contains(e)),
        );
    }
    if on_right_preserved {
        right_push.extend(
            extract_or_clauses_for_join(
                &on_filter_join_conditions,
                &right_schema_columns,
                join_schema.as_ref(),
                ansi_mode,
            )
            .filter(|e| e.is_volatile() || !existing_right.contains(e)),
        );
    }

    let left_push: IndexSet<Expr> = left_push.into_iter().collect();
    let right_push: IndexSet<Expr> = right_push.into_iter().collect();

    // Keep ON filter conditions before any WHERE conditions moved into the join,
    // deduplicating while preserving order across optimizer passes.
    let join_conditions_empty = join_conditions.is_empty();
    let mut combined_join_conditions: IndexSet<Expr> =
        on_filter_join_conditions.into_iter().collect();
    combined_join_conditions.extend(join_conditions);
    join.filter = conjunction(combined_join_conditions);

    if join_conditions_empty && left_push.is_empty() && right_push.is_empty() {
        // wrap the join on the filter whose predicates must be kept, if any
        return Ok(Transformed::no(with_filters(
            keep_predicates,
            LogicalPlan::Join(join),
        )));
    }

    if let Some(predicate) = conjunction(left_push) {
        join.left = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.left)));
    }

    if let Some(predicate) = conjunction(right_push) {
        join.right = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.right)));
    }

    // wrap the join on the filter whose predicates must be kept, if any
    Ok(Transformed::yes(with_filters(
        keep_predicates,
        LogicalPlan::Join(join),
    )))
}

fn push_down_join(
    mut join: Join,
    parent_predicate: Option<Expr>,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    // Split the parent predicate into individual conjunctive parts.
    let predicates = parent_predicate.map_or_else(Vec::new, split_conjunction_owned);

    // Extract conjunctions from the JOIN's ON filter, if present.
    let on_filters = join
        .filter
        .take()
        .map_or_else(Vec::new, split_conjunction_owned);

    // Are there any new join predicates that can be inferred from the filter expressions?
    let inferred_join_predicates = with_debug_timing("infer_join_predicates", || {
        infer_join_predicates(&join, &predicates, &on_filters, ansi_mode)
    })?;

    if log_enabled!(Level::Debug) {
        debug!(
            "push_down_filter: join_type={:?}, parent_predicates={}, on_filters={}, inferred_join_predicates={}",
            join.join_type,
            predicates.len(),
            on_filters.len(),
            inferred_join_predicates.len()
        );
    }

    if on_filters.is_empty() && predicates.is_empty() && inferred_join_predicates.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }

    push_down_all_join(
        predicates,
        inferred_join_predicates,
        join,
        on_filters,
        ansi_mode,
    )
}

/// Extracts any equi-join join predicates from the given filter expressions.
///
/// Parameters
/// * `join` the join in question
///
/// * `predicates` the pushed down filter expression
///
/// * `on_filters` filters from the join ON clause that have not already been
///   identified as join predicates
fn infer_join_predicates(
    join: &Join,
    predicates: &[Expr],
    on_filters: &[Expr],
    ansi_mode: bool,
) -> Result<Vec<Expr>> {
    // Null-aware joins (e.g. `NOT IN` with a nullable subquery) rely on SQL
    // three-valued logic: a NULL join key on the right/subquery side makes the
    // predicate UNKNOWN and empties the result, so those NULLs must reach the
    // join. Inferring an equi-key predicate here would rewrite a left-side
    // predicate onto the right side and, because the inferred predicate must be
    // null-rejecting, drop the subquery's NULL rows and produce wrong results.
    // Skip inference entirely for null-aware joins.
    if join.null_aware {
        return Ok(vec![]);
    }

    // Only allow both side key is column.
    let join_col_keys = join
        .on
        .iter()
        .filter_map(|(l, r)| {
            let left_col = l.try_as_col()?;
            let right_col = r.try_as_col()?;
            Some((left_col, right_col))
        })
        .collect::<Vec<_>>();

    let join_type = join.join_type;

    let mut inferred_predicates = InferredPredicates::new(join_type);

    infer_join_predicates_from_predicates(
        &join_col_keys,
        predicates,
        join.schema.as_ref(),
        ansi_mode,
        &mut inferred_predicates,
    )?;

    infer_join_predicates_from_on_filters(
        &join_col_keys,
        join_type,
        on_filters,
        join.schema.as_ref(),
        ansi_mode,
        &mut inferred_predicates,
    )?;

    Ok(inferred_predicates.predicates)
}

/// Inferred predicates collector.
/// When the JoinType is not Inner, we need to detect whether the inferred predicate can strictly
/// filter out NULL, otherwise ignore it. e.g.
/// ```text
/// SELECT * FROM t1 LEFT JOIN t2 ON t1.c0 = t2.c0 WHERE t2.c0 IS NULL;
/// ```
/// We cannot infer the predicate `t1.c0 IS NULL`, otherwise the predicate will be pushed down to
/// the left side, resulting in the wrong result.
struct InferredPredicates {
    predicates: Vec<Expr>,
    is_inner_join: bool,
}

impl InferredPredicates {
    fn new(join_type: JoinType) -> Self {
        Self {
            predicates: vec![],
            is_inner_join: join_type == JoinType::Inner,
        }
    }

    fn try_build_predicate(
        &mut self,
        predicate: Expr,
        replace_map: &HashMap<&Column, &Column>,
    ) -> Result<()> {
        if self.is_inner_join
            || matches!(
                is_restrict_null_predicate(predicate.clone(), replace_map.keys().copied()),
                Ok(true)
            )
        {
            self.predicates.push(replace_col(predicate, replace_map)?);
        }

        Ok(())
    }
}

/// Infer predicates from the pushed down predicates.
///
/// Parameters
/// * `join_col_keys` column pairs from the join ON clause
///
/// * `predicates` the pushed down predicates
///
/// * `inferred_predicates` the inferred results
fn infer_join_predicates_from_predicates(
    join_col_keys: &[(&Column, &Column)],
    predicates: &[Expr],
    join_schema: &DFSchema,
    ansi_mode: bool,
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    infer_join_predicates_impl::<true, true>(
        join_col_keys,
        predicates,
        join_schema,
        ansi_mode,
        inferred_predicates,
    )
}

/// Infer predicates from the join filter.
///
/// Parameters
/// * `join_col_keys` column pairs from the join ON clause
///
/// * `join_type` the JoinType of Join
///
/// * `on_filters` filters from the join ON clause that have not already been
///   identified as join predicates
///
/// * `inferred_predicates` the inferred results
fn infer_join_predicates_from_on_filters(
    join_col_keys: &[(&Column, &Column)],
    join_type: JoinType,
    on_filters: &[Expr],
    join_schema: &DFSchema,
    ansi_mode: bool,
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    match join_type {
        JoinType::Full | JoinType::LeftAnti | JoinType::RightAnti => Ok(()),
        JoinType::Inner => infer_join_predicates_impl::<true, true>(
            join_col_keys,
            on_filters,
            join_schema,
            ansi_mode,
            inferred_predicates,
        ),
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftMark => {
            infer_join_predicates_impl::<true, false>(
                join_col_keys,
                on_filters,
                join_schema,
                ansi_mode,
                inferred_predicates,
            )
        }
        JoinType::Right | JoinType::RightSemi | JoinType::RightMark => {
            infer_join_predicates_impl::<false, true>(
                join_col_keys,
                on_filters,
                join_schema,
                ansi_mode,
                inferred_predicates,
            )
        }
    }
}

/// Infer predicates from the given predicates.
///
/// Parameters
/// * `join_col_keys` column pairs from the join ON clause
///
/// * `input_predicates` the given predicates. It can be the pushed down predicates,
///   or it can be the filters of the Join
///
/// * `inferred_predicates` the inferred results
///
/// * `ENABLE_LEFT_TO_RIGHT` indicates that the right table related predicate can
///   be inferred from the left table related predicate
///
/// * `ENABLE_RIGHT_TO_LEFT` indicates that the left table related predicate can
///   be inferred from the right table related predicate
fn infer_join_predicates_impl<
    const ENABLE_LEFT_TO_RIGHT: bool,
    const ENABLE_RIGHT_TO_LEFT: bool,
>(
    join_col_keys: &[(&Column, &Column)],
    input_predicates: &[Expr],
    join_schema: &DFSchema,
    ansi_mode: bool,
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    let mut join_cols_to_replace = HashMap::new();
    for predicate in input_predicates {
        if expr_can_fail(predicate, Some(join_schema), ansi_mode) {
            continue;
        }
        join_cols_to_replace.clear();

        for &col in &predicate.column_refs() {
            for (l, r) in join_col_keys.iter() {
                if ENABLE_LEFT_TO_RIGHT && col == *l {
                    join_cols_to_replace.insert(col, *r);
                    break;
                }
                if ENABLE_RIGHT_TO_LEFT && col == *r {
                    join_cols_to_replace.insert(col, *l);
                    break;
                }
            }
        }
        if join_cols_to_replace.is_empty() {
            continue;
        }

        inferred_predicates.try_build_predicate(predicate.clone(), &join_cols_to_replace)?;
    }
    Ok(())
}

/// Whether `expr` depends on any of the columns named in `names`.
///
/// This is the columns `Expr::column_refs` would collect plus the outer columns
/// that any subquery inside `expr` correlates on. A subquery records those in
/// `Subquery::outer_ref_columns` rather than as an `Expr::Column` in the
/// predicate, and `Expr`'s own traversal does not descend into that field, so
/// looking only at `column_refs` would report such a predicate as depending on
/// nothing and let it be pushed past a node that asked to keep those columns.
fn references_any_column(expr: &Expr, names: &HashSet<String>) -> Result<bool> {
    let mut found = false;
    expr.apply(|e| {
        let outer_refs = match e {
            Expr::Column(col) => {
                if names.contains(&col.name) {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            Expr::Exists(exists) => &exists.subquery.outer_ref_columns,
            Expr::InSubquery(in_subquery) => &in_subquery.subquery.outer_ref_columns,
            Expr::ScalarSubquery(subquery) => &subquery.outer_ref_columns,
            Expr::SetComparison(set_comparison) => &set_comparison.subquery.outer_ref_columns,
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        if outer_refs.iter().any(|outer_ref| {
            matches!(outer_ref, Expr::OuterReferenceColumn(_, c) if names.contains(&c.name))
        }) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

impl OptimizerRule for PushDownFilter {
    fn name(&self) -> &str {
        "push_down_filter"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let ansi_mode = config.options().execution.enable_ansi_mode;
        if let LogicalPlan::Join(join) = plan {
            return push_down_join(join, None, ansi_mode);
        }

        let LogicalPlan::Filter(mut filter) = plan else {
            return Ok(Transformed::no(plan));
        };

        let filter_schema = Arc::clone(filter.input.schema());
        let predicate = split_conjunction_owned(filter.predicate.clone());
        let old_predicate_len = predicate.len();
        let has_fallible = predicate
            .iter()
            .any(|p| expr_can_fail(p, Some(filter_schema.as_ref()), ansi_mode));

        // Preserve exact left-to-right conjunct order whenever any conjunct can fail.
        let new_predicates = if has_fallible {
            predicate
        } else {
            with_debug_timing("simplify_predicates", || simplify_predicates(predicate))?
        };

        if log_enabled!(Level::Debug) {
            debug!(
                "push_down_filter: simplify_predicates old_count={}, new_count={}",
                old_predicate_len,
                new_predicates.len()
            );
        }

        // Place cheap infallible predicates before expensive infallible ones within each
        // contiguous infallible segment so `AND` short-circuiting can skip expensive checks on
        // filtered-out rows without reordering across any fallible predicate.
        let (new_predicates, reorder_changed) =
            reorder_predicates(new_predicates, filter_schema.as_ref(), ansi_mode);

        // An OR branch can change without changing the number of conjuncts.
        // Ignore permutations from grouping comparisons by column: the cost
        // reordering above decides when to change predicate evaluation order.
        let predicates_changed = if old_predicate_len != new_predicates.len() {
            true
        } else {
            let old_predicates = split_conjunction(&filter.predicate);
            new_predicates
                .iter()
                .zip(&old_predicates)
                .any(|(new, old)| new != *old)
                && {
                    let new_predicates: IndexSet<_> = new_predicates.iter().collect();
                    old_predicates
                        .iter()
                        .any(|old| !new_predicates.contains(old))
                }
        };
        if predicates_changed || reorder_changed {
            let Some(new_predicate) = conjunction(new_predicates) else {
                // new_predicates is empty - remove the filter entirely
                // Return the child plan without the filter
                return Ok(Transformed::yes(Arc::unwrap_or_clone(filter.input)));
            };
            filter.predicate = new_predicate;
        }

        // A provider accepting Exact pushdown would absorb FALSE into its scan,
        // hiding the contradiction from EliminateFilter and still invoking scan().
        if matches!(
            filter.predicate,
            Expr::Literal(ScalarValue::Boolean(Some(false)), _)
        ) {
            return Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::clone(filter.input.schema()),
                },
            )));
        }

        // If the child has a fetch (limit) or skip (offset), pushing a filter
        // below it would change semantics: the limit/offset should apply before
        // the filter, not after.
        if filter.input.fetch()?.is_some() || filter.input.skip()?.is_some() {
            return Ok(Transformed::new(
                LogicalPlan::Filter(filter),
                predicates_changed || reorder_changed,
                TreeNodeRecursion::Continue,
            ));
        }

        let result = match Arc::unwrap_or_clone(filter.input) {
            LogicalPlan::Filter(mut child_filter) => {
                // Child filters first to preserve execution order.
                // Use IndexSet to remove duplicates while preserving predicate order.
                let new_predicates: IndexSet<Expr> =
                    split_conjunction_owned(child_filter.predicate)
                        .into_iter()
                        .chain(split_conjunction_owned(filter.predicate))
                        .collect();

                let Some(new_predicate) = conjunction(new_predicates) else {
                    return plan_err!("at least one expression exists");
                };

                child_filter.predicate = new_predicate;
                self.rewrite(LogicalPlan::Filter(child_filter), config)
            }
            LogicalPlan::Repartition(mut repartition) => {
                filter.input = repartition.input;
                repartition.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::Repartition(repartition)))
            }
            LogicalPlan::Distinct(distinct) => {
                let distinct = match distinct {
                    Distinct::All(input) => {
                        filter.input = input;
                        Distinct::All(Arc::new(LogicalPlan::Filter(filter)))
                    }
                    Distinct::On(mut distinct) => {
                        filter.input = distinct.input;
                        distinct.input = Arc::new(LogicalPlan::Filter(filter));
                        Distinct::On(distinct)
                    }
                };

                Ok(Transformed::yes(LogicalPlan::Distinct(distinct)))
            }
            LogicalPlan::Sort(mut sort) => {
                filter.input = sort.input;
                sort.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::Sort(sort)))
            }
            LogicalPlan::SubqueryAlias(mut subquery_alias) => {
                let mut replace_map =
                    HashMap::with_capacity(subquery_alias.input.schema().fields().len());
                for (i, (qualifier, field)) in subquery_alias.input.schema().iter().enumerate() {
                    let (sub_qualifier, sub_field) = subquery_alias.schema.qualified_field(i);
                    replace_map.insert(
                        qualified_name(sub_qualifier, sub_field.name()),
                        Expr::Column(Column::new(qualifier.cloned(), field.name())),
                    );
                }

                filter.predicate = replace_cols_by_name(filter.predicate, &replace_map)?;
                filter.input = subquery_alias.input;
                subquery_alias.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::SubqueryAlias(subquery_alias)))
            }
            LogicalPlan::Projection(projection) => {
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let (mut result, keep_predicates) =
                    rewrite_projection(predicates, projection, ansi_mode)?;
                if result.transformed {
                    result.data = with_filters(keep_predicates, result.data)
                } else {
                    filter.input = Arc::new(result.data);
                    result.data = LogicalPlan::Filter(filter)
                }

                Ok(result)
            }
            LogicalPlan::Unnest(mut unnest) => {
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let mut unnest_struct_columns = vec![];

                for idx in &unnest.struct_type_columns {
                    let (sub_qualifier, field) = unnest.input.schema().qualified_field(*idx);
                    if let DataType::Struct(children) = field.data_type() {
                        let field_name = field.name();
                        for child in children {
                            let child_name = child.name();
                            unnest_struct_columns.push(Column::new(
                                sub_qualifier.cloned(),
                                format!("{field_name}.{child_name}"),
                            ));
                        }
                    }
                }

                let mut accum: HashSet<Column> = HashSet::new();
                // Unnest can drop rows for empty/NULL lists, so never push fallible predicates
                // below Unnest.
                let (non_unnest_predicates, unnest_predicates) =
                    split_pushable_with_fallibility_barrier(
                        predicates,
                        filter_schema.as_ref(),
                        ansi_mode,
                        |predicate| {
                            if expr_can_fail(predicate, Some(filter_schema.as_ref()), ansi_mode) {
                                return Ok(false);
                            }
                            accum.clear();
                            expr_to_columns(predicate, &mut accum)?;

                            let contains_list_columns = unnest
                                .list_type_columns
                                .iter()
                                .any(|(_, unnest_list)| accum.contains(&unnest_list.output_column));
                            let contains_struct_columns =
                                unnest_struct_columns.iter().any(|c| accum.contains(c));

                            Ok(!contains_list_columns && !contains_struct_columns)
                        },
                    )?;

                // Unnest predicates should not be pushed down.
                // If no non-unnest predicates exist, early return
                let Some(push_predicate) = conjunction(non_unnest_predicates) else {
                    filter.input = Arc::new(LogicalPlan::Unnest(unnest));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                };

                // Push down non-unnest filter predicate
                // Unnest
                //   Unnest Input (Projection)
                // -> rewritten to
                // Unnest
                //   Filter
                //     Unnest Input (Projection)
                filter.predicate = push_predicate;
                filter.input = unnest.input;
                // Directly assign new filter plan as the new unnest's input.
                // The new filter plan will go through another rewrite pass since the rule itself
                // is applied recursively to all the child from top to down
                unnest.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(with_filters(
                    unnest_predicates,
                    LogicalPlan::Unnest(unnest),
                )))
            }
            LogicalPlan::Union(mut union) => {
                let mut inputs = Vec::with_capacity(union.inputs.len());
                let mut replace_map = HashMap::with_capacity(union.schema.fields().len());
                for input in union.inputs {
                    replace_map.clear();
                    for (i, (qualifier, field)) in input.schema().iter().enumerate() {
                        let (union_qualifier, union_field) = union.schema.qualified_field(i);
                        replace_map.insert(
                            qualified_name(union_qualifier, union_field.name()),
                            Expr::Column(Column::new(qualifier.cloned(), field.name())),
                        );
                    }

                    let push_predicate =
                        replace_cols_by_name(filter.predicate.clone(), &replace_map)?;
                    inputs.push(Arc::new(LogicalPlan::Filter(Filter::new(
                        push_predicate,
                        input,
                    ))))
                }

                union.inputs = inputs;
                Ok(Transformed::yes(LogicalPlan::Union(union)))
            }
            LogicalPlan::Aggregate(mut agg) => {
                // We can push down Predicate which in groupby_expr.
                // Volatile group keys are excluded: below the aggregate, the
                // predicate would evaluate the key again and see a different
                // value than the one used for grouping.
                let non_volatile_group_exprs: Vec<Expr> = agg
                    .group_expr
                    .iter()
                    .filter(|expr| !expr.is_volatile())
                    .cloned()
                    .collect();
                let group_expr_columns = expr_columns(&non_volatile_group_exprs);

                // As for plan Filter: Column(a+b) > 0 -- Agg: groupby:[Column(a)+Column(b)]
                // After push, we need to replace `a+b` with Column(a)+Column(b)
                // So we need create a replace_map, add {`a+b` --> Expr(Column(a)+Column(b))}
                //
                // Keyed by the output column, the same key `group_expr_columns`
                // is built from, so a predicate admitted below cannot miss its
                // replacement. See `replace_cols_by_column` for why the flat
                // name is not enough.
                let mut replace_map = HashMap::with_capacity(agg.group_expr.len());
                for expr in &agg.group_expr {
                    let (relation, name) = expr.qualified_name();
                    replace_map.insert(Column::new(relation, name), unalias(expr));
                }

                let predicates = split_conjunction_owned(filter.predicate);
                let mut keep_predicates = vec![];
                let mut push_predicates = vec![];
                let mut barrier = false;
                let empty_group_by = agg.group_expr.is_empty();
                let agg_input_schema = Arc::clone(agg.input.schema());
                for expr in predicates {
                    let cols = expr.column_refs();
                    let eligible = cols.iter().all(|c| group_expr_columns.contains(c))
                        && !(empty_group_by
                            && expr_can_fail(&expr, Some(filter_schema.as_ref()), ansi_mode));
                    if !eligible
                        || (barrier
                            && expr_can_fail(&expr, Some(filter_schema.as_ref()), ansi_mode))
                    {
                        barrier = true;
                        keep_predicates.push(expr);
                        continue;
                    }
                    let rewritten = replace_cols_by_column(expr.clone(), &replace_map)?;
                    if (barrier || empty_group_by)
                        && expr_can_fail(&rewritten, Some(agg_input_schema.as_ref()), ansi_mode)
                    {
                        barrier = true;
                        keep_predicates.push(expr);
                    } else {
                        push_predicates.push(rewritten);
                    }
                }

                // If we have a filter to push, we push it down to the input of the aggregate
                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = agg.input;
                    agg.input = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::Aggregate(agg))
                } else {
                    Transformed::no(LogicalPlan::Aggregate(agg))
                };

                // If there are any remaining predicates we can't push, add them back as a filter
                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            // Tries to push filters based on the partition key(s) of the window function(s) used.
            // Example:
            //   Before:
            //     Filter: (a > 1) and (b > 1) and (c > 1)
            //      Window: func() PARTITION BY [a] ...
            //   ---
            //   After:
            //     Filter: (b > 1) and (c > 1)
            //      Window: func() PARTITION BY [a] ...
            //        Filter: (a > 1)
            LogicalPlan::Window(mut window) => {
                // Retrieve the set of potential partition keys where we can push filters by.
                // Unlike aggregations, where there is only one statement per SELECT, there can be
                // multiple window functions, each with potentially different partition keys.
                // Therefore, we need to ensure that any potential partition key returned is used in
                // ALL window functions. Otherwise, filters cannot be pushed by through that column.
                let mut potential_partition_keys: Option<Vec<&Expr>> = None;
                for expr in &window.window_expr {
                    let window_func = match expr {
                        Expr::WindowFunction(window_func) => window_func,
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::WindowFunction(window_func) => window_func,
                            _ => {
                                return internal_err!(
                                    "Window expression alias must wrap Expr::WindowFunction"
                                );
                            }
                        },
                        _ => {
                            return internal_err!("Window expression must be Expr::WindowFunction");
                        }
                    };
                    let keys: Vec<&Expr> = window_func.params.partition_by.iter().collect();
                    potential_partition_keys = Some(match potential_partition_keys {
                        None => keys,
                        Some(existing) => existing
                            .into_iter()
                            .filter(|key| keys.contains(key))
                            .collect(),
                    });
                }
                let potential_partition_keys = potential_partition_keys.unwrap_or_default();

                let predicates = split_conjunction_owned(filter.predicate);
                let (push_predicates, keep_predicates) = split_pushable_with_fallibility_barrier(
                    predicates,
                    filter_schema.as_ref(),
                    ansi_mode,
                    |expr| {
                        // A volatile predicate has to stay above the window: pushing it
                        // changes which rows the window function sees.
                        Ok(!expr.is_volatile()
                            && reads_only_partition_keys(expr, &potential_partition_keys)?)
                    },
                )?;

                // Unlike with aggregations, there are no cases where we have to replace, e.g.,
                // `a+b` with Column(a+b). This is because partition expressions are not available
                // as standalone columns to the user: while an aggregation on `a+b` becomes
                // Column(a + b), in a window partition it stays `func() PARTITION BY [a + b] ...`.
                // That is why the predicate is matched against the key expressions themselves and
                // can be pushed unchanged.

                // If we have a filter to push, we push it down to the input of the aggregate
                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = window.input;
                    window.input = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::Window(window))
                } else {
                    Transformed::no(LogicalPlan::Window(window))
                };

                // If there are any remaining predicates we can't push, add them back as a filter
                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::Join(join) => push_down_join(join, Some(filter.predicate), ansi_mode),
            // Pushes deterministic left-only predicates below the ASOF join and
            // mirrors eligible equality-key predicates to the right input.
            // Example:
            //   Before:
            //     Filter: l.key = 42
            //       AsOfJoin: on=[l.key = r.key]
            //         Left
            //         Right
            //   ---
            //   After:
            //     AsOfJoin: on=[l.key = r.key]
            //       Filter: l.key = 42
            //         Left
            //       Filter: r.key = 42
            //         Right
            LogicalPlan::AsOfJoin(mut join) => {
                // ASOF emits exactly one output row per left row without
                // changing left values, so deterministic left-only predicates
                // can run before matching. Right or mixed predicates must stay
                // above the join because unmatched right fields are NULL-padded.
                let predicates = split_conjunction_owned(filter.predicate);
                let (push_predicates, keep_predicates) = split_pushable_with_fallibility_barrier(
                    predicates,
                    filter_schema.as_ref(),
                    ansi_mode,
                    |predicate| {
                        Ok(!predicate.is_volatile()
                            && predicate
                                .column_refs()
                                .iter()
                                .all(|column| join.left.schema().is_column_from_schema(column)))
                    },
                )?;

                // Every matching pair has equal key values, so a deterministic
                // predicate that refers only to left keys also holds for the
                // corresponding right keys. Expression-based join keys are not
                // mirrored because they cannot be replaced column-for-column.
                let key_replacements = join
                    .on
                    .iter()
                    .filter_map(|(left, right)| Some((left.try_as_col()?, right.try_as_col()?)))
                    .collect::<HashMap<_, _>>();
                let mut right_predicates = Vec::new();
                for predicate in &push_predicates {
                    // Never mirror fallible predicates onto the right side of an ASOF join.
                    if expr_can_fail(predicate, Some(join.left.schema().as_ref()), ansi_mode) {
                        continue;
                    }
                    let columns = predicate.column_refs();
                    if !columns.is_empty()
                        && columns
                            .iter()
                            .all(|column| key_replacements.contains_key(column))
                    {
                        right_predicates.push(replace_col(predicate.clone(), &key_replacements)?);
                    }
                }
                if let Some(predicate) = conjunction(right_predicates) {
                    join.right = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.right)));
                }

                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = join.left;
                    join.left = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::AsOfJoin(join))
                } else {
                    Transformed::no(LogicalPlan::AsOfJoin(join))
                };

                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::TableScan(mut scan) => {
                let filter_predicates = split_conjunction(&filter.predicate);
                // Filters containing scalar subqueries, volatile expressions, or internal
                // short-circuit boolean guards with fallible RHS cannot be pushed to providers
                // (keeping OR/AND-guarded fallible predicates in Filter ensures physical
                // short-circuiting runs on them).
                let candidate_indices: Vec<usize> = filter_predicates
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, pred)| {
                        (!pred.contains_scalar_subquery()
                            && !pred.is_volatile()
                            && !expr_needs_short_circuit(
                                pred,
                                Some(filter_schema.as_ref()),
                                ansi_mode,
                            ))
                        .then_some(idx)
                    })
                    .collect();
                let candidate_filters: Vec<&Expr> = candidate_indices
                    .iter()
                    .filter_map(|&idx| filter_predicates.get(idx).copied())
                    .collect();

                // Check which non-volatile filters are supported by source
                let supported_filters = scan
                    .source
                    .supports_filters_pushdown(candidate_filters.as_slice())?;
                assert_eq_or_internal_err!(
                    candidate_filters.len(),
                    supported_filters.len(),
                    "Vec returned length: {} from supports_filters_pushdown is not the same size as the filters passed, which length is: {}",
                    supported_filters.len(),
                    candidate_filters.len()
                );

                let mut support_by_index: HashMap<usize, TableProviderFilterPushDown> =
                    HashMap::with_capacity(candidate_indices.len());
                for (idx, support) in candidate_indices.into_iter().zip(supported_filters) {
                    support_by_index.insert(idx, support);
                }

                // Single left-to-right pass preserving exact original conjunct order in
                // `new_predicate`. Once any earlier conjunct is encountered (pre-existing
                // `scan.filters`, subquery, volatile, Exact, Inexact, or Unsupported),
                // `barrier = true` prevents pushing subsequent fallible conjuncts into
                // `scan.filters` ahead of or alongside earlier guards.
                let mut push_to_scan: Vec<&Expr> = Vec::new();
                let mut new_predicate: Vec<Expr> = Vec::with_capacity(filter_predicates.len());
                let mut removed_exact = false;
                let mut barrier = !scan.filters.is_empty();

                for (idx, &pred) in filter_predicates.iter().enumerate() {
                    let Some(support) = support_by_index.get(&idx) else {
                        barrier = true;
                        new_predicate.push(pred.clone());
                        continue;
                    };
                    if barrier && expr_can_fail(pred, Some(filter_schema.as_ref()), ansi_mode) {
                        new_predicate.push(pred.clone());
                        continue;
                    }
                    match support {
                        TableProviderFilterPushDown::Exact => {
                            push_to_scan.push(pred);
                            removed_exact = true;
                            barrier = true;
                        }
                        TableProviderFilterPushDown::Inexact => {
                            push_to_scan.push(pred);
                            new_predicate.push(pred.clone());
                            barrier = true;
                        }
                        TableProviderFilterPushDown::Unsupported => {
                            new_predicate.push(pred.clone());
                            barrier = true;
                        }
                    }
                }

                let new_scan_filters: Vec<Expr> = scan
                    .filters
                    .iter()
                    .chain(push_to_scan)
                    .unique()
                    .cloned()
                    .collect();

                if !removed_exact && scan.filters == new_scan_filters {
                    filter.input = Arc::new(LogicalPlan::TableScan(scan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }

                scan.filters = new_scan_filters;
                Ok(Transformed::yes(with_filters(
                    new_predicate,
                    LogicalPlan::TableScan(scan),
                )))
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(mut cte)) => {
                // The output is the output of the continuation, so the filter
                // moves onto the continuation. The body is shared by every scan
                // of the CTE and is never filtered for one of them.
                cte.continuation = Arc::new(LogicalPlan::Filter(Filter::new(
                    filter.predicate,
                    cte.continuation,
                )));
                Ok(Transformed::yes(LogicalPlan::MaterializedCte(
                    MaterializedCtePlan::Cte(cte),
                )))
            }
            // A scan reads the shared body, so the filter stays above it.
            scan @ LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => {
                filter.input = Arc::new(scan);
                Ok(Transformed::no(LogicalPlan::Filter(filter)))
            }
            LogicalPlan::Extension(extension_plan) => {
                // This check prevents the Filter from being removed when the extension node has no children,
                // so we return the original Filter unchanged.
                if extension_plan.node.inputs().is_empty() {
                    filter.input = Arc::new(LogicalPlan::Extension(extension_plan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }
                let prevent_cols = extension_plan.node.prevent_predicate_push_down_columns();

                // determine if we can push any predicates down past the extension node
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let (push_predicates, keep_predicates) = split_pushable_with_fallibility_barrier(
                    predicates,
                    filter_schema.as_ref(),
                    ansi_mode,
                    |expr| Ok(!references_any_column(expr, &prevent_cols)?),
                )?;

                // all predicates are kept, no changes needed
                let Some(predicate) = conjunction(push_predicates) else {
                    filter.input = Arc::new(LogicalPlan::Extension(extension_plan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                };
                let new_children = extension_plan
                    .node
                    .inputs()
                    .into_iter()
                    .map(|child| {
                        LogicalPlan::Filter(Filter::new(predicate.clone(), Arc::new(child.clone())))
                    })
                    .collect();

                // extension with new inputs.
                let extension = LogicalPlan::Extension(extension_plan);
                let new_plan = extension.with_new_exprs(extension.expressions(), new_children)?;
                Ok(Transformed::yes(with_filters(keep_predicates, new_plan)))
            }
            child => {
                filter.input = Arc::new(child);
                Ok(Transformed::no(LogicalPlan::Filter(filter)))
            }
        };
        result.map(|mut result| {
            result.transformed |= predicates_changed || reorder_changed;
            result
        })
    }
}

/// Attempts to push `predicate` into a `FilterExec` below `projection
///
/// # Returns
/// (plan, remaining_predicate)
///
/// `plan` is a LogicalPlan for `projection` with possibly a new FilterExec below it.
/// `remaining_predicate` is any part of the predicate that could not be pushed down
///
/// # Args
/// - predicates: Split predicates like `[foo=5, bar=6]`
/// - projection: The target projection plan to push down the predicates
///
/// # Example
///
/// Pushing a predicate like `foo=5 AND bar=6` with an input plan like this:
///
/// ```text
/// Projection(foo, c+d as bar)
/// ```
///
/// Might result in returning `remaining_predicate` of `bar=6` and a plan like
///
/// ```text
/// Projection(foo, c+d as bar)
///  Filter(foo=5)
///   ...
/// ```
fn rewrite_projection(
    predicates: Vec<Expr>,
    mut projection: Projection,
    ansi_mode: bool,
) -> Result<(Transformed<LogicalPlan>, Vec<Expr>)> {
    // Precedence rule: a filter never moves below a pure extraction projection.
    //
    // `PushDownLeafProjections` moves such a projection below an adjacent
    // filter, so a filter that moved below it is put back above it in the same
    // optimizer pass. The two rules then undo each other on every pass until
    // the pass limit stops them, and the surviving plan is decided by rule
    // order alone. `PushDownFilter` yields here, because the extraction
    // projection is the node the source absorbs: leaving it at the bottom keeps
    // Parquet struct field pruning, and a filter kept one node higher still
    // reaches the scan through `TableScan::filters`, which the pass that
    // created the extraction projection has already set.
    //
    // See the module documentation of `extract_leaf_expressions` for the
    // full statement of the invariant.
    if is_pure_extraction_projection(&projection.expr) {
        return Ok((
            Transformed::no(LogicalPlan::Projection(projection)),
            predicates,
        ));
    }

    // Partition projection expressions into non-pushable vs pushable.
    // Non-pushable expressions are volatile (must not be duplicated) or
    // MoveTowardsLeafNodes (cheap expressions like get_field where re-inlining
    // into a filter causes optimizer instability — ExtractLeafExpressions will
    // undo the push-down, creating an infinite loop that runs until the
    // iteration limit is hit).
    //
    // Keyed by the output column rather than its flat name, for the reason
    // given on `replace_cols_by_column`. `EliminateGroupByConstant` can leave a
    // projection that outputs both `t.a` and `CAST(t.a AS ...)` under that one
    // name.
    let (non_pushable_map, pushable_map): (HashMap<_, _>, HashMap<_, _>) = projection
        .schema
        .iter()
        .zip(projection.expr.iter())
        .map(|((qualifier, field), expr)| {
            (Column::new(qualifier.cloned(), field.name()), unalias(expr))
        })
        .partition(|(_, value)| {
            value.is_volatile() || value.placement() == ExpressionPlacement::MoveTowardsLeafNodes
        });

    let proj_schema = Arc::clone(&projection.schema);
    let proj_input_schema = Arc::clone(projection.input.schema());
    let mut push_predicates = vec![];
    let mut keep_predicates = vec![];
    let mut barrier = false;
    for expr in predicates {
        if contains_column(&expr, &non_pushable_map)?
            || (barrier && expr_can_fail(&expr, Some(proj_schema.as_ref()), ansi_mode))
        {
            barrier = true;
            keep_predicates.push(expr);
            continue;
        }
        let rewritten = replace_cols_by_column(expr.clone(), &pushable_map)?;
        if barrier && expr_can_fail(&rewritten, Some(proj_input_schema.as_ref()), ansi_mode) {
            keep_predicates.push(expr);
        } else {
            push_predicates.push(rewritten);
        }
    }

    let projection = if let Some(expr) = conjunction(push_predicates) {
        // re-write all filters based on this projection
        // E.g. in `Filter: b\n  Projection: a > 1 as b`, we can swap them, but the filter must be "a > 1"
        projection.input = Arc::new(LogicalPlan::Filter(Filter::new(expr, projection.input)));

        Transformed::yes(LogicalPlan::Projection(projection))
    } else {
        Transformed::no(LogicalPlan::Projection(projection))
    };

    Ok((projection, keep_predicates))
}

impl PushDownFilter {
    pub fn new() -> Self {
        Self {}
    }
}

fn with_debug_timing<T, F>(label: &'static str, f: F) -> Result<T>
where
    F: FnOnce() -> Result<T>,
{
    if !log_enabled!(Level::Debug) {
        return f();
    }
    let start = Instant::now();
    let result = f();
    debug!(
        "push_down_filter_timing: section={label}, elapsed_us={}",
        start.elapsed().as_micros()
    );
    result
}

/// replaces columns by its name on the projection.
fn replace_cols_by_name(e: Expr, replace_map: &HashMap<String, impl AsRef<Expr>>) -> Result<Expr> {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr
            && let Some(new_expr) = replace_map.get(&c.flat_name())
        {
            Ok(Transformed::yes(new_expr.as_ref().clone()))
        } else {
            Ok(Transformed::no(expr))
        }
    })
    .data()
}

/// Replaces column references by the expression the node below computes for
/// that column.
///
/// Keyed by [`Column`] rather than by its flat name, because a qualified column
/// `t.a` and an unqualified field named `t.a` are different columns that share a
/// flat name, and a node can output both.
fn replace_cols_by_column(
    e: Expr,
    replace_map: &HashMap<Column, impl AsRef<Expr>>,
) -> Result<Expr> {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr
            && let Some(new_expr) = replace_map.get(c)
        {
            Ok(Transformed::yes(new_expr.as_ref().clone()))
        } else {
            Ok(Transformed::no(expr))
        }
    })
    .data()
}

/// Unalias expression reference.
fn unalias(expr: &Expr) -> &Expr {
    if let Expr::Alias(alias) = expr {
        unalias(&alias.expr)
    } else {
        expr
    }
}

/// check whether the expression uses the columns in `check_map`.
fn contains_column<T>(e: &Expr, check_map: &HashMap<Column, T>) -> Result<bool> {
    e.exists(|expr| Ok(matches!(expr, Expr::Column(c) if check_map.contains_key(c))))
}

fn with_filters(predicates: Vec<Expr>, plan: LogicalPlan) -> LogicalPlan {
    if let Some(predicate) = conjunction(predicates) {
        LogicalPlan::Filter(Filter::new(predicate, Arc::new(plan)))
    } else {
        plan
    }
}

/// Can `expr` be evaluated below a window with these `PARTITION BY` keys?
///
/// A predicate that reads only the partition keys is constant within each
/// partition, so filtering before the window drops whole partitions and leaves
/// the surviving rows' window values unchanged. "Reads only the keys" is checked
/// structurally: every column reference must sit inside a subtree that is equal
/// to one of the keys. Given `PARTITION BY a, b + c`:
///
/// * `a < 5`, `b + c = 4` and `(b + c) + 1 > 10` can be pushed down
/// * `d < 5` and `b < 5` cannot (`b` on its own is not a key), and neither can
///   `c + b = 4` (the match is structural, `c + b` is not `b + c`)
///
/// A predicate containing a subquery is never pushed: what the subquery reads is
/// not visible from the expression tree.
fn reads_only_partition_keys(expr: &Expr, partition_keys: &[&Expr]) -> Result<bool> {
    let mut reads_something_else = false;
    expr.apply(|node| {
        Ok(if partition_keys.contains(&node) {
            // the whole key was matched, so whatever it reads is accounted for
            TreeNodeRecursion::Jump
        } else if reads_beyond_this_node(node) {
            reads_something_else = true;
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(!reads_something_else)
}

/// Does this node read data that walking its children cannot account for? A
/// column reads itself; a subquery reads whatever its plan reads, which
/// `Expr::apply` does not visit.
fn reads_beyond_this_node(node: &Expr) -> bool {
    matches!(
        node,
        Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_)
    )
}

fn expr_columns(exprs: &[Expr]) -> HashSet<Column> {
    exprs
        .iter()
        .map(|expr| {
            let (relation, name) = expr.qualified_name();
            Column::new(relation, name)
        })
        .collect()
}
