// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_cross_join.rs

//! [`EliminateCrossJoin`] converts `CROSS JOIN` to `INNER JOIN` if join predicates are available.
use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, NullEquality, Result, internal_err};
use datafusion_expr::expr::{BinaryExpr, Expr};
use datafusion_expr::logical_plan::{
    Filter, Join, JoinConstraint, JoinType, LogicalPlan, Projection,
};
use datafusion_expr::utils::{can_hash, find_valid_equijoin_key_pair};
use datafusion_expr::{ExprSchemable, Operator, and, build_join_schema};

use crate::push_down_helpers::{JoinKeySet, expr_can_fail};

#[derive(Default, Debug)]
pub struct EliminateCrossJoin;

impl EliminateCrossJoin {
    pub fn new() -> Self {
        Self {}
    }

    fn rewrite_inner(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
        ansi_mode: bool,
    ) -> Result<Transformed<LogicalPlan>> {
        let plan_schema = Arc::clone(plan.schema());
        let mut possible_join_keys = JoinKeySet::new();
        let mut all_inputs: Vec<LogicalPlan> = vec![];
        let mut all_filters: Vec<Expr> = vec![];
        let mut null_equality = NullEquality::NullEqualsNothing;

        let parent_predicate = if let LogicalPlan::Filter(filter) = plan {
            // if input isn't a join that can potentially be rewritten
            // avoid unwrapping the input
            let rewritable = matches!(
                filter.input.as_ref(),
                LogicalPlan::Join(Join {
                    join_type: JoinType::Inner,
                    ..
                })
            );

            if !rewritable {
                // recursively try to rewrite children
                return rewrite_children(self, LogicalPlan::Filter(filter), config, ansi_mode);
            }

            // Skip flattening/teardown when the join chain has no cross join and
            // the parent WHERE clause contributes no new non-fallible join keys.
            if !join_chain_has_cross_join(filter.input.as_ref()) {
                let mut existing_keys = JoinKeySet::new();
                collect_join_chain_keys(filter.input.as_ref(), &mut existing_keys);
                let len_before = existing_keys.len();
                extract_possible_join_keys(
                    &filter.predicate,
                    filter.input.schema(),
                    ansi_mode,
                    &mut existing_keys,
                );
                if existing_keys.len() == len_before {
                    return rewrite_children(self, LogicalPlan::Filter(filter), config, ansi_mode);
                }
            }

            let Filter {
                input, predicate, ..
            } = filter;

            // Extract null_equality setting from the input join
            if let LogicalPlan::Join(join) = input.as_ref() {
                null_equality = join.null_equality;
            }

            let input_schema = Arc::clone(input.schema());
            flatten_join_inputs(
                Arc::unwrap_or_clone(input),
                &mut possible_join_keys,
                &mut all_inputs,
                &mut all_filters,
            );

            extract_possible_join_keys(
                &predicate,
                &input_schema,
                ansi_mode,
                &mut possible_join_keys,
            );
            Some(predicate)
        } else {
            match plan {
                LogicalPlan::Join(Join {
                    join_type: JoinType::Inner,
                    null_equality: original_null_equality,
                    ..
                }) => {
                    if !join_chain_has_cross_join(&plan) {
                        return rewrite_children(self, plan, config, ansi_mode);
                    }
                    flatten_join_inputs(
                        plan,
                        &mut possible_join_keys,
                        &mut all_inputs,
                        &mut all_filters,
                    );
                    null_equality = original_null_equality;
                    None
                }
                _ => {
                    // recursively try to rewrite children
                    return rewrite_children(self, plan, config, ansi_mode);
                }
            }
        };

        // Rewrite each flattened input once, before reassembling the joins.
        // `rewrite_inner` preserves its input's schema, which is all that
        // `find_inner_join` looks at, so this is equivalent to rewriting the
        // children of the reassembled join tree, but avoids flattening and
        // rebuilding the rest of the join chain again at every nesting level.
        let mut all_inputs: VecDeque<LogicalPlan> = all_inputs
            .into_iter()
            .map(|input| self.rewrite_inner(input, config, ansi_mode).map(|t| t.data))
            .collect::<Result<VecDeque<_>>>()?;

        // Join keys are handled locally:
        let mut all_join_keys = JoinKeySet::new();
        let Some(mut left) = all_inputs.pop_front() else {
            return internal_err!("EliminateCrossJoin expected at least one input plan");
        };
        while !all_inputs.is_empty() {
            left = find_inner_join(
                left,
                &mut all_inputs,
                &possible_join_keys,
                &mut all_join_keys,
                null_equality,
            )?
            // Join keys may contain uncorrelated subqueries to rewrite
            .map_uncorrelated_subqueries(|input| self.rewrite_inner(input, config, ansi_mode))?
            .data;
        }

        if &plan_schema != left.schema() {
            left = LogicalPlan::Projection(Projection::new_from_schema(
                Arc::new(left),
                Arc::clone(&plan_schema),
            ));
        }

        if let Some(predicate) = all_filters.into_iter().reduce(and) {
            // Add any filters on top in inner-to-outer ON order - PushDownFilter
            // can push non-fallible filters down to applicable joins.
            left = LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(left))?);
        }

        let Some(predicate) = parent_predicate else {
            return Ok(Transformed::yes(left));
        };

        // If there are no join keys then do nothing:
        if all_join_keys.is_empty() {
            Filter::try_new(predicate, Arc::new(left))
                .map(|filter| Transformed::yes(LogicalPlan::Filter(filter)))
        } else {
            // Remove join expressions from filter:
            match remove_join_expressions(predicate, &all_join_keys) {
                Some(filter_expr) => Filter::try_new(filter_expr, Arc::new(left))
                    .map(|filter| Transformed::yes(LogicalPlan::Filter(filter))),
                _ => Ok(Transformed::yes(left)),
            }
        }
    }
}

/// Eliminate cross joins by rewriting them to inner joins when possible.
///
/// # Example
/// The initial plan for this query:
/// ```sql
/// select ... from a, b where a.x = b.y and b.xx = 100;
/// ```
///
/// Looks like this:
/// ```text
/// Filter(a.x = b.y AND b.xx = 100)
///  Cross Join
///   TableScan a
///   TableScan b
/// ```
///
/// After the rule is applied, the plan will look like this:
/// ```text
/// Filter(b.xx = 100)
///   InnerJoin(a.x = b.y)
///     TableScan a
///     TableScan b
/// ```
///
/// # Other Examples
/// * 'select ... from a, b where a.x = b.y and b.xx = 100;'
/// * 'select ... from a, b where (a.x = b.y and b.xx = 100) or (a.x = b.y and b.xx = 200);'
/// * 'select ... from a, b, c where (a.x = b.y and b.xx = 100 and a.z = c.z)
/// * or (a.x = b.y and b.xx = 200 and a.z=c.z);'
/// * 'select ... from a, b where a.x > b.y'
///
/// For above queries, the join predicate is available in filters and they are moved to
/// join nodes appropriately
///
/// This fix helps to improve the performance of TPCH Q19. issue#78
impl OptimizerRule for EliminateCrossJoin {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // Fast path: nothing to do if the plan contains no `Join` nodes.
        // Without this guard the rule still falls through to
        // `rewrite_children`, which walks the entire plan, processes
        // uncorrelated subqueries, and rewrites every direct child via
        // `map_children` (clone-on-write) — paid by every query in the
        // logical optimizer pipeline. Same shape as the
        // `plan_has_subqueries` fast-path landed in #22298.
        if !plan_has_joins(&plan) {
            return Ok(Transformed::no(plan));
        }
        self.rewrite_inner(plan, config, config.options().execution.enable_ansi_mode)
    }

    fn name(&self) -> &str {
        "eliminate_cross_join"
    }
}

/// Returns `true` if `plan` contains at least one [`LogicalPlan::Join`]
/// node, either directly in its tree *or* inside an embedded subquery
/// plan reachable through `Expr::ScalarSubquery` / `Expr::InSubquery`
/// / `Expr::Exists` / `Expr::SetComparison`.
///
/// Used as a fast-path gate at the top of [`EliminateCrossJoin::rewrite`]
/// so that join-free plans skip the full recursive rewrite. Subquery
/// traversal matters because `rewrite_children` also dives into
/// uncorrelated subqueries via `map_uncorrelated_subqueries`; ignoring
/// them here would skip optimizing a `CROSS JOIN` that sits only inside
/// an `IN (SELECT ... FROM a, b)`-style predicate.
///
/// `LogicalPlan::apply_with_subqueries` already implements the
/// "walk this node + every child + every subquery plan" traversal we
/// need, so the helper is a thin wrapper around it.
fn plan_has_joins(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::Join(_)) {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    found
}

fn join_chain_has_cross_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            join.on.is_empty()
                || join_chain_has_cross_join(join.left.as_ref())
                || join_chain_has_cross_join(join.right.as_ref())
        }
        _ => false,
    }
}

fn collect_join_chain_keys(plan: &LogicalPlan, join_keys: &mut JoinKeySet) {
    if let LogicalPlan::Join(join) = plan
        && join.join_type == JoinType::Inner
    {
        join_keys.insert_all(join.on.iter());
        collect_join_chain_keys(join.left.as_ref(), join_keys);
        collect_join_chain_keys(join.right.as_ref(), join_keys);
    }
}

fn rewrite_children(
    optimizer: &EliminateCrossJoin,
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    // Process uncorrelated subqueries in expressions, then direct children.
    let transformed_plan = plan
        .map_uncorrelated_subqueries(|input| optimizer.rewrite_inner(input, config, ansi_mode))?
        .transform_sibling(|plan| {
            plan.map_children(|input| optimizer.rewrite_inner(input, config, ansi_mode))
        })?;

    // recompute schema if the plan was transformed
    if transformed_plan.transformed {
        transformed_plan.map_data(|plan| plan.recompute_schema())
    } else {
        Ok(transformed_plan)
    }
}

/// Recursively collect inputs, join keys, and filters from inner joins
/// (including cross joins). Other nodes are retained as inputs without
/// flattening them.
fn flatten_join_inputs(
    plan: LogicalPlan,
    possible_join_keys: &mut JoinKeySet,
    all_inputs: &mut Vec<LogicalPlan>,
    all_filters: &mut Vec<Expr>,
) {
    match plan {
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            possible_join_keys.insert_all_owned(join.on);
            flatten_join_inputs(
                Arc::unwrap_or_clone(join.left),
                possible_join_keys,
                all_inputs,
                all_filters,
            );
            flatten_join_inputs(
                Arc::unwrap_or_clone(join.right),
                possible_join_keys,
                all_inputs,
                all_filters,
            );
            if let Some(filter) = join.filter {
                all_filters.push(filter);
            }
        }
        _ => {
            all_inputs.push(plan);
        }
    }
}

/// Finds the next to join with the left input plan,
///
/// Finds the next `right` from `rights` that can be joined with `left_input`
/// plan based on the join keys in `possible_join_keys`.
///
/// If such a matching `right` is found:
/// 1. Adds the matching join keys to `all_join_keys`.
/// 2. Returns `left_input JOIN right ON (all join keys)`.
///
/// If no matching `right` is found:
/// 1. Removes the first plan from `rights`
/// 2. Returns `left_input CROSS JOIN right`.
fn find_inner_join(
    left_input: LogicalPlan,
    rights: &mut VecDeque<LogicalPlan>,
    possible_join_keys: &JoinKeySet,
    all_join_keys: &mut JoinKeySet,
    null_equality: NullEquality,
) -> Result<LogicalPlan> {
    for (i, right_input) in rights.iter().enumerate() {
        let mut join_keys = vec![];

        for (l, r) in possible_join_keys.iter() {
            let key_pair =
                find_valid_equijoin_key_pair(l, r, left_input.schema(), right_input.schema())?;

            // Save join keys
            if let Some((valid_l, valid_r)) = key_pair
                && can_hash(&valid_l.get_type(left_input.schema())?)
            {
                join_keys.push((valid_l, valid_r));
            }
        }

        // Found one or more matching join keys
        if !join_keys.is_empty() {
            all_join_keys.insert_all(join_keys.iter());
            let Some(right_input) = rights.remove(i) else {
                return internal_err!("EliminateCrossJoin right input index {i} out of bounds");
            };
            let join_schema = Arc::new(build_join_schema(
                left_input.schema(),
                right_input.schema(),
                &JoinType::Inner,
            )?);

            return Ok(LogicalPlan::Join(Join {
                left: Arc::new(left_input),
                right: Arc::new(right_input),
                join_type: JoinType::Inner,
                join_constraint: JoinConstraint::On,
                on: join_keys,
                filter: None,
                schema: join_schema,
                null_equality,
                null_aware: false,
                null_aware_value_keys: 0,
            }));
        }
    }

    // no matching right plan had any join keys, cross join with the first right
    // plan
    let Some(right) = rights.pop_front() else {
        return internal_err!("EliminateCrossJoin expected at least one remaining right input");
    };
    let join_schema = Arc::new(build_join_schema(
        left_input.schema(),
        right.schema(),
        &JoinType::Inner,
    )?);

    Ok(LogicalPlan::Join(Join {
        left: Arc::new(left_input),
        right: Arc::new(right),
        schema: join_schema,
        on: vec![],
        filter: None,
        join_type: JoinType::Inner,
        join_constraint: JoinConstraint::On,
        null_equality,
        null_aware: false,
        null_aware_value_keys: 0,
    }))
}

/// Extract join keys from a WHERE clause
fn extract_possible_join_keys(
    expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    join_keys: &mut JoinKeySet,
) {
    if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr {
        match op {
            Operator::Eq => {
                // Never hoist fallible expressions from a parent WHERE clause into
                // join.on, where FilterNullJoinKeys would push them onto inputs
                // ahead of earlier join/ON filters.
                if expr_can_fail(left, Some(schema), ansi_mode)
                    || expr_can_fail(right, Some(schema), ansi_mode)
                {
                    return;
                }
                // insert handles ensuring  we don't add the same Join keys multiple times
                join_keys.insert(left, right);
            }
            Operator::And => {
                extract_possible_join_keys(left, schema, ansi_mode, join_keys);
                extract_possible_join_keys(right, schema, ansi_mode, join_keys)
            }
            // Fix for issue#78 join predicates from inside of OR expr also pulled up properly.
            Operator::Or => {
                let mut left_join_keys = JoinKeySet::new();
                let mut right_join_keys = JoinKeySet::new();

                extract_possible_join_keys(left, schema, ansi_mode, &mut left_join_keys);
                extract_possible_join_keys(right, schema, ansi_mode, &mut right_join_keys);

                join_keys.insert_intersection(&left_join_keys, &right_join_keys)
            }
            _ => (),
        }
    }
}

/// Remove join expressions from a filter expression
///
/// # Returns
/// * `Some()` when there are few remaining predicates in filter_expr
/// * `None` otherwise
fn remove_join_expressions(expr: Expr, join_keys: &JoinKeySet) -> Option<Expr> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) if join_keys.contains(&left, &right) => {
            // was a join key, so remove it
            None
        }
        // Fix for issue#78 join predicates from inside of OR expr also pulled up properly.
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if op == Operator::And => {
            let l = remove_join_expressions(*left, join_keys);
            let r = remove_join_expressions(*right, join_keys);
            match (l, r) {
                (Some(ll), Some(rr)) => Some(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(ll),
                    op,
                    Box::new(rr),
                ))),
                (Some(ll), _) => Some(ll),
                (_, Some(rr)) => Some(rr),
                _ => None,
            }
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if op == Operator::Or => {
            let l = remove_join_expressions(*left, join_keys);
            let r = remove_join_expressions(*right, join_keys);
            match (l, r) {
                (Some(ll), Some(rr)) => Some(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(ll),
                    op,
                    Box::new(rr),
                ))),
                // When either `left` or `right` is empty, it means they are `true`
                // so OR'ing anything with them will also be true
                _ => None,
            }
        }
        _ => Some(expr),
    }
}
