// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::optimizer::extract_equijoin_predicate::ExtractEquijoinPredicate;
use datafusion::optimizer::push_down_filter::PushDownFilter as DataFusionPushDownFilter;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{AggregateFunction, Alias, BinaryExpr, Case, Sort, WindowFunction};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, Filter, JoinType, LogicalPlan, Projection, Sort as LogicalSort, Window,
};
use datafusion_expr::utils::{conjunction, merge_schema, split_conjunction_owned};
use datafusion_expr::{Expr, ExprSchemable, Operator, ScalarUDF, lit};
use sail_common_datafusion::fallibility::{
    FallibilityOverrides, LogicalColumnResolver, ScalarUdfFallibilityArgs,
    logical_expr_can_fail_with,
};
use sail_common_datafusion::session::time_zone::session_ansi_mode;
use sail_common_datafusion::udf::{
    PreserveTypeMetadataUdf, contains_sail_barrier_logical, maybe_preserve_top_level_type_metadata,
    sail_barrier_order_logical, strip_sail_barriers_logical, wrap_sail_barrier,
};
use sail_function::scalar::fallibility::{hof_can_fail_override, udf_can_fail_override};
use sail_python_udf::udf::pyspark_udf_can_fail;

fn is_trivial_true(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(ScalarValue::Boolean(Some(true)), _))
}

fn is_bool_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(ScalarValue::Boolean(None), _))
}

fn is_is_not_false_of(cond: &Expr, target: &Expr) -> bool {
    match cond {
        Expr::IsNotFalse(inner) => inner.as_ref() == target,
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::IsDistinctFrom,
            right,
        }) => {
            (left.as_ref() == target
                && matches!(
                    right.as_ref(),
                    Expr::Literal(ScalarValue::Boolean(Some(false)), _)
                ))
                || (right.as_ref() == target
                    && matches!(
                        left.as_ref(),
                        Expr::Literal(ScalarValue::Boolean(Some(false)), _)
                    ))
        }
        _ => false,
    }
}

fn is_is_not_true_of(cond: &Expr, target: &Expr) -> bool {
    match cond {
        Expr::IsNotTrue(inner) => inner.as_ref() == target,
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::IsDistinctFrom,
            right,
        }) => {
            (left.as_ref() == target
                && matches!(
                    right.as_ref(),
                    Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                ))
                || (right.as_ref() == target
                    && matches!(
                        left.as_ref(),
                        Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                    ))
        }
        _ => false,
    }
}

fn matches_negated_guard_3vl(when_expr: &Expr, guard: &Expr) -> bool {
    match when_expr {
        Expr::Not(inner) | Expr::IsFalse(inner) => inner.as_ref() == guard,
        Expr::IsNull(inner) => matches!(guard, Expr::IsNotNull(g) if g == inner),
        Expr::IsNotNull(inner) => matches!(guard, Expr::IsNull(g) if g == inner),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::IsNotDistinctFrom,
            right,
        }) => {
            (left.as_ref() == guard
                && matches!(
                    right.as_ref(),
                    Expr::Literal(ScalarValue::Boolean(Some(false)), _)
                ))
                || (right.as_ref() == guard
                    && matches!(
                        left.as_ref(),
                        Expr::Literal(ScalarValue::Boolean(Some(false)), _)
                    ))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => matches_negated_guard_3vl(left, guard) || matches_negated_guard_3vl(right, guard),
        Expr::Case(Case {
            expr: None,
            when_then_expr,
            else_expr: Some(else_e),
        }) if when_then_expr.len() == 1 => {
            let Some((w, t)) = when_then_expr.first() else {
                return false;
            };
            if matches!(
                t.as_ref(),
                Expr::Literal(ScalarValue::Boolean(Some(true)), _)
            ) {
                return matches_negated_guard_3vl(w, guard)
                    || matches_negated_guard_3vl(else_e, guard);
            }
            if let Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Or,
                right,
            }) = t.as_ref()
                && matches!(
                    else_e.as_ref(),
                    Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                )
                && is_is_not_true_of(w, left)
            {
                return matches_negated_guard_3vl(left, guard)
                    || matches_negated_guard_3vl(right, guard);
            }
            false
        }
        _ => false,
    }
}

fn unwrap_logical_certainly_null_expr(mut expr: &Expr) -> &Expr {
    loop {
        match expr {
            Expr::Not(e) | Expr::Negative(e) => expr = e.as_ref(),
            Expr::Cast(e) => expr = e.expr.as_ref(),
            _ => return expr,
        }
    }
}

fn combined_scalar_udf_override(
    udf: &ScalarUDF,
    args: &ScalarUdfFallibilityArgs<'_>,
) -> Option<bool> {
    pyspark_udf_can_fail(udf, args).or_else(|| udf_can_fail_override(udf, args))
}

fn fallibility_overrides() -> FallibilityOverrides {
    FallibilityOverrides {
        scalar_udf: Some(combined_scalar_udf_override),
        higher_order_udf: Some(hof_can_fail_override),
    }
}

fn expr_can_fail(
    expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> bool {
    logical_expr_can_fail_with(
        expr,
        schema,
        ansi_mode,
        fallibility_overrides(),
        col_resolver,
    )
}

fn find_child_projection(mut plan: &LogicalPlan) -> Option<&Projection> {
    loop {
        match plan {
            LogicalPlan::Projection(p) => return Some(p),
            LogicalPlan::SubqueryAlias(sa) => plan = sa.input.as_ref(),
            _ => return None,
        }
    }
}

fn resolve_col_from_projection<'a>(
    proj: &'a Projection,
    outer_schema: &DFSchema,
    col: &Column,
) -> Option<(&'a Expr, &'a DFSchema)> {
    let idx = outer_schema
        .index_of_column(col)
        .ok()
        .or_else(|| proj.schema.index_of_column_by_name(None, &col.name))?;
    let expr = proj.expr.get(idx)?;
    let unaliased = match expr {
        Expr::Alias(Alias { expr, .. }) => expr.as_ref(),
        other => other,
    };
    Some((unaliased, proj.input.schema().as_ref()))
}

/// Returns `true` when `plan` contains a row-filtering operator whose filtering effect must not
/// be overtaken by a parent `Filter`'s fallible predicate.
fn input_has_row_filter(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Filter(_) | LogicalPlan::Unnest(_) | LogicalPlan::Limit(_) => true,
        LogicalPlan::Join(j) => {
            j.filter.is_some()
                || matches!(
                    j.join_type,
                    JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::LeftMark
                        | JoinType::RightSemi
                        | JoinType::RightAnti
                        | JoinType::RightMark
                )
                || input_has_row_filter(&j.left)
                || input_has_row_filter(&j.right)
        }
        LogicalPlan::Projection(p) => input_has_row_filter(&p.input),
        LogicalPlan::SubqueryAlias(sa) => input_has_row_filter(&sa.input),
        LogicalPlan::Sort(s) => input_has_row_filter(&s.input),
        LogicalPlan::Repartition(r) => input_has_row_filter(&r.input),
        LogicalPlan::Window(w) => input_has_row_filter(&w.input),
        LogicalPlan::Aggregate(a) => input_has_row_filter(&a.input),
        LogicalPlan::Distinct(d) => match d {
            Distinct::All(input) => input_has_row_filter(input),
            Distinct::On(on) => input_has_row_filter(&on.input),
        },
        LogicalPlan::Extension(ext) => ext.node.inputs().into_iter().any(input_has_row_filter),
        LogicalPlan::Union(u) => u.inputs.iter().any(|i| input_has_row_filter(i)),
        _ => false,
    }
}

fn max_barrier_order(conjuncts: &[Expr]) -> u32 {
    conjuncts
        .iter()
        .filter_map(sail_barrier_order_logical)
        .max()
        .unwrap_or(0)
}

fn wrap_conjunct_list(
    conjuncts: Vec<Expr>,
    has_prior_guard: bool,
    schema: &DFSchema,
    ansi_mode: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
    next_order: &mut u32,
) -> (Vec<Expr>, bool) {
    let had_existing_barriers = max_barrier_order(&conjuncts) > 0;
    let mut seen_guard = has_prior_guard;
    let mut seen_barrier = false;
    let mut changed = false;
    let mut out = Vec::with_capacity(conjuncts.len());

    for conjunct in conjuncts {
        if sail_barrier_order_logical(&conjunct).is_some() {
            if !seen_barrier
                && !expr_can_fail(&conjunct, schema, ansi_mode, col_resolver)
                && let Ok(stripped) = strip_sail_barriers_logical(conjunct.clone())
                && stripped.transformed
            {
                changed = true;
                if !is_trivial_true(&stripped.data) {
                    seen_guard = true;
                }
                out.push(stripped.data);
                continue;
            }
            seen_guard = true;
            seen_barrier = true;
            out.push(conjunct);
            continue;
        }
        let (rewritten, inner_changed) =
            wrap_or_branches(conjunct, schema, ansi_mode, col_resolver, next_order);
        changed |= inner_changed;
        if contains_sail_barrier_logical(&rewritten) {
            seen_barrier = true;
        }

        let needs_barrier = !rewritten.contains_outer()
            && !contains_sail_barrier_logical(&rewritten)
            && !is_trivial_true(&rewritten)
            && ((!had_existing_barriers && seen_barrier)
                || (seen_guard && expr_can_fail(&rewritten, schema, ansi_mode, col_resolver)));

        let final_conjunct = if needs_barrier {
            let order = *next_order;
            *next_order = next_order.saturating_add(1);
            changed = true;
            seen_barrier = true;
            wrap_sail_barrier(rewritten, order)
        } else {
            rewritten
        };

        if !is_trivial_true(&final_conjunct) {
            seen_guard = true;
        }
        out.push(final_conjunct);
    }

    (out, changed)
}

fn wrap_or_branches(
    expr: Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
    next_order: &mut u32,
) -> (Expr, bool) {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => {
            let (l, lc) = wrap_or_branch_arm(*left, schema, ansi_mode, col_resolver, next_order);
            let (r, rc) = wrap_or_branch_arm(*right, schema, ansi_mode, col_resolver, next_order);
            (
                Expr::BinaryExpr(BinaryExpr::new(Box::new(l), Operator::Or, Box::new(r))),
                lc || rc,
            )
        }
        other => (other, false),
    }
}

fn wrap_or_branch_arm(
    expr: Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
    next_order: &mut u32,
) -> (Expr, bool) {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::Or, ..
        }) => wrap_or_branches(expr, schema, ansi_mode, col_resolver, next_order),
        Expr::BinaryExpr(BinaryExpr {
            op: Operator::And, ..
        }) => {
            let parts = split_conjunction_owned(expr);
            let (wrapped, changed) =
                wrap_conjunct_list(parts, false, schema, ansi_mode, col_resolver, next_order);
            match conjunction(wrapped) {
                Some(rebuilt) => (rebuilt, changed),
                None => (lit(true), changed),
            }
        }
        other => (other, false),
    }
}

fn plan_has_outer_reference(plan: &LogicalPlan) -> bool {
    plan.exists(|node| Ok(node.contains_outer_reference()))
        .unwrap_or(false)
}

/// Inserts [`SailBarrier`] around guarded fallible conjuncts in [`LogicalPlan::Filter`] and
/// [`LogicalPlan::Join`] (`filter`) on a single plan node.
pub(crate) fn insert_short_circuit_barriers_node(
    plan: LogicalPlan,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Filter(mut filter) => {
            if filter.predicate.contains_outer() || plan_has_outer_reference(&filter.input) {
                return Ok(Transformed::no(LogicalPlan::Filter(filter)));
            }
            let has_prior_guard = input_has_row_filter(&filter.input);
            let input_schema = Arc::clone(filter.input.schema());
            let child_proj = find_child_projection(&filter.input);
            let resolver_fn = |col: &Column| -> Option<(&Expr, &DFSchema)> {
                resolve_col_from_projection(child_proj?, input_schema.as_ref(), col)
            };
            let resolver: Option<LogicalColumnResolver<'_>> =
                child_proj.map(|_| &resolver_fn as LogicalColumnResolver<'_>);

            let parts = split_conjunction_owned(filter.predicate);
            let mut next_order = max_barrier_order(&parts).saturating_add(1);
            let (wrapped, changed) = wrap_conjunct_list(
                parts,
                has_prior_guard,
                input_schema.as_ref(),
                ansi_mode,
                resolver,
                &mut next_order,
            );
            let Some(new_pred) = conjunction(wrapped) else {
                return Ok(Transformed::no(LogicalPlan::Filter(Filter::try_new(
                    lit(true),
                    filter.input,
                )?)));
            };
            filter.predicate = new_pred;
            Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                changed,
            ))
        }
        LogicalPlan::Join(mut join) => {
            if join.filter.as_ref().is_some_and(Expr::contains_outer)
                || plan_has_outer_reference(&join.left)
                || plan_has_outer_reference(&join.right)
            {
                return Ok(Transformed::no(LogicalPlan::Join(join)));
            }
            let Some(on_filter) = join.filter.take() else {
                return Ok(Transformed::no(LogicalPlan::Join(join)));
            };
            let join_input_schema = merge_schema(&[join.left.as_ref(), join.right.as_ref()]);
            let parts = split_conjunction_owned(on_filter);
            let mut next_order = max_barrier_order(&parts).saturating_add(1);
            let (wrapped, changed) = wrap_conjunct_list(
                parts,
                false,
                &join_input_schema,
                ansi_mode,
                None,
                &mut next_order,
            );
            join.filter = conjunction(wrapped);
            Ok(Transformed::new_transformed(
                LogicalPlan::Join(join),
                changed,
            ))
        }
        other => Ok(Transformed::no(other)),
    }
}

fn prune_conjunction_barriers(
    expr: Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    resolver: Option<LogicalColumnResolver<'_>>,
) -> Result<Transformed<Expr>> {
    if !contains_sail_barrier_logical(&expr) {
        return Ok(Transformed::no(expr));
    }
    let parts = split_conjunction_owned(expr);
    let mut ordered: Vec<(u32, usize, Expr)> = parts
        .into_iter()
        .enumerate()
        .map(|(idx, p)| (sail_barrier_order_logical(&p).unwrap_or(0), idx, p))
        .collect();
    ordered.sort_by_key(|(order, idx, _)| (*order, *idx));
    let order_restored = ordered.iter().enumerate().any(|(i, (_, idx, _))| i != *idx);

    let mut seen_surviving_barrier = false;
    let mut changed = false;
    let mut out = Vec::with_capacity(ordered.len());
    for (_, _, part) in ordered {
        if seen_surviving_barrier {
            out.push(part);
            continue;
        }
        if sail_barrier_order_logical(&part).is_some() {
            if !expr_can_fail(&part, schema, ansi_mode, resolver) {
                let stripped = strip_sail_barriers_logical(part)?;
                changed |= stripped.transformed;
                out.push(stripped.data);
            } else {
                seen_surviving_barrier = true;
                out.push(part);
            }
        } else if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) = part
        {
            let l = prune_conjunction_barriers(*left, schema, ansi_mode, resolver)?;
            let r = prune_conjunction_barriers(*right, schema, ansi_mode, resolver)?;
            changed |= l.transformed || r.transformed;
            let rebuilt = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(l.data),
                Operator::Or,
                Box::new(r.data),
            ));
            if contains_sail_barrier_logical(&rebuilt) {
                seen_surviving_barrier = true;
            }
            out.push(rebuilt);
        } else {
            out.push(part);
        }
    }
    let rebuilt = conjunction(out).unwrap_or_else(|| lit(true));
    Ok(Transformed::new_transformed(
        rebuilt,
        changed || order_restored,
    ))
}

/// Unwraps any [`SailBarrier`] whose inner expression became infallible after constant folding
/// (e.g. `EventDate >= CAST('2013-07-01' AS DATE)` folded to `EventDate >= 15887`), while keeping
/// barriers on conjuncts that follow an earlier surviving fallible barrier.
pub(crate) fn prune_infallible_barriers_node(
    plan: LogicalPlan,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Filter(mut filter) => {
            if !contains_sail_barrier_logical(&filter.predicate) {
                return Ok(Transformed::no(LogicalPlan::Filter(filter)));
            }
            let input_schema = Arc::clone(filter.input.schema());
            let child_proj = find_child_projection(&filter.input);
            let resolver_fn = |col: &Column| -> Option<(&Expr, &DFSchema)> {
                resolve_col_from_projection(child_proj?, input_schema.as_ref(), col)
            };
            let resolver: Option<LogicalColumnResolver<'_>> =
                child_proj.map(|_| &resolver_fn as LogicalColumnResolver<'_>);
            let res = prune_conjunction_barriers(
                filter.predicate,
                input_schema.as_ref(),
                ansi_mode,
                resolver,
            )?;
            filter.predicate = res.data;
            Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                res.transformed,
            ))
        }
        LogicalPlan::Join(mut join) => {
            let Some(on_filter) = join.filter.take() else {
                return Ok(Transformed::no(LogicalPlan::Join(join)));
            };
            if !contains_sail_barrier_logical(&on_filter) {
                join.filter = Some(on_filter);
                return Ok(Transformed::no(LogicalPlan::Join(join)));
            }
            let join_input_schema = merge_schema(&[join.left.as_ref(), join.right.as_ref()]);
            let res = prune_conjunction_barriers(on_filter, &join_input_schema, ansi_mode, None)?;
            join.filter = Some(res.data);
            Ok(Transformed::new_transformed(
                LogicalPlan::Join(join),
                res.transformed,
            ))
        }
        other => Ok(Transformed::no(other)),
    }
}

/// Zero-fork wrapper around DataFusion's [`ExtractEquijoinPredicate`] that refreshes
/// [`SailBarrier`] wrappers on newly decorrelated `Filter` / `Join` predicates first.
#[derive(Debug, Default)]
pub(crate) struct ExtractEquijoinPredicateWithShortCircuit(ExtractEquijoinPredicate);

impl OptimizerRule for ExtractEquijoinPredicateWithShortCircuit {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let ansi_mode = session_ansi_mode(&config.options());
        insert_short_circuit_barriers_node(plan, ansi_mode)?
            .transform_data(|plan| self.0.rewrite(plan, config))
    }
}

fn is_barrier_boundary(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Join(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::Extension(_)
            | LogicalPlan::Limit(_)
    )
}

fn filter_chain_has_barrier(mut filter: &Filter) -> bool {
    loop {
        if contains_sail_barrier_logical(&filter.predicate) {
            return true;
        }
        match filter.input.as_ref() {
            LogicalPlan::Filter(child) => filter = child,
            _ => return false,
        }
    }
}

fn merge_consecutive_filters(mut filter: Filter) -> Result<Transformed<Filter>> {
    let mut merged = false;
    while let LogicalPlan::Filter(child_filter) = filter.input.as_ref() {
        let mut combined = split_conjunction_owned(child_filter.predicate.clone());
        for c in split_conjunction_owned(filter.predicate.clone()) {
            if !combined.contains(&c) {
                combined.push(c);
            }
        }
        let Some(new_pred) = conjunction(combined) else {
            break;
        };
        filter = Filter::try_new(new_pred, Arc::clone(&child_filter.input))?;
        merged = true;
    }
    Ok(Transformed::new_transformed(filter, merged))
}

fn is_preserved_outer_join_barrier(
    conjunct: &Expr,
    join: &datafusion_expr::logical_plan::Join,
) -> bool {
    let refs = conjunct.column_refs();
    if refs.is_empty() {
        return false;
    }
    let left_schema = join.left.schema();
    let right_schema = join.right.schema();
    let all_in_left = refs.iter().all(|c| left_schema.has_column(c));
    let all_in_right = refs.iter().all(|c| right_schema.has_column(c));
    match join.join_type {
        JoinType::Left => all_in_left && !all_in_right,
        JoinType::Right => all_in_right && !all_in_left,
        _ => false,
    }
}

fn is_cross_side_inner_join_barrier(
    conjunct: &Expr,
    join: &datafusion_expr::logical_plan::Join,
) -> bool {
    if join.join_type != JoinType::Inner {
        return false;
    }
    let refs = conjunct.column_refs();
    if refs.is_empty() {
        return false;
    }
    let left_schema = join.left.schema();
    let right_schema = join.right.schema();
    let all_in_left = refs.iter().all(|c| left_schema.has_column(c));
    let all_in_right = refs.iter().all(|c| right_schema.has_column(c));
    let any_left = refs.iter().any(|c| left_schema.has_column(c));
    let any_right = refs.iter().any(|c| right_schema.has_column(c));
    any_left
        && any_right
        && !all_in_left
        && !all_in_right
        && !conjunct
            .exists(|n| {
                Ok(matches!(
                    n,
                    Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_)
                ))
            })
            .unwrap_or(true)
}

fn partition_remaining_barriers_for_inner_join(
    barriers: Vec<Expr>,
    join: &datafusion_expr::logical_plan::Join,
) -> (Vec<Expr>, Vec<Expr>) {
    let mut into_join = Vec::new();
    let mut stay_above = Vec::new();
    for b in barriers {
        if stay_above.is_empty() && is_cross_side_inner_join_barrier(&b, join) {
            into_join.push(b);
        } else {
            stay_above.push(b);
        }
    }
    (into_join, stay_above)
}

fn attach_barriers_to_pushed_join(plan: LogicalPlan, barriers: Vec<Expr>) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Join(mut join) => {
            let mut combined = join
                .filter
                .take()
                .map_or_else(Vec::new, split_conjunction_owned);
            combined.extend(barriers);
            join.filter = conjunction(combined);
            Ok(LogicalPlan::Join(join))
        }
        LogicalPlan::Filter(mut outer_filter) => {
            outer_filter.input = Arc::new(attach_barriers_to_pushed_join(
                Arc::unwrap_or_clone(outer_filter.input),
                barriers,
            )?);
            Ok(LogicalPlan::Filter(outer_filter))
        }
        other => match conjunction(barriers) {
            Some(pred) => Ok(LogicalPlan::Filter(Filter::try_new(pred, Arc::new(other))?)),
            None => Ok(other),
        },
    }
}

/// Zero-fork wrapper around DataFusion's [`DataFusionPushDownFilter`] that pushes safe prefix
/// conjuncts freely while holding [`SailBarrier`] conjuncts at `Join`, `Aggregate`, `Unnest`,
/// `Extension`, and `Limit` boundaries.
#[derive(Debug, Default)]
pub(crate) struct PushDownFilterWithShortCircuit(DataFusionPushDownFilter);

impl OptimizerRule for PushDownFilterWithShortCircuit {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Filter(filter) => {
                if !filter_chain_has_barrier(&filter) {
                    return self.0.rewrite(LogicalPlan::Filter(filter), config);
                }
                let merged_res = merge_consecutive_filters(filter)?;
                let was_merged = merged_res.transformed;
                let filter = merged_res.data;

                if !contains_sail_barrier_logical(&filter.predicate)
                    || !is_barrier_boundary(&filter.input)
                {
                    let res = self.0.rewrite(LogicalPlan::Filter(filter), config)?;
                    return Ok(Transformed::new_transformed(
                        res.data,
                        was_merged || res.transformed,
                    ));
                }

                let child_join = match filter.input.as_ref() {
                    LogicalPlan::Join(j) => Some(j),
                    _ => None,
                };

                let mut movable = Vec::new();
                let mut barriers = Vec::new();
                let mut all_prior_on_preserved_side = true;
                for c in split_conjunction_owned(filter.predicate.clone()) {
                    let on_preserved_side =
                        child_join.is_some_and(|j| is_preserved_outer_join_barrier(&c, j));
                    if contains_sail_barrier_logical(&c)
                        && !(all_prior_on_preserved_side && on_preserved_side)
                    {
                        barriers.push(c);
                        all_prior_on_preserved_side = false;
                    } else {
                        if !on_preserved_side && !is_trivial_true(&c) {
                            all_prior_on_preserved_side = false;
                        }
                        movable.push(c);
                    }
                }
                if movable.is_empty() {
                    if let LogicalPlan::Join(ref join) = *filter.input
                        && join.join_type == JoinType::Inner
                    {
                        let (into_join, stay_above) =
                            partition_remaining_barriers_for_inner_join(barriers, join);
                        if !into_join.is_empty() {
                            let updated_join =
                                attach_barriers_to_pushed_join((*filter.input).clone(), into_join)?;
                            let out = match conjunction(stay_above) {
                                Some(pred) => LogicalPlan::Filter(Filter::try_new(
                                    pred,
                                    Arc::new(updated_join),
                                )?),
                                None => updated_join,
                            };
                            return Ok(Transformed::yes(out));
                        }
                    }
                    return Ok(Transformed::new_transformed(
                        LogicalPlan::Filter(filter),
                        was_merged,
                    ));
                }
                let Some(movable_pred) = conjunction(movable) else {
                    return Ok(Transformed::new_transformed(
                        LogicalPlan::Filter(filter),
                        was_merged,
                    ));
                };
                let temp =
                    LogicalPlan::Filter(Filter::try_new(movable_pred, Arc::clone(&filter.input))?);
                let pushed = self.0.rewrite(temp, config)?;
                if !pushed.transformed {
                    return Ok(Transformed::new_transformed(
                        LogicalPlan::Filter(filter),
                        was_merged,
                    ));
                }

                let rebuilt = match pushed.data {
                    LogicalPlan::Filter(mut remaining) => {
                        let mut combined = split_conjunction_owned(remaining.predicate.clone());
                        combined.extend(barriers);
                        if let Some(pred) = conjunction(combined) {
                            remaining.predicate = pred;
                        }
                        LogicalPlan::Filter(remaining)
                    }
                    LogicalPlan::Join(pushed_join) if pushed_join.join_type == JoinType::Inner => {
                        let (into_join, stay_above) =
                            partition_remaining_barriers_for_inner_join(barriers, &pushed_join);
                        let updated_join = if into_join.is_empty() {
                            LogicalPlan::Join(pushed_join)
                        } else {
                            attach_barriers_to_pushed_join(
                                LogicalPlan::Join(pushed_join),
                                into_join,
                            )?
                        };
                        match conjunction(stay_above) {
                            Some(pred) => {
                                LogicalPlan::Filter(Filter::try_new(pred, Arc::new(updated_join))?)
                            }
                            None => updated_join,
                        }
                    }
                    other => match conjunction(barriers) {
                        Some(pred) => LogicalPlan::Filter(Filter::try_new(pred, Arc::new(other))?),
                        None => other,
                    },
                };
                Ok(Transformed::yes(rebuilt))
            }
            LogicalPlan::Join(mut join)
                if join
                    .filter
                    .as_ref()
                    .is_some_and(contains_sail_barrier_logical) =>
            {
                let orig_filter = join.filter.take();
                let mut movable = Vec::new();
                let mut barriers = Vec::new();
                if let Some(ref f) = orig_filter {
                    for c in split_conjunction_owned(f.clone()) {
                        if contains_sail_barrier_logical(&c) {
                            barriers.push(c);
                        } else {
                            movable.push(c);
                        }
                    }
                }
                if movable.is_empty() {
                    join.filter = orig_filter;
                    return Ok(Transformed::no(LogicalPlan::Join(join)));
                }
                join.filter = conjunction(movable);
                let pushed = self.0.rewrite(LogicalPlan::Join(join), config)?;
                if !pushed.transformed {
                    let restored = attach_barriers_to_pushed_join(pushed.data, barriers)?;
                    return Ok(Transformed::no(restored));
                }
                let rebuilt = attach_barriers_to_pushed_join(pushed.data, barriers)?;
                Ok(Transformed::yes(rebuilt))
            }
            other => self.0.rewrite(other, config),
        }
    }
}

// ============================================================================
// Post-Optimizer 3VL `Expr::Case` Lowering for Value Expressions
// (`Projection`, `Window`, `Aggregate`, `Sort`)
// ============================================================================

fn expr_needs_short_circuit_rhs(
    rhs: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> bool {
    expr_can_fail(rhs, schema, ansi_mode, col_resolver) || (include_volatile && rhs.is_volatile())
}

fn negate_logical_guard_for_and_3vl(g: &Expr, schema: &DFSchema) -> Expr {
    if g.nullable(schema).unwrap_or(true) {
        Expr::IsFalse(Box::new(g.clone()))
    } else {
        Expr::Not(Box::new(g.clone()))
    }
}

fn build_logical_3vl_short_circuit(
    left: Expr,
    op: Operator,
    right: Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> Expr {
    let g_nullable = left.nullable(schema).unwrap_or(true);
    if !g_nullable {
        let rhs_nullable = right.nullable(schema).unwrap_or(true);
        return match op {
            Operator::Or => {
                let fast = Expr::Case(Case {
                    expr: None,
                    when_then_expr: vec![(Box::new(left.clone()), Box::new(lit(true)))],
                    else_expr: Some(Box::new(right.clone())),
                });
                if rhs_nullable && !fast.nullable(schema).unwrap_or(true) {
                    Expr::Case(Case {
                        expr: Some(Box::new(left)),
                        when_then_expr: vec![(Box::new(lit(true)), Box::new(lit(true)))],
                        else_expr: Some(Box::new(right)),
                    })
                } else {
                    fast
                }
            }
            _ => {
                let fast = Expr::Case(Case {
                    expr: None,
                    when_then_expr: vec![(Box::new(left.clone()), Box::new(right.clone()))],
                    else_expr: Some(Box::new(lit(false))),
                });
                if rhs_nullable && !fast.nullable(schema).unwrap_or(true) {
                    Expr::Case(Case {
                        expr: Some(Box::new(left)),
                        when_then_expr: vec![(Box::new(lit(true)), Box::new(right))],
                        else_expr: Some(Box::new(lit(false))),
                    })
                } else {
                    fast
                }
            }
        };
    }

    let g_must_eval_once =
        left.is_volatile() || expr_can_fail(&left, schema, ansi_mode, col_resolver);
    if !g_must_eval_once {
        match op {
            Operator::And => Expr::Case(Case {
                expr: None,
                when_then_expr: vec![(
                    Box::new(Expr::IsNotFalse(Box::new(left.clone()))),
                    Box::new(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left),
                        Operator::And,
                        Box::new(right),
                    ))),
                )],
                else_expr: Some(Box::new(lit(false))),
            }),
            _ => Expr::Case(Case {
                expr: None,
                when_then_expr: vec![(
                    Box::new(Expr::IsNotTrue(Box::new(left.clone()))),
                    Box::new(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left),
                        Operator::Or,
                        Box::new(right),
                    ))),
                )],
                else_expr: Some(Box::new(lit(true))),
            }),
        }
    } else {
        let bool_null = Expr::Literal(ScalarValue::Boolean(None), None);
        match op {
            Operator::And => Expr::Case(Case {
                expr: Some(Box::new(left)),
                when_then_expr: vec![
                    (Box::new(lit(false)), Box::new(lit(false))),
                    (Box::new(lit(true)), Box::new(right.clone())),
                ],
                else_expr: Some(Box::new(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(bool_null),
                    Operator::And,
                    Box::new(right),
                )))),
            }),
            _ => Expr::Case(Case {
                expr: Some(Box::new(left)),
                when_then_expr: vec![
                    (Box::new(lit(true)), Box::new(lit(true))),
                    (Box::new(lit(false)), Box::new(right.clone())),
                ],
                else_expr: Some(Box::new(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(bool_null),
                    Operator::Or,
                    Box::new(right),
                )))),
            }),
        }
    }
}

fn lower_logical_case_preserving_non_nullable(
    case: Case,
    schema: &DFSchema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> Result<(Expr, bool)> {
    // Idempotence check for already-lowered Subcase 2A `CASE WHEN g IS NOT FALSE THEN g AND rhs ELSE false END`
    // and `CASE WHEN g IS NOT TRUE THEN g OR rhs ELSE true END`.
    if case.expr.is_none()
        && case.when_then_expr.len() == 1
        && let Some((w, t)) = case.when_then_expr.first()
        && let Some(else_e) = case.else_expr.as_ref()
        && let Expr::BinaryExpr(BinaryExpr { left, op, right }) = t.as_ref()
        && ((*op == Operator::And
            && matches!(
                else_e.as_ref(),
                Expr::Literal(ScalarValue::Boolean(Some(false)), _)
            )
            && is_is_not_false_of(w, left))
            || (*op == Operator::Or
                && matches!(
                    else_e.as_ref(),
                    Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                )
                && is_is_not_true_of(w, left)))
    {
        let lg = lower_logical_expr_3vl(
            left.as_ref().clone(),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        let lr = lower_logical_expr_3vl(
            right.as_ref().clone(),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        if !lg.transformed && !lr.transformed {
            return Ok((Expr::Case(case), false));
        }
        let new_w = if *op == Operator::And {
            Expr::IsNotFalse(Box::new(lg.data.clone()))
        } else {
            Expr::IsNotTrue(Box::new(lg.data.clone()))
        };
        return Ok((
            Expr::Case(Case {
                expr: None,
                when_then_expr: vec![(
                    Box::new(new_w),
                    Box::new(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(lg.data),
                        *op,
                        Box::new(lr.data),
                    ))),
                )],
                else_expr: case.else_expr,
            }),
            true,
        ));
    }

    let orig_case_expr = Expr::Case(case.clone());
    let orig_nullable = orig_case_expr.nullable(schema).unwrap_or(true);

    if case.expr.is_some() || orig_nullable {
        let mut changed = false;
        let base = match case.expr {
            Some(b) => {
                let lb =
                    lower_logical_expr_3vl(*b, schema, ansi_mode, include_volatile, col_resolver)?;
                changed |= lb.transformed;
                Some(Box::new(lb.data))
            }
            None => None,
        };
        let mut wt = Vec::with_capacity(case.when_then_expr.len());
        for (w, t) in case.when_then_expr {
            let lw = lower_logical_expr_3vl(*w, schema, ansi_mode, include_volatile, col_resolver)?;
            let lt = lower_logical_expr_3vl(*t, schema, ansi_mode, include_volatile, col_resolver)?;
            changed |= lw.transformed || lt.transformed;
            wt.push((Box::new(lw.data), Box::new(lt.data)));
        }
        let else_e = match case.else_expr {
            Some(e) => {
                let le =
                    lower_logical_expr_3vl(*e, schema, ansi_mode, include_volatile, col_resolver)?;
                changed |= le.transformed;
                Some(Box::new(le.data))
            }
            None => None,
        };
        return Ok((
            Expr::Case(Case {
                expr: base,
                when_then_expr: wt,
                else_expr: else_e,
            }),
            changed,
        ));
    }

    // `case.expr.is_none() && !orig_nullable`: preserve flat `And` on branches with nullable
    // `then` by splicing early guard negation branches returning the proven-non-nullable remainder.
    let lowered_else = match case.else_expr {
        Some(e) => {
            let le = lower_logical_expr_3vl(*e, schema, ansi_mode, include_volatile, col_resolver)?;
            (Some(Box::new(le.data)), le.transformed)
        }
        None => (None, false),
    };
    let mut changed = lowered_else.1;
    let mut acc_branches: Vec<(Box<Expr>, Box<Expr>)> = Vec::new();
    let cur_else = lowered_else.0;

    let branches_vec = case.when_then_expr;
    for idx in (0..branches_vec.len()).rev() {
        let Some((w_ref, t_ref)) = branches_vec.get(idx) else {
            continue;
        };
        let w = w_ref.as_ref().clone();
        let t = t_ref.as_ref().clone();
        let lt = lower_logical_expr_3vl(t, schema, ansi_mode, include_volatile, col_resolver)?;
        changed |= lt.transformed;
        let t_nullable = lt.data.nullable(schema).unwrap_or(true);

        if t_nullable
            && matches!(
                &w,
                Expr::BinaryExpr(BinaryExpr {
                    op: Operator::And,
                    ..
                })
            )
        {
            let parts = split_conjunction_owned(w.clone());
            let mut lowered_parts = Vec::with_capacity(parts.len());
            for p in parts {
                let lp =
                    lower_logical_expr_3vl(p, schema, ansi_mode, include_volatile, col_resolver)?;
                changed |= lp.transformed;
                lowered_parts.push(lp.data);
            }
            let last_sc = lowered_parts
                .iter()
                .enumerate()
                .skip(1)
                .rev()
                .find_map(|(i, p)| {
                    expr_needs_short_circuit_rhs(
                        p,
                        schema,
                        ansi_mode,
                        include_volatile,
                        col_resolver,
                    )
                    .then_some(i)
                });

            if let (Some(last_sc), Some(else_box)) = (last_sc, cur_else.as_ref()) {
                let rest_expr: Expr = if acc_branches.is_empty() {
                    else_box.as_ref().clone()
                } else {
                    let mut rev_rest = acc_branches.clone();
                    rev_rest.reverse();
                    Expr::Case(Case {
                        expr: None,
                        when_then_expr: rev_rest,
                        else_expr: Some(else_box.clone()),
                    })
                };

                // Skip guards that were already spliced immediately before `idx` in an earlier pass.
                let already_guarded = |guard: &Expr| -> bool {
                    branches_vec
                        .get(..idx)
                        .into_iter()
                        .flatten()
                        .any(|(pw, pt)| {
                            matches_negated_guard_3vl(pw, guard) && pt.as_ref() == &rest_expr
                        })
                };
                let missing_guards: Vec<&Expr> = lowered_parts
                    .iter()
                    .take(last_sc)
                    .filter(|g| !already_guarded(g))
                    .collect();

                if let Some(flat_and) = conjunction(lowered_parts.clone()) {
                    acc_branches.push((Box::new(flat_and), Box::new(lt.data)));
                    if let Some(neg_disj) = missing_guards
                        .into_iter()
                        .rev()
                        .map(|guard| negate_logical_guard_for_and_3vl(guard, schema))
                        .reduce(|right, left| {
                            Expr::BinaryExpr(BinaryExpr::new(
                                Box::new(left),
                                Operator::Or,
                                Box::new(right),
                            ))
                        })
                    {
                        let lowered_guard = lower_logical_expr_3vl(
                            neg_disj,
                            schema,
                            ansi_mode,
                            include_volatile,
                            col_resolver,
                        )?;
                        acc_branches.push((Box::new(lowered_guard.data), Box::new(rest_expr)));
                        changed = true;
                    }
                    continue;
                }
            }
            if let Some(rebuilt_w) = conjunction(lowered_parts) {
                acc_branches.push((Box::new(rebuilt_w), Box::new(lt.data)));
                continue;
            }
        }

        let mut lw = lower_logical_expr_3vl(w, schema, ansi_mode, include_volatile, col_resolver)?;
        changed |= lw.transformed;
        if t_nullable
            && lw.transformed
            && let Some(ref else_box) = cur_else
        {
            let probe = Expr::Case(Case {
                expr: None,
                when_then_expr: vec![(Box::new(lw.data.clone()), Box::new(lt.data.clone()))],
                else_expr: Some(else_box.clone()),
            });
            if probe.nullable(schema).unwrap_or(true) {
                let c_null = unwrap_logical_certainly_null_expr(&lt.data);
                if !expr_can_fail(c_null, schema, ansi_mode, col_resolver) && !c_null.is_volatile()
                {
                    lw.data = Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(lw.data),
                        Operator::And,
                        Box::new(Expr::IsNotNull(Box::new(c_null.clone()))),
                    ));
                }
            }
        }
        acc_branches.push((Box::new(lw.data), Box::new(lt.data)));
    }

    acc_branches.reverse();
    Ok((
        Expr::Case(Case {
            expr: None,
            when_then_expr: acc_branches,
            else_expr: cur_else,
        }),
        changed,
    ))
}

pub(crate) fn mask_filtered_window_arg(
    arg: Expr,
    filter_expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
) -> Result<Transformed<Expr>> {
    mask_filtered_arg_if_needed(arg, filter_expr, schema, ansi_mode, true, None)
}

fn mask_filtered_arg_if_needed(
    arg: Expr,
    filter_expr: &Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> Result<Transformed<Expr>> {
    let peeled = match &arg {
        Expr::ScalarFunction(sf)
            if sf.func.inner().is::<PreserveTypeMetadataUdf>() && sf.args.len() == 1 =>
        {
            sf.args.first().unwrap_or(&arg)
        }
        other => other,
    };
    if let Expr::Case(Case {
        expr: None,
        when_then_expr,
        else_expr,
    }) = peeled
        && when_then_expr.len() == 1
        && when_then_expr
            .first()
            .is_some_and(|(w, _)| w.as_ref() == filter_expr)
        && else_expr
            .as_ref()
            .is_none_or(|e| matches!(e.as_ref(), Expr::Literal(sv, _) if sv.is_null()))
    {
        return Ok(Transformed::no(arg));
    }
    if !expr_needs_short_circuit_rhs(&arg, schema, ansi_mode, include_volatile, col_resolver) {
        return Ok(Transformed::no(arg));
    }
    let (_, arg_field) = arg.to_field(schema)?;
    let case_expr = Expr::Case(Case {
        expr: None,
        when_then_expr: vec![(Box::new(filter_expr.clone()), Box::new(arg))],
        else_expr: None,
    });
    let preserved = maybe_preserve_top_level_type_metadata(
        case_expr,
        std::slice::from_ref(&arg_field),
        arg_field.data_type(),
    )?;
    Ok(Transformed::yes(preserved))
}

fn lower_logical_expr_3vl(
    expr: Expr,
    schema: &DFSchema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<LogicalColumnResolver<'_>>,
) -> Result<Transformed<Expr>> {
    let stripped = strip_sail_barriers_logical(expr)?;
    let mut was_stripped = stripped.transformed;
    let expr = stripped.data;

    match expr {
        Expr::Alias(mut alias) => {
            let inner = lower_logical_expr_3vl(
                *alias.expr,
                schema,
                ansi_mode,
                include_volatile,
                col_resolver,
            )?;
            alias.expr = Box::new(inner.data);
            Ok(Transformed::new_transformed(
                Expr::Alias(alias),
                was_stripped || inner.transformed,
            ))
        }
        Expr::Case(case) => {
            let (lowered, changed) = lower_logical_case_preserving_non_nullable(
                case,
                schema,
                ansi_mode,
                include_volatile,
                col_resolver,
            )?;
            Ok(Transformed::new_transformed(
                lowered,
                was_stripped || changed,
            ))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(op, Operator::And | Operator::Or) =>
        {
            let ll =
                lower_logical_expr_3vl(*left, schema, ansi_mode, include_volatile, col_resolver)?;
            let lr =
                lower_logical_expr_3vl(*right, schema, ansi_mode, include_volatile, col_resolver)?;
            was_stripped |= ll.transformed || lr.transformed;

            if !is_bool_null_literal(&ll.data)
                && expr_needs_short_circuit_rhs(
                    &lr.data,
                    schema,
                    ansi_mode,
                    include_volatile,
                    col_resolver,
                )
            {
                let sc = build_logical_3vl_short_circuit(
                    ll.data,
                    op,
                    lr.data,
                    schema,
                    ansi_mode,
                    col_resolver,
                );
                Ok(Transformed::yes(sc))
            } else {
                Ok(Transformed::new_transformed(
                    Expr::BinaryExpr(BinaryExpr::new(Box::new(ll.data), op, Box::new(lr.data))),
                    was_stripped,
                ))
            }
        }
        Expr::WindowFunction(mut wf) => {
            let WindowFunction { fun, params } = wf.as_mut();
            let mut changed = false;
            let lowered_filter = match params.filter.take() {
                Some(filter_box) => {
                    let lf =
                        lower_logical_expr_3vl(*filter_box, schema, ansi_mode, true, col_resolver)?;
                    changed |= lf.transformed;
                    Some(lf.data)
                }
                None => None,
            };

            let mut lowered_args = params
                .args
                .drain(..)
                .map(|a| {
                    let la = lower_logical_expr_3vl(a, schema, ansi_mode, true, col_resolver)?;
                    changed |= la.transformed;
                    Ok(la.data)
                })
                .collect::<Result<Vec<_>>>()?;

            if let Some(ref lf) = lowered_filter {
                lowered_args = lowered_args
                    .into_iter()
                    .map(|a| {
                        let masked = mask_filtered_arg_if_needed(
                            a,
                            lf,
                            schema,
                            ansi_mode,
                            true,
                            col_resolver,
                        )?;
                        changed |= masked.transformed;
                        Ok(masked.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
            } else if let datafusion_expr::WindowFunctionDefinition::WindowUDF(udwf) = fun
                && let Some(tr) = udwf
                    .inner()
                    .downcast_ref::<sail_function::window::SparkTemporalRangeUdwf>()
                && tr.config().has_filter
                && let Some(packed_filter) = lowered_args.last().cloned()
            {
                let inner_count = tr.config().inner_arg_count;
                for arg in lowered_args.iter_mut().take(inner_count) {
                    let taken = std::mem::replace(arg, Expr::Literal(ScalarValue::Null, None));
                    let masked = mask_filtered_arg_if_needed(
                        taken,
                        &packed_filter,
                        schema,
                        ansi_mode,
                        true,
                        col_resolver,
                    )?;
                    changed |= masked.transformed;
                    *arg = masked.data;
                }
            }
            params.args = lowered_args;
            params.filter = lowered_filter.map(Box::new);

            params.partition_by = params
                .partition_by
                .drain(..)
                .map(|p| {
                    let lp = lower_logical_expr_3vl(p, schema, ansi_mode, true, col_resolver)?;
                    changed |= lp.transformed;
                    Ok(lp.data)
                })
                .collect::<Result<Vec<_>>>()?;
            params.order_by = params
                .order_by
                .drain(..)
                .map(|mut s| {
                    let ls = lower_logical_expr_3vl(s.expr, schema, ansi_mode, true, col_resolver)?;
                    changed |= ls.transformed;
                    s.expr = ls.data;
                    Ok(s)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Transformed::new_transformed(
                Expr::WindowFunction(wf),
                was_stripped || changed,
            ))
        }
        Expr::AggregateFunction(mut af) => {
            let AggregateFunction { func: _, params } = &mut af;
            let mut changed = false;
            let lowered_filter = match params.filter.take() {
                Some(filter_box) => {
                    let lf = lower_logical_expr_3vl(
                        *filter_box,
                        schema,
                        ansi_mode,
                        include_volatile,
                        col_resolver,
                    )?;
                    changed |= lf.transformed;
                    Some(lf.data)
                }
                None => None,
            };
            let mut lowered_args = params
                .args
                .drain(..)
                .map(|a| {
                    let la = lower_logical_expr_3vl(
                        a,
                        schema,
                        ansi_mode,
                        include_volatile,
                        col_resolver,
                    )?;
                    changed |= la.transformed;
                    Ok(la.data)
                })
                .collect::<Result<Vec<_>>>()?;
            if let Some(ref lf) = lowered_filter {
                lowered_args = lowered_args
                    .into_iter()
                    .map(|a| {
                        let masked = mask_filtered_arg_if_needed(
                            a,
                            lf,
                            schema,
                            ansi_mode,
                            include_volatile,
                            col_resolver,
                        )?;
                        changed |= masked.transformed;
                        Ok(masked.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
            }
            params.args = lowered_args;
            params.filter = lowered_filter.map(Box::new);
            params.order_by = params
                .order_by
                .drain(..)
                .map(|mut s| {
                    let ls = lower_logical_expr_3vl(
                        s.expr,
                        schema,
                        ansi_mode,
                        include_volatile,
                        col_resolver,
                    )?;
                    changed |= ls.transformed;
                    s.expr = ls.data;
                    Ok(s)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Transformed::new_transformed(
                Expr::AggregateFunction(af),
                was_stripped || changed,
            ))
        }
        Expr::ScalarSubquery(mut sq) => {
            let sub = lower_post_optimizer_value_short_circuits(
                Arc::unwrap_or_clone(sq.subquery),
                ansi_mode,
            )?;
            sq.subquery = Arc::new(sub.data);
            Ok(Transformed::new_transformed(
                Expr::ScalarSubquery(sq),
                was_stripped || sub.transformed,
            ))
        }
        other => {
            let mapped = other.map_children(|child| {
                lower_logical_expr_3vl(child, schema, ansi_mode, include_volatile, col_resolver)
            })?;
            Ok(Transformed::new_transformed(
                mapped.data,
                was_stripped || mapped.transformed,
            ))
        }
    }
}

/// Lowers compound `AND`/`OR` value expressions in `Projection`, `Window`, `Aggregate`, and `Sort`
/// nodes to Spark 3-valued-logic (`SPARK-60315`) `Expr::Case` expressions after logical pushdown
/// has completed, while leaving top-level `Filter` / `Join` conjunctions intact for physical
/// `FilterPushdown`.
pub(crate) fn lower_post_optimizer_value_short_circuits(
    plan: LogicalPlan,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    plan.transform_up(|node| match node {
        LogicalPlan::Projection(proj) => {
            let input_schema = Arc::clone(proj.input.schema());
            let child_proj = find_child_projection(&proj.input);
            let resolver_fn = |col: &Column| -> Option<(&Expr, &DFSchema)> {
                resolve_col_from_projection(child_proj?, input_schema.as_ref(), col)
            };
            let resolver: Option<LogicalColumnResolver<'_>> =
                child_proj.map(|_| &resolver_fn as LogicalColumnResolver<'_>);

            let names = NamePreserver::new_for_projection();
            let mut changed = false;
            let new_exprs = proj
                .expr
                .into_iter()
                .map(|e| {
                    let saved = names.save(&e);
                    let res = lower_logical_expr_3vl(
                        e,
                        input_schema.as_ref(),
                        ansi_mode,
                        true,
                        resolver,
                    )?;
                    changed |= res.transformed;
                    Ok(saved.restore(res.data))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Transformed::new_transformed(
                LogicalPlan::Projection(Projection::try_new_with_schema(
                    new_exprs,
                    proj.input,
                    proj.schema,
                )?),
                changed,
            ))
        }
        LogicalPlan::Window(win) => {
            let input_schema = Arc::clone(win.input.schema());
            let names = NamePreserver::new_for_projection();
            let mut changed = false;
            let new_exprs = win
                .window_expr
                .into_iter()
                .map(|e| {
                    let saved = names.save(&e);
                    let res =
                        lower_logical_expr_3vl(e, input_schema.as_ref(), ansi_mode, true, None)?;
                    changed |= res.transformed;
                    Ok(saved.restore(res.data))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Transformed::new_transformed(
                LogicalPlan::Window(Window {
                    input: win.input,
                    window_expr: new_exprs,
                    schema: win.schema,
                }),
                changed,
            ))
        }
        LogicalPlan::Aggregate(agg) => {
            let input_schema = Arc::clone(agg.input.schema());
            let names = NamePreserver::new_for_projection();
            let mut changed = false;
            let rewrite_one = |e: Expr, changed: &mut bool| -> Result<Expr> {
                let saved = names.save(&e);
                let res = if matches!(e, Expr::GroupingSet(_)) {
                    e.map_children(|c| {
                        lower_logical_expr_3vl(c, input_schema.as_ref(), ansi_mode, true, None)
                    })?
                } else {
                    lower_logical_expr_3vl(e, input_schema.as_ref(), ansi_mode, true, None)?
                };
                *changed |= res.transformed;
                Ok(saved.restore(res.data))
            };
            let group_expr = agg
                .group_expr
                .into_iter()
                .map(|e| rewrite_one(e, &mut changed))
                .collect::<Result<Vec<_>>>()?;
            let aggr_expr = agg
                .aggr_expr
                .into_iter()
                .map(|e| rewrite_one(e, &mut changed))
                .collect::<Result<Vec<_>>>()?;
            Ok(Transformed::new_transformed(
                LogicalPlan::Aggregate(Aggregate::try_new_with_schema(
                    agg.input, group_expr, aggr_expr, agg.schema,
                )?),
                changed,
            ))
        }
        LogicalPlan::Sort(mut sort) => {
            let input_schema = Arc::clone(sort.input.schema());
            let mut changed = false;
            sort.expr = sort
                .expr
                .into_iter()
                .map(
                    |Sort {
                         expr,
                         asc,
                         nulls_first,
                     }| {
                        let res = lower_logical_expr_3vl(
                            expr,
                            input_schema.as_ref(),
                            ansi_mode,
                            true,
                            None,
                        )?;
                        changed |= res.transformed;
                        Ok(Sort {
                            expr: res.data,
                            asc,
                            nulls_first,
                        })
                    },
                )
                .collect::<Result<Vec<_>>>()?;
            Ok(Transformed::new_transformed(
                LogicalPlan::Sort(LogicalSort {
                    expr: sort.expr,
                    input: sort.input,
                    fetch: sort.fetch,
                }),
                changed,
            ))
        }
        other => {
            let mut subq_changed = false;
            let mapped = other.map_expressions(|e| {
                if !e.exists(|n| Ok(matches!(n, Expr::ScalarSubquery(_))))? {
                    return Ok(Transformed::no(e));
                }
                e.transform_up(|n| match n {
                    Expr::ScalarSubquery(mut sq) => {
                        let sub = lower_post_optimizer_value_short_circuits(
                            Arc::unwrap_or_clone(sq.subquery),
                            ansi_mode,
                        )?;
                        subq_changed |= sub.transformed;
                        sq.subquery = Arc::new(sub.data);
                        Ok(Transformed::new_transformed(
                            Expr::ScalarSubquery(sq),
                            sub.transformed,
                        ))
                    }
                    other_e => Ok(Transformed::no(other_e)),
                })
            })?;
            Ok(Transformed::new_transformed(
                mapped.data,
                subq_changed || mapped.transformed,
            ))
        }
    })
}
