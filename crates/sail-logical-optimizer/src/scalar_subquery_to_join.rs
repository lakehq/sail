// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/scalar_subquery_to_join.rs

//! [`ScalarSubqueryToJoin`] rewriting scalar subquery filters and projections to `JOIN`s

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::optimizer::decorrelate::{PullUpCorrelatedExpr, UN_MATCHED_ROW_INDICATOR};
use datafusion::optimizer::utils::evaluates_to_null;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue, plan_err};
use datafusion_expr::expr::{Alias, Exists, InSubquery, SetComparison};
use datafusion_expr::expr_rewriter::{
    NamePreserver, create_col_from_scalar_expr, replace_col, strip_outer_reference,
};
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, Extension, Filter, Join, JoinType, Limit, Projection, Repartition, Sort,
    SubqueryAlias, Union, Window, check_subquery_expr,
};
use datafusion_expr::utils::{conjunction, find_out_reference_exprs, split_conjunction};
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarUDF, lit, not, when,
};
use sail_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use sail_logical_plan::monotonic_id::MonotonicIdNode;
use sail_logical_plan::repartition::ExplicitRepartitionNode;
use sail_logical_plan::seeded_random::SeededRandomNode;
use sail_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};
use sail_logical_plan::spark_partition_id::SparkPartitionIdNode;
use sail_logical_plan::tail::TailNode;

use crate::decorrelate_lateral_join::DecorrelateLateralJoin;
use crate::float_decimal_keys::restore_cast_keys;
use crate::push_down_filter::{aggregate_pushable_targets, push_down_scope_filters};
use crate::scalar_subquery_domain::{
    expr_has_unreproducible_volatile, expr_has_unreproducible_volatile_in_seeded,
    has_unreproducible_volatile_expression,
};
use crate::scalar_subquery_keys::{
    SubqueryKind, apply_row_guarded_scalar_subquery, collect_plan_schema_names,
    collect_schema_names, expr_contains_any_subquery, expr_contains_correlated_subquery,
    extract_lateral_subquery_ref, has_grouping_set, holds_scope_outer_reference, next_unique_name,
    normalize_keys, normalize_lateral_subquery, plan_has_scope_aggregate,
    prepare_row_guarded_scalar_subquery, reserve_key_names, scalar_subquery_guarantees_single_row,
    scope_out_ref_exprs, strip_aliases,
};
use crate::type_coercion::TypeCoercionRewriter;

/// Optimizer rule that rewrites scalar subquery filters to joins and places an
/// additional projection on top of the filter to preserve the original schema.
///
/// When [`datafusion_common::config::OptimizerOptions::enable_physical_uncorrelated_scalar_subquery`] is
/// true (the default), only *correlated* scalar subqueries are rewritten here;
/// uncorrelated ones are left for physical execution via `ScalarSubqueryExec`.
/// When the option is false, all scalar subqueries — correlated and
/// uncorrelated — are rewritten to left joins by this rule.
#[derive(Default, Debug)]
pub struct ScalarSubqueryToJoin {}

impl ScalarSubqueryToJoin {
    pub fn new() -> Self {
        Self::default()
    }

    fn rewrite_plan(
        &self,
        plan: LogicalPlan,
        domain_guards: &[Expr],
        config: &dyn OptimizerConfig,
        physical_uncorrelated: bool,
        scope_filters_pushed: bool,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut changed = false;
        let (plan, scope_filters_pushed) = if !scope_filters_pushed {
            if !holds_scope_outer_reference(&plan)
                && scope_has_nested_subquery_host_to_restrict(&plan, physical_uncorrelated)
            {
                let pushed = push_down_scope_filters(plan, config, physical_uncorrelated)?;
                changed |= pushed.transformed;
                (pushed.data, true)
            } else {
                (plan, true)
            }
        } else {
            (plan, true)
        };
        let step1 = self.rewrite_node(plan, domain_guards, config, physical_uncorrelated)?;
        changed |= step1.transformed;
        let step2 =
            self.rewrite_remaining_expr_subqueries(step1.data, config, physical_uncorrelated)?;
        changed |= step2.transformed;
        let child_filters_pushed = scope_filters_pushed && !step1.transformed;
        let child_guards = child_domain_guards_for_plan(&step2.data, domain_guards)?;
        let mut child_idx = 0usize;
        let mut child_schema_changed = false;
        let step3 = step2.data.map_children(|child| {
            let cur_idx = child_idx;
            child_idx += 1;
            if !plan_contains_scalar_subquery_to_rewrite(&child, physical_uncorrelated) {
                return Ok(Transformed::no(child));
            }
            let guards_for_child = child_guards.get(cur_idx).map_or(&[][..], Vec::as_slice);
            let old_schema = Arc::clone(child.schema());
            let res = self.rewrite_plan(
                child,
                guards_for_child,
                config,
                physical_uncorrelated,
                child_filters_pushed,
            )?;
            if res.transformed && &old_schema != res.data.schema() {
                child_schema_changed = true;
            }
            Ok(res)
        })?;
        changed |= step3.transformed;
        let final_plan = if child_schema_changed {
            step3.data.recompute_schema()?
        } else {
            step3.data
        };
        Ok(Transformed::new_transformed(final_plan, changed))
    }

    fn rewrite_node(
        &self,
        plan: LogicalPlan,
        domain_guards: &[Expr],
        config: &dyn OptimizerConfig,
        physical_uncorrelated: bool,
    ) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Join(join) => {
                if matches!(join.join_type, JoinType::Inner | JoinType::Left)
                    && extract_lateral_subquery_ref(join.right.as_ref()).is_some_and(|sq| {
                        (!sq.outer_ref_columns.is_empty()
                            || holds_scope_outer_reference(&sq.subquery))
                            && plan_contains_scalar_subquery_to_rewrite(
                                &sq.subquery,
                                physical_uncorrelated,
                            )
                    })
                {
                    let left_guards = join_left_domain_guards(&join, domain_guards);
                    let orig_cols: Vec<Expr> = join
                        .schema
                        .iter()
                        .map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name().clone())))
                        .collect();
                    let orig_len = orig_cols.len();
                    let normalized = normalize_lateral_subquery(LogicalPlan::Join(join), config)?;
                    let decorrelated = DecorrelateLateralJoin::new().rewrite_with_domain_guards(
                        normalized.data,
                        &left_guards,
                        config,
                    )?;
                    if decorrelated.transformed {
                        let plan = if decorrelated.data.schema().fields().len() != orig_len {
                            LogicalPlanBuilder::from(decorrelated.data)
                                .project(orig_cols)?
                                .build()?
                        } else {
                            decorrelated.data
                        };
                        return Ok(Transformed::yes(plan));
                    }
                    return Ok(Transformed::new_transformed(
                        decorrelated.data,
                        normalized.transformed,
                    ));
                }
                Ok(Transformed::no(LogicalPlan::Join(join)))
            }
            LogicalPlan::Filter(filter) => {
                // Optimization: skip the rest of the rule and its copies if
                // there are no scalar subqueries this rule should rewrite
                if !contains_scalar_subquery_to_rewrite(&filter.predicate, physical_uncorrelated) {
                    return Ok(Transformed::no(LogicalPlan::Filter(filter)));
                }

                let mut cur_input = filter.input.as_ref().clone();
                let mut used_names = HashSet::new();
                collect_plan_schema_names(&mut used_names, &filter.input);
                collect_schema_names(&mut used_names, filter.input.schema());
                let mut reserved = BTreeSet::new();
                reserve_key_names(&mut reserved, filter.input.schema());
                let mut combined_guards =
                    filter_guards_to_schema(domain_guards, filter.input.schema());
                for c in split_conjunction(&filter.predicate) {
                    if !c.column_refs().is_empty()
                        && !c.is_volatile()
                        && !expr_contains_any_subquery(c)
                        && !c.contains_outer()
                        && c.column_refs()
                            .into_iter()
                            .all(|col| filter.input.schema().has_column(col))
                        && !combined_guards.contains(c)
                    {
                        combined_guards.push(c.clone());
                    }
                }
                let domain_outer =
                    filter_outer_domain_with_guards(&filter.input, &combined_guards)?;

                let Some(rewrite_expr) = rewrite_expr_scalar_subqueries(
                    filter.predicate.clone(),
                    &mut cur_input,
                    &domain_outer,
                    config,
                    physical_uncorrelated,
                    &mut used_names,
                    &mut reserved,
                )?
                else {
                    // if we can't handle all of the subqueries then bail for now
                    return Ok(Transformed::no(LogicalPlan::Filter(filter)));
                };

                // Preserve original schema as new Join might have more fields than what Filter & parents expect.
                let projection = filter.input.schema().columns().into_iter().map(Expr::from);
                let new_plan = LogicalPlanBuilder::from(cur_input)
                    .filter(rewrite_expr)?
                    .project(projection)?
                    .build()?;
                Ok(Transformed::yes(new_plan))
            }
            LogicalPlan::Projection(projection) => {
                // Optimization: skip the rest of the rule and its copies if there
                // are no scalar subqueries this rule should rewrite
                if !projection
                    .expr
                    .iter()
                    .any(|expr| contains_scalar_subquery_to_rewrite(expr, physical_uncorrelated))
                {
                    return Ok(Transformed::no(LogicalPlan::Projection(projection)));
                }

                let proj_domain_guards =
                    remap_guards_through_projection(domain_guards, &projection)?;
                let domain_outer =
                    filter_outer_domain_with_guards(&projection.input, &proj_domain_guards)?;
                let mut cur_input = projection.input.as_ref().clone();
                let mut used_names = HashSet::new();
                collect_plan_schema_names(&mut used_names, &projection.input);
                collect_schema_names(&mut used_names, &projection.schema);
                let mut reserved = BTreeSet::new();
                reserve_key_names(&mut reserved, &projection.schema);

                let mut rewrite_exprs = Vec::with_capacity(projection.expr.len());
                for expr in &projection.expr {
                    if !contains_scalar_subquery_to_rewrite(expr, physical_uncorrelated) {
                        rewrite_exprs.push(expr.clone());
                        continue;
                    }
                    let Some(rewritten) = rewrite_expr_scalar_subqueries(
                        expr.clone(),
                        &mut cur_input,
                        &domain_outer,
                        config,
                        physical_uncorrelated,
                        &mut used_names,
                        &mut reserved,
                    )?
                    else {
                        // if we can't handle all of the subqueries then bail for now
                        return Ok(Transformed::no(LogicalPlan::Projection(projection)));
                    };
                    rewrite_exprs.push(rewritten);
                }

                let mut proj_exprs = Vec::with_capacity(projection.expr.len());
                for (expr, new_expr) in projection.expr.iter().zip(rewrite_exprs) {
                    let old_expr_name = expr.schema_name().to_string();
                    let new_expr_name = new_expr.schema_name().to_string();
                    if new_expr_name != old_expr_name {
                        proj_exprs.push(new_expr.alias(old_expr_name))
                    } else {
                        proj_exprs.push(new_expr);
                    }
                }
                let new_plan = LogicalPlanBuilder::from(cur_input)
                    .project(proj_exprs)?
                    .build()?;
                Ok(Transformed::yes(new_plan))
            }

            plan => Ok(Transformed::no(plan)),
        }
    }

    fn rewrite_remaining_expr_subqueries(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
        physical_uncorrelated: bool,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut has_nested_work = false;
        plan.apply_expressions(|expr| {
            expr.apply(|sub| {
                let inner_plan = match sub {
                    Expr::ScalarSubquery(sq) => Some(sq.subquery.as_ref()),
                    Expr::Exists(ex) => Some(ex.subquery.subquery.as_ref()),
                    Expr::InSubquery(insq) => Some(insq.subquery.subquery.as_ref()),
                    Expr::SetComparison(sc) => Some(sc.subquery.subquery.as_ref()),
                    _ => None,
                };
                if inner_plan.is_some_and(|p| {
                    plan_contains_scalar_subquery_to_rewrite(p, physical_uncorrelated)
                }) {
                    has_nested_work = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })?;
            Ok(if has_nested_work {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if !has_nested_work {
            return Ok(Transformed::no(plan));
        }

        let host_plan_snapshot = plan.clone();
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let saved_name = names.save(&expr);
            expr.transform_up(|sub| match sub {
                Expr::ScalarSubquery(sq)
                    if plan_contains_scalar_subquery_to_rewrite(
                        &sq.subquery,
                        physical_uncorrelated,
                    ) =>
                {
                    let inner = self.rewrite_plan(
                        Arc::unwrap_or_clone(Arc::clone(&sq.subquery)),
                        &[],
                        config,
                        physical_uncorrelated,
                        false,
                    )?;
                    if !inner.transformed {
                        return Ok(Transformed::no(Expr::ScalarSubquery(sq)));
                    }
                    let mut candidate = sq.clone();
                    candidate.subquery = Arc::new(inner.data);
                    let candidate_expr = Expr::ScalarSubquery(candidate.clone());
                    if !candidate.outer_ref_columns.is_empty()
                        && check_subquery_expr(
                            &host_plan_snapshot,
                            &candidate.subquery,
                            &candidate_expr,
                        )
                        .is_err()
                    {
                        return Ok(Transformed::no(Expr::ScalarSubquery(sq)));
                    }
                    Ok(Transformed::yes(candidate_expr))
                }
                Expr::Exists(ex)
                    if plan_contains_scalar_subquery_to_rewrite(
                        &ex.subquery.subquery,
                        physical_uncorrelated,
                    ) =>
                {
                    let inner = self.rewrite_plan(
                        Arc::unwrap_or_clone(Arc::clone(&ex.subquery.subquery)),
                        &[],
                        config,
                        physical_uncorrelated,
                        false,
                    )?;
                    if !inner.transformed {
                        return Ok(Transformed::no(Expr::Exists(ex)));
                    }
                    let mut candidate_sq = ex.subquery.clone();
                    candidate_sq.subquery = Arc::new(inner.data);
                    let candidate_expr = Expr::Exists(Exists {
                        subquery: candidate_sq.clone(),
                        negated: ex.negated,
                    });
                    if check_subquery_expr(
                        &host_plan_snapshot,
                        &candidate_sq.subquery,
                        &candidate_expr,
                    )
                    .is_err()
                    {
                        return Ok(Transformed::no(Expr::Exists(ex)));
                    }
                    Ok(Transformed::yes(candidate_expr))
                }
                Expr::InSubquery(insq)
                    if plan_contains_scalar_subquery_to_rewrite(
                        &insq.subquery.subquery,
                        physical_uncorrelated,
                    ) =>
                {
                    let inner = self.rewrite_plan(
                        Arc::unwrap_or_clone(Arc::clone(&insq.subquery.subquery)),
                        &[],
                        config,
                        physical_uncorrelated,
                        false,
                    )?;
                    if !inner.transformed {
                        return Ok(Transformed::no(Expr::InSubquery(insq)));
                    }
                    let mut candidate_sq = insq.subquery.clone();
                    candidate_sq.subquery = Arc::new(inner.data);
                    let candidate_expr = Expr::InSubquery(InSubquery {
                        expr: insq.expr.clone(),
                        subquery: candidate_sq.clone(),
                        negated: insq.negated,
                    });
                    if check_subquery_expr(
                        &host_plan_snapshot,
                        &candidate_sq.subquery,
                        &candidate_expr,
                    )
                    .is_err()
                    {
                        return Ok(Transformed::no(Expr::InSubquery(insq)));
                    }
                    Ok(Transformed::yes(candidate_expr))
                }
                Expr::SetComparison(sc)
                    if plan_contains_scalar_subquery_to_rewrite(
                        &sc.subquery.subquery,
                        physical_uncorrelated,
                    ) =>
                {
                    let inner = self.rewrite_plan(
                        Arc::unwrap_or_clone(Arc::clone(&sc.subquery.subquery)),
                        &[],
                        config,
                        physical_uncorrelated,
                        false,
                    )?;
                    if !inner.transformed {
                        return Ok(Transformed::no(Expr::SetComparison(sc)));
                    }
                    let mut candidate_sq = sc.subquery.clone();
                    candidate_sq.subquery = Arc::new(inner.data);
                    let candidate_expr = Expr::SetComparison(SetComparison {
                        expr: sc.expr.clone(),
                        subquery: candidate_sq.clone(),
                        op: sc.op,
                        quantifier: sc.quantifier,
                    });
                    if check_subquery_expr(
                        &host_plan_snapshot,
                        &candidate_sq.subquery,
                        &candidate_expr,
                    )
                    .is_err()
                    {
                        return Ok(Transformed::no(Expr::SetComparison(sc)));
                    }
                    Ok(Transformed::yes(candidate_expr))
                }
                other => Ok(Transformed::no(other)),
            })
            .map(|res| res.update_data(|e| saved_name.restore(e)))
        })
    }
}

impl OptimizerRule for ScalarSubqueryToJoin {
    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let physical_uncorrelated = config
            .options()
            .optimizer
            .enable_physical_uncorrelated_scalar_subquery;
        if !plan_contains_scalar_subquery_to_rewrite(&plan, physical_uncorrelated) {
            return Ok(Transformed::no(plan));
        }
        self.rewrite_plan(plan, &[], config, physical_uncorrelated, false)
    }

    fn name(&self) -> &str {
        "scalar_subquery_to_join"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }
}

pub(crate) fn filter_outer_domain_with_guards(
    outer_input: &LogicalPlan,
    domain_guards: &[Expr],
) -> Result<LogicalPlan> {
    if domain_guards.is_empty() {
        return Ok(outer_input.clone());
    }
    let valid_guards: Vec<Expr> = domain_guards
        .iter()
        .filter(|g| {
            !g.is_volatile()
                && !expr_contains_any_subquery(g)
                && g.column_refs()
                    .into_iter()
                    .all(|col| outer_input.schema().has_column(col))
        })
        .cloned()
        .collect();
    match conjunction(valid_guards) {
        Some(pred) => Ok(LogicalPlan::Filter(Filter::try_new(
            pred,
            Arc::new(outer_input.clone()),
        )?)),
        None => Ok(outer_input.clone()),
    }
}

fn filter_guards_to_schema(guards: &[Expr], schema: &DFSchema) -> Vec<Expr> {
    guards
        .iter()
        .filter(|g| {
            let refs = g.column_refs();
            !refs.is_empty()
                && !g.is_volatile()
                && !expr_contains_any_subquery(g)
                && !g.contains_outer()
                && refs.into_iter().all(|col| schema.has_column(col))
        })
        .cloned()
        .collect()
}

pub(crate) fn is_pure_scalar_target(expr: &Expr) -> bool {
    if expr.is_volatile() || expr_contains_any_subquery(expr) || expr.contains_outer() {
        return false;
    }
    let mut ok = true;
    let _ = expr.apply(|sub| {
        if matches!(
            sub,
            Expr::AggregateFunction(_)
                | Expr::WindowFunction(_)
                | Expr::GroupingSet(_)
                | Expr::Unnest(_)
                | Expr::Placeholder(_)
        ) {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

fn remap_guards_through_targets(
    guards: &[Expr],
    out_schema: &DFSchema,
    in_schema: &DFSchema,
    targets: &[Option<Expr>],
) -> Result<Vec<Expr>> {
    if guards.is_empty() || out_schema.fields().len() != targets.len() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for guard in guards {
        if guard.is_volatile() || expr_contains_any_subquery(guard) || guard.contains_outer() {
            continue;
        }
        let mut ok = true;
        let mapped = guard
            .clone()
            .transform_down(|sub| {
                if !ok {
                    return Ok(Transformed::new(sub, false, TreeNodeRecursion::Stop));
                }
                match sub {
                    Expr::Column(col) => {
                        let Some(target) = out_schema
                            .index_of_column(&col)
                            .ok()
                            .and_then(|idx| targets.get(idx))
                            .and_then(Option::as_ref)
                        else {
                            ok = false;
                            return Ok(Transformed::new(
                                Expr::Column(col),
                                false,
                                TreeNodeRecursion::Stop,
                            ));
                        };
                        Ok(Transformed::new(
                            target.clone(),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    }
                    other => Ok(Transformed::no(other)),
                }
            })?
            .data;
        if ok
            && !mapped.column_refs().is_empty()
            && mapped
                .column_refs()
                .into_iter()
                .all(|col| in_schema.has_column(col))
            && !out.contains(&mapped)
        {
            out.push(mapped);
        }
    }
    Ok(out)
}

fn remap_guards_through_projection(guards: &[Expr], proj: &Projection) -> Result<Vec<Expr>> {
    if guards.is_empty() || proj.schema.fields().len() != proj.expr.len() {
        return Ok(Vec::new());
    }
    let targets: Vec<Option<Expr>> = proj
        .expr
        .iter()
        .map(|e| {
            let inner = strip_aliases(e);
            is_pure_scalar_target(inner).then(|| inner.clone())
        })
        .collect();
    remap_guards_through_targets(guards, &proj.schema, proj.input.schema(), &targets)
}

fn remap_guards_through_aggregate(guards: &[Expr], agg: &Aggregate) -> Result<Vec<Expr>> {
    if guards.is_empty() {
        return Ok(Vec::new());
    }
    let Some(targets) = aggregate_pushable_targets(agg, false) else {
        return Ok(Vec::new());
    };
    remap_guards_through_targets(guards, &agg.schema, agg.input.schema(), &targets)
}

fn common_window_partition_indices(w: &Window) -> HashSet<usize> {
    let in_schema = w.input.schema();
    let mut common: Option<HashSet<usize>> = None;
    let mut saw_window_fn = false;
    for we in &w.window_expr {
        let _ = we.apply(|sub| {
            if let Expr::WindowFunction(wf) = sub {
                saw_window_fn = true;
                let indices: HashSet<usize> = wf
                    .params
                    .partition_by
                    .iter()
                    .filter_map(|p| match strip_aliases(p) {
                        Expr::Column(c) => in_schema.index_of_column(c).ok(),
                        _ => None,
                    })
                    .collect();
                common = Some(match common.take() {
                    Some(prev) => prev.intersection(&indices).copied().collect(),
                    None => indices,
                });
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    if !saw_window_fn {
        return (0..in_schema.fields().len()).collect();
    }
    common.unwrap_or_default()
}

pub(crate) fn join_left_domain_guards(join: &Join, domain_guards: &[Expr]) -> Vec<Expr> {
    if !matches!(
        join.join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark
    ) {
        return Vec::new();
    }
    let left_len = join.left.schema().fields().len();
    let is_valid_left = |g: &Expr| -> bool {
        let refs = g.column_refs();
        !refs.is_empty()
            && !g.is_volatile()
            && !expr_contains_any_subquery(g)
            && !g.contains_outer()
            && refs.into_iter().all(|col| {
                join.schema
                    .index_of_column(col)
                    .is_ok_and(|idx| idx < left_len)
                    && join.left.schema().has_column(col)
            })
    };
    let mut out: Vec<Expr> = domain_guards
        .iter()
        .filter(|g| is_valid_left(g))
        .cloned()
        .collect();
    if join.join_type == JoinType::Inner
        && let Some(ref jf) = join.filter
    {
        for c in split_conjunction(jf) {
            if is_valid_left(c) && !out.contains(c) {
                out.push(c.clone());
            }
        }
    }
    out
}

fn remap_guards_through_subquery_alias(guards: &[Expr], sa: &SubqueryAlias) -> Result<Vec<Expr>> {
    let in_schema = sa.input.schema();
    if guards.is_empty() || sa.schema.fields().len() != in_schema.fields().len() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for guard in guards {
        let mut ok = true;
        let mapped = guard
            .clone()
            .transform_down(|sub| {
                if !ok {
                    return Ok(Transformed::new(sub, false, TreeNodeRecursion::Stop));
                }
                match sub {
                    Expr::Column(col) => {
                        let Some(idx) = sa
                            .schema
                            .index_of_column(&col)
                            .ok()
                            .filter(|&i| i < in_schema.fields().len())
                        else {
                            ok = false;
                            return Ok(Transformed::new(
                                Expr::Column(col),
                                false,
                                TreeNodeRecursion::Stop,
                            ));
                        };
                        let (q, f) = in_schema.qualified_field(idx);
                        Ok(Transformed::new(
                            Expr::Column(Column::new(q.cloned(), f.name().clone())),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    }
                    other => Ok(Transformed::no(other)),
                }
            })?
            .data;
        if ok && !mapped.column_refs().is_empty() && !out.contains(&mapped) {
            out.push(mapped);
        }
    }
    Ok(out)
}

fn child_domain_guards_for_plan(
    plan: &LogicalPlan,
    domain_guards: &[Expr],
) -> Result<Vec<Vec<Expr>>> {
    match plan {
        LogicalPlan::Filter(f) => {
            let mut out = filter_guards_to_schema(domain_guards, f.input.schema());
            for c in split_conjunction(&f.predicate) {
                if !c.column_refs().is_empty()
                    && !c.is_volatile()
                    && !expr_contains_any_subquery(c)
                    && !c.contains_outer()
                    && c.column_refs()
                        .into_iter()
                        .all(|col| f.input.schema().has_column(col))
                    && !out.contains(c)
                {
                    out.push(c.clone());
                }
            }
            Ok(vec![out])
        }
        LogicalPlan::Projection(p) => Ok(vec![remap_guards_through_projection(domain_guards, p)?]),
        LogicalPlan::SubqueryAlias(sa) => Ok(vec![remap_guards_through_subquery_alias(
            domain_guards,
            sa,
        )?]),
        LogicalPlan::Sort(s) if s.fetch.is_none() => Ok(vec![filter_guards_to_schema(
            domain_guards,
            s.input.schema(),
        )]),
        LogicalPlan::Repartition(r) => Ok(vec![filter_guards_to_schema(
            domain_guards,
            r.input.schema(),
        )]),
        LogicalPlan::Distinct(Distinct::All(input)) => {
            Ok(vec![filter_guards_to_schema(domain_guards, input.schema())])
        }
        LogicalPlan::Aggregate(agg) => {
            Ok(vec![remap_guards_through_aggregate(domain_guards, agg)?])
        }
        LogicalPlan::Window(w) => {
            let part_indices = common_window_partition_indices(w);
            let in_schema = w.input.schema();
            let guards = filter_guards_to_schema(domain_guards, in_schema)
                .into_iter()
                .filter(|g| {
                    g.column_refs().into_iter().all(|col| {
                        in_schema
                            .index_of_column(col)
                            .is_ok_and(|idx| part_indices.contains(&idx))
                    })
                })
                .collect();
            Ok(vec![guards])
        }
        LogicalPlan::Extension(ext) => {
            let any = ext.node.as_any();
            let preserves_all_rows = any.is::<SeededRandomNode>()
                || any.is::<MonotonicIdNode>()
                || any.is::<SparkPartitionIdNode>()
                || any.is::<ExplicitRepartitionNode>()
                || any
                    .downcast_ref::<RequiredSortNode>()
                    .is_some_and(|n| n.fetch().is_none())
                || any
                    .downcast_ref::<SortWithinPartitionsNode>()
                    .is_some_and(|n| n.fetch().is_none());
            if preserves_all_rows && let [input] = ext.node.inputs().as_slice() {
                Ok(vec![filter_guards_to_schema(domain_guards, input.schema())])
            } else {
                Ok(Vec::new())
            }
        }
        LogicalPlan::Join(join) => {
            let left_len = join.left.schema().fields().len();
            let is_valid_right = |g: &Expr| -> bool {
                let refs = g.column_refs();
                !refs.is_empty()
                    && !g.is_volatile()
                    && !expr_contains_any_subquery(g)
                    && !g.contains_outer()
                    && refs.into_iter().all(|col| {
                        let ok_in_join = if matches!(
                            join.join_type,
                            JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
                        ) {
                            join.schema.has_column(col)
                        } else {
                            join.schema
                                .index_of_column(col)
                                .is_ok_and(|idx| idx >= left_len)
                        };
                        ok_in_join && join.right.schema().has_column(col)
                    })
            };
            match join.join_type {
                JoinType::Inner => {
                    let mut right_guards: Vec<Expr> = domain_guards
                        .iter()
                        .filter(|g| is_valid_right(g))
                        .cloned()
                        .collect();
                    if let Some(ref jf) = join.filter {
                        for c in split_conjunction(jf) {
                            if is_valid_right(c) && !right_guards.contains(c) {
                                right_guards.push(c.clone());
                            }
                        }
                    }
                    Ok(vec![
                        join_left_domain_guards(join, domain_guards),
                        right_guards,
                    ])
                }
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                    Ok(vec![
                        join_left_domain_guards(join, domain_guards),
                        Vec::new(),
                    ])
                }
                JoinType::Right
                | JoinType::RightSemi
                | JoinType::RightAnti
                | JoinType::RightMark => {
                    let right_guards: Vec<Expr> = domain_guards
                        .iter()
                        .filter(|g| is_valid_right(g))
                        .cloned()
                        .collect();
                    Ok(vec![Vec::new(), right_guards])
                }
                _ => Ok(Vec::new()),
            }
        }
        _ => Ok(Vec::new()),
    }
}

fn prepare_outer_domain_for_semi_join(
    outer_input: &LogicalPlan,
    outer_cols: &[Column],
    physical_uncorrelated: bool,
) -> Result<Option<LogicalPlan>> {
    if !has_unreproducible_volatile_expression(outer_input, false, physical_uncorrelated)? {
        return Ok(Some(outer_input.clone()));
    }
    let Some((widened, bad_indices, _rows_widened)) =
        widen_unreproducible_outer_domain(outer_input, physical_uncorrelated)?
    else {
        return Ok(None);
    };
    let cols_clean = outer_cols.iter().all(|col| {
        widened
            .schema()
            .index_of_column(col)
            .is_ok_and(|idx| !bad_indices.contains(&idx))
    });
    if cols_clean
        && !has_unreproducible_volatile_expression(&widened, false, physical_uncorrelated)?
    {
        Ok(Some(widened))
    } else {
        Ok(None)
    }
}

fn expr_is_tainted(
    expr: &Expr,
    schema: &DFSchema,
    bad: &HashSet<usize>,
    physical_uncorrelated: bool,
) -> bool {
    expr_has_unreproducible_volatile(expr, physical_uncorrelated)
        || expr.column_refs().into_iter().any(|col| {
            schema
                .index_of_column(col)
                .map_or(true, |idx| bad.contains(&idx))
        })
}

fn join_expr_is_tainted(
    expr: &Expr,
    left_schema: &DFSchema,
    left_bad: &HashSet<usize>,
    right_schema: &DFSchema,
    right_bad: &HashSet<usize>,
    physical_uncorrelated: bool,
) -> bool {
    if expr_has_unreproducible_volatile(expr, physical_uncorrelated) {
        return true;
    }
    expr.column_refs().into_iter().any(|col| {
        let in_left = left_schema.index_of_column(col).ok();
        let in_right = right_schema.index_of_column(col).ok();
        match (in_left, in_right) {
            (Some(li), None) => left_bad.contains(&li),
            (None, Some(ri)) => right_bad.contains(&ri),
            (Some(li), Some(ri)) => left_bad.contains(&li) || right_bad.contains(&ri),
            (None, None) => true,
        }
    })
}

fn typed_null_alias_for_field(schema: &DFSchema, idx: usize) -> Option<Expr> {
    if idx >= schema.fields().len() {
        return None;
    }
    let (q, f) = schema.qualified_field(idx);
    let typed_null = ScalarValue::try_from(f.data_type()).ok()?;
    let metadata = (!f.metadata().is_empty()).then(|| FieldMetadata::from(f.metadata()));
    Some(Expr::Alias(Alias {
        expr: Box::new(Expr::Literal(typed_null, metadata.clone())),
        relation: q.cloned(),
        name: f.name().clone(),
        metadata,
    }))
}

fn alias_expr_to_schema_field(
    expr: Expr,
    input_schema: &DFSchema,
    target_schema: &DFSchema,
    idx: usize,
) -> Option<Expr> {
    if idx >= target_schema.fields().len() {
        return None;
    }
    let (out_q, out_f) = target_schema.qualified_field(idx);
    if let Ok((expr_q, expr_f)) = expr.to_field(input_schema)
        && expr_q.as_ref() == out_q
        && expr_f.name() == out_f.name()
    {
        return Some(expr);
    }
    let metadata = (!out_f.metadata().is_empty()).then(|| FieldMetadata::from(out_f.metadata()));
    Some(Expr::Alias(Alias {
        expr: Box::new(strip_aliases(&expr).clone()),
        relation: out_q.cloned(),
        name: out_f.name().clone(),
        metadata,
    }))
}

fn project_slice_with_tainted_nulls(
    input: LogicalPlan,
    target_schema: &Arc<DFSchema>,
    slice_offset: usize,
    keep_len: usize,
    input_bad: &HashSet<usize>,
) -> Result<Option<(LogicalPlan, HashSet<usize>)>> {
    let total_len = target_schema.fields().len();
    let in_schema = input.schema();
    if keep_len > in_schema.fields().len()
        || slice_offset
            .checked_add(keep_len)
            .is_none_or(|end| end > total_len)
    {
        return Ok(None);
    }
    let slice_end = slice_offset + keep_len;
    let mut exprs = Vec::with_capacity(total_len);
    let mut my_bad = HashSet::new();
    for idx in 0..total_len {
        if idx >= slice_offset && idx < slice_end {
            let in_idx = idx - slice_offset;
            if input_bad.contains(&in_idx) {
                my_bad.insert(idx);
            }
            let (in_q, in_f) = in_schema.qualified_field(in_idx);
            let col_expr = Expr::Column(Column::new(in_q.cloned(), in_f.name().clone()));
            let Some(aliased) = alias_expr_to_schema_field(col_expr, in_schema, target_schema, idx)
            else {
                return Ok(None);
            };
            exprs.push(aliased);
        } else {
            let Some(null_expr) = typed_null_alias_for_field(target_schema, idx) else {
                return Ok(None);
            };
            exprs.push(null_expr);
            my_bad.insert(idx);
        }
    }
    let proj = LogicalPlan::Projection(Projection::try_new_with_schema(
        exprs,
        Arc::new(input),
        Arc::clone(target_schema),
    )?);
    Ok(Some((proj, my_bad)))
}

fn widen_unreproducible_outer_domain(
    plan: &LogicalPlan,
    physical_uncorrelated: bool,
) -> Result<Option<(LogicalPlan, HashSet<usize>, bool)>> {
    if !has_unreproducible_volatile_expression(plan, false, physical_uncorrelated)? {
        return Ok(Some((plan.clone(), HashSet::new(), false)));
    }
    match plan {
        LogicalPlan::Filter(f) => {
            let Some((new_input, bad, mut rows_widened)) =
                widen_unreproducible_outer_domain(&f.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let in_schema = new_input.schema();
            let mut kept = Vec::new();
            for c in split_conjunction(&f.predicate) {
                if expr_is_tainted(c, in_schema, &bad, physical_uncorrelated) {
                    rows_widened = true;
                } else {
                    kept.push(c.clone());
                }
            }
            let out = match conjunction(kept) {
                Some(pred) => LogicalPlan::Filter(Filter::try_new(pred, Arc::new(new_input))?),
                None => new_input,
            };
            Ok(Some((out, bad, rows_widened)))
        }
        LogicalPlan::SubqueryAlias(sa) => {
            if sa.schema.fields().len() != sa.input.schema().fields().len() {
                return Ok(None);
            }
            let Some((new_input, bad, rows_widened)) =
                widen_unreproducible_outer_domain(&sa.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let out = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(new_input),
                sa.alias.clone(),
            )?);
            Ok(Some((out, bad, rows_widened)))
        }
        LogicalPlan::Projection(p) => {
            if p.schema.fields().len() != p.expr.len() {
                return Ok(None);
            }
            let Some((new_input, child_bad, rows_widened)) =
                widen_unreproducible_outer_domain(&p.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let in_schema = new_input.schema();
            let mut new_exprs = Vec::with_capacity(p.expr.len());
            let mut my_bad = HashSet::new();
            for (idx, expr) in p.expr.iter().enumerate() {
                if expr_is_tainted(expr, in_schema, &child_bad, physical_uncorrelated) {
                    let Some(null_expr) = typed_null_alias_for_field(&p.schema, idx) else {
                        return Ok(None);
                    };
                    new_exprs.push(null_expr);
                    my_bad.insert(idx);
                } else {
                    new_exprs.push(expr.clone());
                }
            }
            let out = LogicalPlan::Projection(Projection::try_new_with_schema(
                new_exprs,
                Arc::new(new_input),
                Arc::clone(&p.schema),
            )?);
            Ok(Some((out, my_bad, rows_widened)))
        }
        LogicalPlan::Sort(s) => {
            let Some((new_input, bad, rows_widened)) =
                widen_unreproducible_outer_domain(&s.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let in_schema = new_input.schema();
            let sort_is_bad = s
                .expr
                .iter()
                .any(|se| expr_is_tainted(&se.expr, in_schema, &bad, physical_uncorrelated));
            if s.fetch.is_some() {
                if !rows_widened && !sort_is_bad {
                    let out = LogicalPlan::Sort(Sort {
                        expr: s.expr.clone(),
                        input: Arc::new(new_input),
                        fetch: s.fetch,
                    });
                    Ok(Some((out, bad, false)))
                } else {
                    Ok(Some((new_input, bad, true)))
                }
            } else if sort_is_bad {
                Ok(Some((new_input, bad, true)))
            } else {
                let out = LogicalPlan::Sort(Sort {
                    expr: s.expr.clone(),
                    input: Arc::new(new_input),
                    fetch: None,
                });
                Ok(Some((out, bad, rows_widened)))
            }
        }
        LogicalPlan::Limit(lim) => {
            let Some((new_input, bad, rows_widened)) =
                widen_unreproducible_outer_domain(&lim.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let in_schema = new_input.schema();
            let limit_expr_bad =
                lim.skip
                    .as_ref()
                    .is_some_and(|e| expr_is_tainted(e, in_schema, &bad, physical_uncorrelated))
                    || lim.fetch.as_ref().is_some_and(|e| {
                        expr_is_tainted(e, in_schema, &bad, physical_uncorrelated)
                    });
            if !rows_widened && !limit_expr_bad {
                let out = LogicalPlan::Limit(Limit {
                    skip: lim.skip.clone(),
                    fetch: lim.fetch.clone(),
                    input: Arc::new(new_input),
                });
                Ok(Some((out, bad, false)))
            } else {
                Ok(Some((new_input, bad, true)))
            }
        }
        LogicalPlan::Repartition(r) => {
            let Some((new_input, bad, rows_widened)) =
                widen_unreproducible_outer_domain(&r.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let in_schema = new_input.schema();
            let part_is_bad = plan
                .expressions()
                .iter()
                .any(|e| expr_is_tainted(e, in_schema, &bad, physical_uncorrelated));
            if part_is_bad {
                Ok(Some((new_input, bad, true)))
            } else {
                let out = LogicalPlan::Repartition(Repartition {
                    input: Arc::new(new_input),
                    partitioning_scheme: r.partitioning_scheme.clone(),
                });
                Ok(Some((out, bad, rows_widened)))
            }
        }
        LogicalPlan::Distinct(dist) => match dist {
            Distinct::All(input) => {
                let Some((new_input, bad, _rows_widened)) =
                    widen_unreproducible_outer_domain(input, physical_uncorrelated)?
                else {
                    return Ok(None);
                };
                Ok(Some((new_input, bad, true)))
            }
            Distinct::On(on) => {
                if on.schema.fields().len() != on.select_expr.len() {
                    return Ok(None);
                }
                let Some((new_input, child_bad, _rows_widened)) =
                    widen_unreproducible_outer_domain(&on.input, physical_uncorrelated)?
                else {
                    return Ok(None);
                };
                let in_schema = new_input.schema();
                let mut exprs = Vec::with_capacity(on.select_expr.len());
                let mut my_bad = HashSet::new();
                for (idx, sel_expr) in on.select_expr.iter().enumerate() {
                    if !is_pure_scalar_target(strip_aliases(sel_expr))
                        || expr_is_tainted(sel_expr, in_schema, &child_bad, physical_uncorrelated)
                    {
                        let Some(null_expr) = typed_null_alias_for_field(&on.schema, idx) else {
                            return Ok(None);
                        };
                        exprs.push(null_expr);
                        my_bad.insert(idx);
                    } else {
                        let Some(aliased) = alias_expr_to_schema_field(
                            sel_expr.clone(),
                            in_schema,
                            &on.schema,
                            idx,
                        ) else {
                            return Ok(None);
                        };
                        exprs.push(aliased);
                    }
                }
                let out = LogicalPlan::Projection(Projection::try_new_with_schema(
                    exprs,
                    Arc::new(new_input),
                    Arc::clone(&on.schema),
                )?);
                Ok(Some((out, my_bad, true)))
            }
        },
        LogicalPlan::Aggregate(agg) => widen_aggregate(agg, physical_uncorrelated),
        LogicalPlan::Window(w) => {
            let in_len = w.input.schema().fields().len();
            if w.schema.fields().len() != in_len + w.window_expr.len() {
                return Ok(None);
            }
            let Some((new_input, child_bad, rows_widened)) =
                widen_unreproducible_outer_domain(&w.input, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let in_schema = new_input.schema();
            let win_expr_bad = w
                .window_expr
                .iter()
                .any(|we| expr_is_tainted(we, in_schema, &child_bad, physical_uncorrelated));
            if !rows_widened && !win_expr_bad {
                let out = LogicalPlan::Window(Window {
                    input: Arc::new(new_input),
                    window_expr: w.window_expr.clone(),
                    schema: Arc::clone(&w.schema),
                });
                Ok(Some((out, child_bad, false)))
            } else {
                let Some((proj, my_bad)) =
                    project_slice_with_tainted_nulls(new_input, &w.schema, 0, in_len, &child_bad)?
                else {
                    return Ok(None);
                };
                Ok(Some((proj, my_bad, rows_widened)))
            }
        }
        LogicalPlan::Union(u) => {
            if u.inputs.is_empty() {
                return Ok(None);
            }
            let schema_len = u.schema.fields().len();
            let mut new_inputs = Vec::with_capacity(u.inputs.len());
            let mut my_bad = HashSet::new();
            let mut any_rows_widened = false;
            for branch in &u.inputs {
                let Some((w_branch, b_bad, b_widened)) =
                    widen_unreproducible_outer_domain(branch, physical_uncorrelated)?
                else {
                    return Ok(None);
                };
                if w_branch.schema().fields().len() != schema_len {
                    return Ok(None);
                }
                new_inputs.push(Arc::new(w_branch));
                my_bad.extend(b_bad);
                any_rows_widened |= b_widened;
            }
            let out = LogicalPlan::Union(Union {
                inputs: new_inputs,
                schema: Arc::clone(&u.schema),
            });
            Ok(Some((out, my_bad, any_rows_widened)))
        }
        LogicalPlan::Extension(ext) => widen_extension(ext, physical_uncorrelated),
        LogicalPlan::Join(join) => widen_join(join, physical_uncorrelated),
        _ => Ok(None),
    }
}

fn widen_aggregate(
    agg: &Aggregate,
    physical_uncorrelated: bool,
) -> Result<Option<(LogicalPlan, HashSet<usize>, bool)>> {
    let group_len = agg.group_expr.len();
    let schema_len = agg.schema.fields().len();
    if group_len == 0
        || has_grouping_set(&agg.group_expr)
        || schema_len != group_len + agg.aggr_expr.len()
    {
        return Ok(None);
    }
    let Some((new_input, child_bad, child_rows_widened)) =
        widen_unreproducible_outer_domain(&agg.input, physical_uncorrelated)?
    else {
        return Ok(None);
    };
    let in_schema = new_input.schema();
    let all_group_clean = agg.group_expr.iter().all(|g| {
        is_pure_scalar_target(strip_aliases(g))
            && !expr_is_tainted(g, in_schema, &child_bad, physical_uncorrelated)
    });

    if !child_rows_widened && all_group_clean {
        let mut kept_aggr = Vec::with_capacity(agg.aggr_expr.len());
        let mut aggr_slot_map = Vec::with_capacity(agg.aggr_expr.len());
        for a_expr in &agg.aggr_expr {
            if expr_is_tainted(a_expr, in_schema, &child_bad, physical_uncorrelated) {
                aggr_slot_map.push(None);
            } else {
                let kept_idx = kept_aggr.len();
                kept_aggr.push(a_expr.clone());
                aggr_slot_map.push(Some(group_len + kept_idx));
            }
        }
        let base_agg = LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(new_input),
            agg.group_expr.clone(),
            kept_aggr,
        )?);
        if aggr_slot_map.iter().all(Option::is_some) && base_agg.schema() == &agg.schema {
            return Ok(Some((base_agg, HashSet::new(), false)));
        }
        let base_schema = base_agg.schema();
        let mut proj_exprs = Vec::with_capacity(schema_len);
        let mut my_bad = HashSet::new();
        for idx in 0..group_len {
            if idx >= base_schema.fields().len() {
                return Ok(None);
            }
            let (bq, bf) = base_schema.qualified_field(idx);
            let col_expr = Expr::Column(Column::new(bq.cloned(), bf.name().clone()));
            let Some(aliased) = alias_expr_to_schema_field(col_expr, base_schema, &agg.schema, idx)
            else {
                return Ok(None);
            };
            proj_exprs.push(aliased);
        }
        for (aggr_idx, slot) in aggr_slot_map.into_iter().enumerate() {
            let out_idx = group_len + aggr_idx;
            if let Some(base_idx) = slot
                && base_idx < base_schema.fields().len()
            {
                let (bq, bf) = base_schema.qualified_field(base_idx);
                let col_expr = Expr::Column(Column::new(bq.cloned(), bf.name().clone()));
                let Some(aliased) =
                    alias_expr_to_schema_field(col_expr, base_schema, &agg.schema, out_idx)
                else {
                    return Ok(None);
                };
                proj_exprs.push(aliased);
            } else {
                let Some(null_expr) = typed_null_alias_for_field(&agg.schema, out_idx) else {
                    return Ok(None);
                };
                proj_exprs.push(null_expr);
                my_bad.insert(out_idx);
            }
        }
        let out = LogicalPlan::Projection(Projection::try_new_with_schema(
            proj_exprs,
            Arc::new(base_agg),
            Arc::clone(&agg.schema),
        )?);
        return Ok(Some((out, my_bad, false)));
    }

    let mut proj_exprs = Vec::with_capacity(schema_len);
    let mut my_bad = HashSet::new();
    for (idx, g_expr) in agg.group_expr.iter().enumerate() {
        if !is_pure_scalar_target(strip_aliases(g_expr))
            || expr_is_tainted(g_expr, in_schema, &child_bad, physical_uncorrelated)
        {
            let Some(null_expr) = typed_null_alias_for_field(&agg.schema, idx) else {
                return Ok(None);
            };
            proj_exprs.push(null_expr);
            my_bad.insert(idx);
        } else {
            let Some(aliased) =
                alias_expr_to_schema_field(g_expr.clone(), in_schema, &agg.schema, idx)
            else {
                return Ok(None);
            };
            proj_exprs.push(aliased);
        }
    }
    for idx in group_len..schema_len {
        let Some(null_expr) = typed_null_alias_for_field(&agg.schema, idx) else {
            return Ok(None);
        };
        proj_exprs.push(null_expr);
        my_bad.insert(idx);
    }
    let out = LogicalPlan::Projection(Projection::try_new_with_schema(
        proj_exprs,
        Arc::new(new_input),
        Arc::clone(&agg.schema),
    )?);
    Ok(Some((out, my_bad, true)))
}

fn widen_extension(
    ext: &Extension,
    physical_uncorrelated: bool,
) -> Result<Option<(LogicalPlan, HashSet<usize>, bool)>> {
    let any = ext.node.as_any();
    let inputs = ext.node.inputs();
    let [input] = inputs.as_slice() else {
        return Ok(None);
    };
    let in_len = input.schema().fields().len();
    if any.is::<ExplicitRepartitionNode>() {
        let Some((new_input, bad, rows_widened)) =
            widen_unreproducible_outer_domain(input, physical_uncorrelated)?
        else {
            return Ok(None);
        };
        let exprs = ext.node.expressions();
        if exprs
            .iter()
            .any(|e| expr_is_tainted(e, new_input.schema(), &bad, physical_uncorrelated))
        {
            return Ok(Some((new_input, bad, true)));
        }
        let node = ext.node.with_exprs_and_inputs(exprs, vec![new_input])?;
        return Ok(Some((
            LogicalPlan::Extension(Extension { node }),
            bad,
            rows_widened,
        )));
    }
    let sort_fetch = any
        .downcast_ref::<RequiredSortNode>()
        .map(RequiredSortNode::fetch)
        .or_else(|| {
            any.downcast_ref::<SortWithinPartitionsNode>()
                .map(SortWithinPartitionsNode::fetch)
        });
    if let Some(fetch) = sort_fetch {
        let Some((new_input, bad, rows_widened)) =
            widen_unreproducible_outer_domain(input, physical_uncorrelated)?
        else {
            return Ok(None);
        };
        let exprs = ext.node.expressions();
        let sort_is_bad = exprs
            .iter()
            .any(|e| expr_is_tainted(e, new_input.schema(), &bad, physical_uncorrelated));
        if (fetch.is_some() && rows_widened) || sort_is_bad {
            return Ok(Some((new_input, bad, true)));
        }
        let node = ext.node.with_exprs_and_inputs(exprs, vec![new_input])?;
        return Ok(Some((
            LogicalPlan::Extension(Extension { node }),
            bad,
            rows_widened,
        )));
    }
    if any.is::<TailNode>() {
        let Some((new_input, bad, rows_widened)) =
            widen_unreproducible_outer_domain(input, physical_uncorrelated)?
        else {
            return Ok(None);
        };
        if rows_widened {
            return Ok(Some((new_input, bad, true)));
        }
        let node = ext.node.with_exprs_and_inputs(vec![], vec![new_input])?;
        return Ok(Some((
            LogicalPlan::Extension(Extension { node }),
            bad,
            false,
        )));
    }
    if let Some(sr) = any.downcast_ref::<SeededRandomNode>() {
        let Some((new_input, child_bad, rows_widened)) =
            widen_unreproducible_outer_domain(input, physical_uncorrelated)?
        else {
            return Ok(None);
        };
        let in_schema = new_input.schema();
        let seeded_expr_bad = sr.columns().iter().any(|c| {
            expr_has_unreproducible_volatile_in_seeded(&c.expr, physical_uncorrelated)
                || c.expr.column_refs().into_iter().any(|col| {
                    in_schema
                        .index_of_column(col)
                        .map_or(true, |idx| child_bad.contains(&idx))
                })
        });
        if !rows_widened && !seeded_expr_bad {
            let node = ext
                .node
                .with_exprs_and_inputs(ext.node.expressions(), vec![new_input])?;
            return Ok(Some((
                LogicalPlan::Extension(Extension { node }),
                child_bad,
                false,
            )));
        }
        let Some((proj, my_bad)) =
            project_slice_with_tainted_nulls(new_input, ext.node.schema(), 0, in_len, &child_bad)?
        else {
            return Ok(None);
        };
        return Ok(Some((proj, my_bad, rows_widened)));
    }
    if any.is::<MonotonicIdNode>() || any.is::<SparkPartitionIdNode>() {
        let Some((new_input, child_bad, rows_widened)) =
            widen_unreproducible_outer_domain(input, physical_uncorrelated)?
        else {
            return Ok(None);
        };
        if !rows_widened {
            let node = ext.node.with_exprs_and_inputs(vec![], vec![new_input])?;
            return Ok(Some((
                LogicalPlan::Extension(Extension { node }),
                child_bad,
                false,
            )));
        }
        let Some((proj, my_bad)) =
            project_slice_with_tainted_nulls(new_input, ext.node.schema(), 0, in_len, &child_bad)?
        else {
            return Ok(None);
        };
        return Ok(Some((proj, my_bad, true)));
    }
    Ok(None)
}

fn partition_clean_join_predicates(
    join: &Join,
    left_schema: &DFSchema,
    left_bad: &HashSet<usize>,
    right_schema: &DFSchema,
    right_bad: &HashSet<usize>,
    physical_uncorrelated: bool,
) -> (Vec<(Expr, Expr)>, Option<Expr>, bool) {
    let mut cond_widened = false;
    let mut kept_on = Vec::with_capacity(join.on.len());
    for (l_on, r_on) in &join.on {
        if expr_is_tainted(l_on, left_schema, left_bad, physical_uncorrelated)
            || expr_is_tainted(r_on, right_schema, right_bad, physical_uncorrelated)
        {
            cond_widened = true;
        } else {
            kept_on.push((l_on.clone(), r_on.clone()));
        }
    }
    let mut kept_filter = Vec::new();
    if let Some(ref jf) = join.filter {
        for c in split_conjunction(jf) {
            if join_expr_is_tainted(
                c,
                left_schema,
                left_bad,
                right_schema,
                right_bad,
                physical_uncorrelated,
            ) {
                cond_widened = true;
            } else {
                kept_filter.push(c.clone());
            }
        }
    }
    (kept_on, conjunction(kept_filter), cond_widened)
}

fn join_has_tainted_predicates(
    join: &Join,
    left_schema: &DFSchema,
    left_bad: &HashSet<usize>,
    right_schema: &DFSchema,
    right_bad: &HashSet<usize>,
    physical_uncorrelated: bool,
) -> bool {
    join.on.iter().any(|(l_on, r_on)| {
        expr_is_tainted(l_on, left_schema, left_bad, physical_uncorrelated)
            || expr_is_tainted(r_on, right_schema, right_bad, physical_uncorrelated)
    }) || join.filter.as_ref().is_some_and(|jf| {
        join_expr_is_tainted(
            jf,
            left_schema,
            left_bad,
            right_schema,
            right_bad,
            physical_uncorrelated,
        )
    })
}

fn widen_join(
    join: &Join,
    physical_uncorrelated: bool,
) -> Result<Option<(LogicalPlan, HashSet<usize>, bool)>> {
    if extract_lateral_subquery_ref(join.right.as_ref()).is_some()
        || holds_scope_outer_reference(&join.right)
    {
        return Ok(None);
    }
    let left_len = join.left.schema().fields().len();
    let right_len = join.right.schema().fields().len();
    match join.join_type {
        JoinType::Inner => {
            if join.schema.fields().len() != left_len + right_len {
                return Ok(None);
            }
            let Some((new_left, left_bad, left_widened)) =
                widen_unreproducible_outer_domain(&join.left, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let Some((new_right, right_bad, right_widened)) =
                widen_unreproducible_outer_domain(&join.right, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let (kept_on, filter_opt, cond_widened) = partition_clean_join_predicates(
                join,
                new_left.schema(),
                &left_bad,
                new_right.schema(),
                &right_bad,
                physical_uncorrelated,
            );
            if join.null_aware && cond_widened {
                return Ok(None);
            }
            let mut my_bad = left_bad;
            for ri in right_bad {
                my_bad.insert(left_len + ri);
            }
            let out = LogicalPlan::Join(Join {
                left: Arc::new(new_left),
                right: Arc::new(new_right),
                on: kept_on,
                filter: filter_opt,
                ..join.clone()
            });
            Ok(Some((
                out,
                my_bad,
                left_widened || right_widened || cond_widened,
            )))
        }
        JoinType::LeftSemi | JoinType::RightSemi => {
            let is_left = join.join_type == JoinType::LeftSemi;
            let expected_len = if is_left { left_len } else { right_len };
            if join.schema.fields().len() != expected_len {
                return Ok(None);
            }
            let Some((new_left, left_bad, left_widened)) =
                widen_unreproducible_outer_domain(&join.left, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let Some((new_right, right_bad, right_widened)) =
                widen_unreproducible_outer_domain(&join.right, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            let (kept_on, filter_opt, cond_widened) = partition_clean_join_predicates(
                join,
                new_left.schema(),
                &left_bad,
                new_right.schema(),
                &right_bad,
                physical_uncorrelated,
            );
            if join.null_aware && cond_widened {
                return Ok(None);
            }
            let my_bad = if is_left { left_bad } else { right_bad };
            if kept_on.is_empty() && filter_opt.is_none() {
                let preserved_schema = if is_left {
                    new_left.schema()
                } else {
                    new_right.schema()
                };
                if preserved_schema == &join.schema {
                    let preserved = if is_left { new_left } else { new_right };
                    return Ok(Some((preserved, my_bad, true)));
                }
            }
            let out = LogicalPlan::Join(Join {
                left: Arc::new(new_left),
                right: Arc::new(new_right),
                on: kept_on,
                filter: filter_opt,
                ..join.clone()
            });
            Ok(Some((
                out,
                my_bad,
                left_widened || right_widened || cond_widened,
            )))
        }
        JoinType::Left => {
            if join.schema.fields().len() != left_len + right_len {
                return Ok(None);
            }
            let Some((new_left, left_bad, left_widened)) =
                widen_unreproducible_outer_domain(&join.left, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            if let Some((new_right, right_bad, right_widened)) =
                widen_unreproducible_outer_domain(&join.right, physical_uncorrelated)?
                && !right_widened
                && !join_has_tainted_predicates(
                    join,
                    new_left.schema(),
                    &left_bad,
                    new_right.schema(),
                    &right_bad,
                    physical_uncorrelated,
                )
            {
                let mut my_bad = left_bad;
                for ri in right_bad {
                    my_bad.insert(left_len + ri);
                }
                let out = LogicalPlan::Join(Join {
                    left: Arc::new(new_left),
                    right: Arc::new(new_right),
                    ..join.clone()
                });
                return Ok(Some((out, my_bad, left_widened)));
            }
            let Some((proj, my_bad)) =
                project_slice_with_tainted_nulls(new_left, &join.schema, 0, left_len, &left_bad)?
            else {
                return Ok(None);
            };
            Ok(Some((proj, my_bad, true)))
        }
        JoinType::Right => {
            if join.schema.fields().len() != left_len + right_len {
                return Ok(None);
            }
            let Some((new_right, right_bad, right_widened)) =
                widen_unreproducible_outer_domain(&join.right, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            if let Some((new_left, left_bad, left_widened)) =
                widen_unreproducible_outer_domain(&join.left, physical_uncorrelated)?
                && !left_widened
                && !join_has_tainted_predicates(
                    join,
                    new_left.schema(),
                    &left_bad,
                    new_right.schema(),
                    &right_bad,
                    physical_uncorrelated,
                )
            {
                let mut my_bad = left_bad;
                for ri in right_bad {
                    my_bad.insert(left_len + ri);
                }
                let out = LogicalPlan::Join(Join {
                    left: Arc::new(new_left),
                    right: Arc::new(new_right),
                    ..join.clone()
                });
                return Ok(Some((out, my_bad, right_widened)));
            }
            let Some((proj, my_bad)) = project_slice_with_tainted_nulls(
                new_right,
                &join.schema,
                left_len,
                right_len,
                &right_bad,
            )?
            else {
                return Ok(None);
            };
            Ok(Some((proj, my_bad, true)))
        }
        JoinType::LeftAnti => {
            let empty_bad = HashSet::new();
            if join.schema.fields().len() != left_len
                || has_unreproducible_volatile_expression(
                    &join.right,
                    false,
                    physical_uncorrelated,
                )?
            {
                return Ok(None);
            }
            let Some((new_left, left_bad, left_widened)) =
                widen_unreproducible_outer_domain(&join.left, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            if join_has_tainted_predicates(
                join,
                new_left.schema(),
                &left_bad,
                join.right.schema(),
                &empty_bad,
                physical_uncorrelated,
            ) {
                return Ok(None);
            }
            let out = LogicalPlan::Join(Join {
                left: Arc::new(new_left),
                ..join.clone()
            });
            Ok(Some((out, left_bad, left_widened)))
        }
        JoinType::RightAnti => {
            let empty_bad = HashSet::new();
            if join.schema.fields().len() != right_len
                || has_unreproducible_volatile_expression(&join.left, false, physical_uncorrelated)?
            {
                return Ok(None);
            }
            let Some((new_right, right_bad, right_widened)) =
                widen_unreproducible_outer_domain(&join.right, physical_uncorrelated)?
            else {
                return Ok(None);
            };
            if join_has_tainted_predicates(
                join,
                join.left.schema(),
                &empty_bad,
                new_right.schema(),
                &right_bad,
                physical_uncorrelated,
            ) {
                return Ok(None);
            }
            let out = LogicalPlan::Join(Join {
                right: Arc::new(new_right),
                ..join.clone()
            });
            Ok(Some((out, right_bad, right_widened)))
        }
        _ => Ok(None),
    }
}

fn rewrite_single_scalar_subquery(
    subquery: datafusion_expr::logical_plan::Subquery,
    has_cardinality_wrapper: bool,
    cur_input: &mut LogicalPlan,
    domain_outer: &LogicalPlan,
    config: &dyn OptimizerConfig,
    physical_uncorrelated: bool,
    used_names: &mut HashSet<String>,
    reserved: &mut BTreeSet<String>,
) -> Result<Result<Expr, datafusion_expr::logical_plan::Subquery>> {
    let (candidate_plan, needs_guard) = if !subquery.outer_ref_columns.is_empty() {
        let outcome = normalize_keys(
            &subquery.subquery,
            config.alias_generator(),
            reserved,
            SubqueryKind::Scalar,
        )?;
        let candidate_plan = outcome.plan.transform_data(|p| restore_cast_keys(&p))?.data;
        let needs_guard = outcome.needs_cardinality_guard
            || !scalar_subquery_guarantees_single_row(&candidate_plan)?;
        (candidate_plan, needs_guard)
    } else {
        (Arc::unwrap_or_clone(Arc::clone(&subquery.subquery)), false)
    };

    let all_outer_refs_in_scope = scope_out_ref_exprs(&candidate_plan).iter().all(|e| {
        matches!(
            e,
            Expr::OuterReferenceColumn(_, col)
                if cur_input.schema().has_column(col) && domain_outer.schema().has_column(col)
        )
    });
    if !all_outer_refs_in_scope {
        return Ok(Err(subquery));
    }

    if needs_guard {
        if holds_scope_outer_reference(cur_input) || holds_scope_outer_reference(domain_outer) {
            return Ok(Err(subquery));
        }
        let Some(prepared) = prepare_row_guarded_scalar_subquery(
            candidate_plan,
            cur_input.schema(),
            config.alias_generator(),
            used_names,
            |decorrelated, join_filters, aliases, names| {
                restrict_nested_subquery_hosts_to_outer_domain(
                    decorrelated,
                    domain_outer,
                    join_filters,
                    physical_uncorrelated,
                    has_cardinality_wrapper,
                    aliases,
                    names,
                )
            },
        )?
        else {
            return Ok(Err(subquery));
        };
        let packed_col = Column::new_unqualified(prepared.packed_name.clone());
        *cur_input = apply_row_guarded_scalar_subquery(
            cur_input.clone(),
            prepared,
            config.alias_generator(),
            used_names,
        )?;
        collect_schema_names(used_names, cur_input.schema());
        let wrapped =
            ScalarUDF::from(ScalarSubqueryResult::new()).call(vec![Expr::Column(packed_col)]);
        Ok(Ok(wrapped))
    } else {
        let scalar_expr = candidate_plan
            .head_output_expr()?
            .map_or(plan_err!("single expression required."), Ok)?;
        let subqry_alias = next_unique_name(config.alias_generator(), used_names, "__scalar_sq");
        let col = create_col_from_scalar_expr(&scalar_expr, subqry_alias.clone())?;
        let Some((optimized_subquery, compensation_exprs)) = build_join(
            &candidate_plan,
            cur_input,
            domain_outer,
            &subqry_alias,
            physical_uncorrelated,
            has_cardinality_wrapper,
            config.alias_generator(),
            used_names,
        )?
        else {
            return Ok(Err(subquery));
        };
        *cur_input = optimized_subquery;
        collect_schema_names(used_names, cur_input.schema());
        let replacement = compensation_exprs
            .get(&col)
            .cloned()
            .unwrap_or_else(|| Expr::Column(col));
        Ok(Ok(replacement))
    }
}

fn rewrite_expr_scalar_subqueries(
    expr: Expr,
    cur_input: &mut LogicalPlan,
    domain_outer: &LogicalPlan,
    config: &dyn OptimizerConfig,
    physical_uncorrelated: bool,
    used_names: &mut HashSet<String>,
    reserved: &mut BTreeSet<String>,
) -> Result<Option<Expr>> {
    let mut bail = false;
    let mut rewrote_any = false;
    let rewritten = expr.transform_down(|sub_expr| {
        if bail {
            return Ok(Transformed::new(sub_expr, false, TreeNodeRecursion::Stop));
        }
        match sub_expr {
            Expr::ScalarFunction(mut func)
                if func.func.inner().is::<ScalarSubqueryResult>()
                    && func.args.len() == 1
                    && matches!(
                        func.args.first(),
                        Some(Expr::ScalarSubquery(sq))
                            if !physical_uncorrelated || !sq.outer_ref_columns.is_empty()
                    ) =>
            {
                let Some(Expr::ScalarSubquery(subquery)) = func.args.pop() else {
                    return Ok(Transformed::no(Expr::ScalarFunction(func)));
                };
                match rewrite_single_scalar_subquery(
                    subquery,
                    true,
                    cur_input,
                    domain_outer,
                    config,
                    physical_uncorrelated,
                    used_names,
                    reserved,
                )? {
                    Ok(replacement) => {
                        rewrote_any = true;
                        func.args.push(replacement);
                        Ok(Transformed::new(
                            Expr::ScalarFunction(func),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    }
                    Err(subquery) => {
                        bail = true;
                        func.args.push(Expr::ScalarSubquery(subquery));
                        Ok(Transformed::new(
                            Expr::ScalarFunction(func),
                            false,
                            TreeNodeRecursion::Stop,
                        ))
                    }
                }
            }
            // Match scalar subqueries this rule should rewrite to a join. When
            // `physical_uncorrelated` is true, only correlated subqueries are
            // rewritten — uncorrelated ones are handled later by the physical
            // planner. When false, both are rewritten.
            Expr::ScalarSubquery(subquery)
                if !physical_uncorrelated || !subquery.outer_ref_columns.is_empty() =>
            {
                match rewrite_single_scalar_subquery(
                    subquery,
                    false,
                    cur_input,
                    domain_outer,
                    config,
                    physical_uncorrelated,
                    used_names,
                    reserved,
                )? {
                    Ok(replacement) => {
                        rewrote_any = true;
                        Ok(Transformed::new(replacement, true, TreeNodeRecursion::Jump))
                    }
                    Err(subquery) => {
                        bail = true;
                        Ok(Transformed::new(
                            Expr::ScalarSubquery(subquery),
                            false,
                            TreeNodeRecursion::Stop,
                        ))
                    }
                }
            }
            other => Ok(Transformed::no(other)),
        }
    })?;
    if bail || !rewrote_any {
        return Ok(None);
    }
    Ok(Some(rewritten.data))
}

pub(crate) fn restrict_nested_subquery_hosts_to_outer_domain(
    decorrelated: LogicalPlan,
    outer_input: &LogicalPlan,
    join_filters: &[Expr],
    physical_uncorrelated: bool,
    peel_cardinality_wrapper: bool,
    aliases: &AliasGenerator,
    used_names: &mut HashSet<String>,
) -> Result<LogicalPlan> {
    let scope_body = if peel_cardinality_wrapper
        && let LogicalPlan::Projection(proj) = &decorrelated
        && let LogicalPlan::Aggregate(agg) = proj.input.as_ref()
    {
        agg.input.as_ref()
    } else {
        &decorrelated
    };
    if join_filters.is_empty()
        || !plan_contains_scalar_subquery_to_rewrite(scope_body, physical_uncorrelated)
        || !plan_has_scope_aggregate(scope_body)
        || holds_scope_outer_reference(outer_input)
    {
        return Ok(decorrelated);
    }
    let total_outer_conjuncts = join_filters
        .iter()
        .flat_map(split_conjunction)
        .filter(|c| !find_out_reference_exprs(c).is_empty())
        .count();
    if total_outer_conjuncts == 0 {
        return Ok(decorrelated);
    }

    fn restrict_lowest(
        node: LogicalPlan,
        outer_input: &LogicalPlan,
        join_filters: &[Expr],
        total_outer_conjuncts: usize,
        physical_uncorrelated: bool,
        aliases: &AliasGenerator,
        used_names: &mut HashSet<String>,
    ) -> Result<(LogicalPlan, bool)> {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok((node, false));
        }
        let mut checked_children = 0usize;
        let mut all_checked_fully_restricted = true;
        let mut any_child_transformed = false;
        let node = node
            .map_children(|child| {
                if !plan_contains_scalar_subquery_to_rewrite(&child, physical_uncorrelated) {
                    return Ok(Transformed::no(child));
                }
                checked_children += 1;
                let old_schema = Arc::clone(child.schema());
                let (new_child, fully_restricted) = restrict_lowest(
                    child,
                    outer_input,
                    join_filters,
                    total_outer_conjuncts,
                    physical_uncorrelated,
                    aliases,
                    used_names,
                )?;
                let child_changed = fully_restricted || &old_schema != new_child.schema();
                any_child_transformed |= child_changed;
                all_checked_fully_restricted &= fully_restricted;
                Ok(Transformed::new_transformed(new_child, child_changed))
            })?
            .data;
        let child_fully_restricted = checked_children > 0 && all_checked_fully_restricted;
        if child_fully_restricted {
            return Ok((node, true));
        }
        match node {
            LogicalPlan::Filter(mut filter)
                if contains_scalar_subquery_to_rewrite(
                    &filter.predicate,
                    physical_uncorrelated,
                ) =>
            {
                let (restricted, applied) = build_outer_domain_semi_join(
                    Arc::unwrap_or_clone(filter.input),
                    outer_input,
                    join_filters,
                    physical_uncorrelated,
                    aliases,
                    used_names,
                )?;
                filter.input = Arc::new(restricted);
                Ok((
                    LogicalPlan::Filter(filter),
                    applied >= total_outer_conjuncts,
                ))
            }
            LogicalPlan::Projection(mut proj)
                if proj
                    .expr
                    .iter()
                    .any(|e| contains_scalar_subquery_to_rewrite(e, physical_uncorrelated)) =>
            {
                let (restricted, applied) = build_outer_domain_semi_join(
                    Arc::unwrap_or_clone(proj.input),
                    outer_input,
                    join_filters,
                    physical_uncorrelated,
                    aliases,
                    used_names,
                )?;
                proj.input = Arc::new(restricted);
                Ok((
                    LogicalPlan::Projection(proj),
                    applied >= total_outer_conjuncts,
                ))
            }
            other => Ok((other, any_child_transformed && child_fully_restricted)),
        }
    }

    Ok(restrict_lowest(
        decorrelated,
        outer_input,
        join_filters,
        total_outer_conjuncts,
        physical_uncorrelated,
        aliases,
        used_names,
    )?
    .0)
}

fn build_outer_domain_semi_join(
    host_input: LogicalPlan,
    outer_input: &LogicalPlan,
    join_filters: &[Expr],
    physical_uncorrelated: bool,
    aliases: &AliasGenerator,
    used_names: &mut HashSet<String>,
) -> Result<(LogicalPlan, usize)> {
    let host_schema = host_input.schema();
    let outer_schema = outer_input.schema();
    let mut candidate_conjuncts = Vec::new();
    let mut outer_cols = Vec::new();

    for filter_expr in join_filters {
        for conjunct in split_conjunction(filter_expr) {
            if conjunct.is_volatile() || expr_contains_any_subquery(conjunct) {
                continue;
            }
            let out_refs = find_out_reference_exprs(conjunct);
            if out_refs.is_empty() {
                continue;
            }
            let mut valid = true;
            let mut local_outer_cols = Vec::new();
            for out_ref in &out_refs {
                match out_ref {
                    Expr::OuterReferenceColumn(_, col) if outer_schema.has_column(col) => {
                        if !local_outer_cols.contains(col) {
                            local_outer_cols.push(col.clone());
                        }
                    }
                    _ => {
                        valid = false;
                        break;
                    }
                }
            }
            if !valid {
                continue;
            }
            for inner_col in conjunct.column_refs() {
                let unique_by_name = host_schema
                    .fields()
                    .iter()
                    .filter(|f| f.name() == &inner_col.name)
                    .count()
                    == 1;
                let resolved = host_schema.has_column(inner_col) || unique_by_name;
                if !resolved {
                    valid = false;
                    break;
                }
            }
            if valid {
                for oc in local_outer_cols {
                    if !outer_cols.contains(&oc) {
                        outer_cols.push(oc);
                    }
                }
                candidate_conjuncts.push(conjunct.clone());
            }
        }
    }

    if candidate_conjuncts.is_empty() || outer_cols.is_empty() {
        return Ok((host_input, 0));
    }

    let Some(clean_outer) =
        prepare_outer_domain_for_semi_join(outer_input, &outer_cols, physical_uncorrelated)?
    else {
        return Ok((host_input, 0));
    };

    let domain_alias = next_unique_name(aliases, used_names, "__sail_domain_sq");
    let mut outer_to_domain = HashMap::with_capacity(outer_cols.len());
    let mut domain_proj = Vec::with_capacity(outer_cols.len());
    for outer_col in outer_cols {
        let fresh_col = next_unique_name(aliases, used_names, "__sail_domain_col");
        domain_proj.push(Expr::Column(outer_col.clone()).alias(&fresh_col));
        outer_to_domain.insert(
            outer_col,
            Column::new(Some(domain_alias.clone()), fresh_col),
        );
    }

    let domain_plan = LogicalPlanBuilder::from(clean_outer)
        .project(domain_proj)?
        .alias(domain_alias)?
        .build()?;

    let mut semi_conjuncts = Vec::with_capacity(candidate_conjuncts.len());
    for conjunct in candidate_conjuncts {
        let mut ok = true;
        let rewritten = conjunct
            .transform_up(|e| match e {
                Expr::Column(col) => {
                    if host_schema.has_column(&col) {
                        Ok(Transformed::no(Expr::Column(col)))
                    } else if host_schema
                        .fields()
                        .iter()
                        .filter(|f| f.name() == &col.name)
                        .count()
                        == 1
                        && let Some(idx) = host_schema.index_of_column_by_name(None, &col.name)
                    {
                        let (q, f) = host_schema.qualified_field(idx);
                        Ok(Transformed::yes(Expr::Column(Column::new(
                            q.cloned(),
                            f.name().clone(),
                        ))))
                    } else {
                        ok = false;
                        Ok(Transformed::no(Expr::Column(col)))
                    }
                }
                Expr::OuterReferenceColumn(_, outer_col) => match outer_to_domain.get(&outer_col) {
                    Some(dom_col) => Ok(Transformed::yes(Expr::Column(dom_col.clone()))),
                    None => {
                        ok = false;
                        Ok(Transformed::no(Expr::Column(outer_col)))
                    }
                },
                other => Ok(Transformed::no(other)),
            })?
            .data;
        if ok {
            semi_conjuncts.push(rewritten);
        }
    }

    let applied_count = semi_conjuncts.len();
    let Some(semi_filter) = conjunction(semi_conjuncts) else {
        return Ok((host_input, 0));
    };

    let joined = LogicalPlanBuilder::from(host_input)
        .join_on(domain_plan, JoinType::LeftSemi, Some(semi_filter))?
        .build()?;
    Ok((joined, applied_count))
}

pub(crate) fn plan_contains_scalar_subquery_to_rewrite(
    plan: &LogicalPlan,
    physical_uncorrelated: bool,
) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            if contains_scalar_subquery_to_rewrite(expr, physical_uncorrelated) {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

fn scope_has_nested_subquery_host_to_restrict(
    plan: &LogicalPlan,
    physical_uncorrelated: bool,
) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let LogicalPlan::Join(join) = node
            && matches!(join.join_type, JoinType::Inner | JoinType::Left)
            && extract_lateral_subquery_ref(join.right.as_ref()).is_some_and(|sq| {
                (!sq.outer_ref_columns.is_empty() || holds_scope_outer_reference(&sq.subquery))
                    && plan_contains_scalar_subquery_to_rewrite(&sq.subquery, physical_uncorrelated)
            })
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(|expr| {
            expr.apply(|sub| {
                if let Expr::ScalarSubquery(sq) = sub
                    && (!physical_uncorrelated || !sq.outer_ref_columns.is_empty())
                    && plan_contains_scalar_subquery_to_rewrite(&sq.subquery, physical_uncorrelated)
                {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}

/// Returns true if the expression contains a scalar subquery that this rule
/// should rewrite to a join.
///
/// When `enable_physical_uncorrelated_scalar_subquery` is true (the default) only
/// correlated scalar subqueries are rewritten — uncorrelated ones are handled
/// by the physical planner via `ScalarSubqueryExec`. When it is false, all
/// scalar subqueries (correlated and uncorrelated) are rewritten.
pub(crate) fn contains_scalar_subquery_to_rewrite(
    expr: &Expr,
    physical_uncorrelated: bool,
) -> bool {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::ScalarSubquery(sq)
                if !physical_uncorrelated || !sq.outer_ref_columns.is_empty()
        ))
    })
    .unwrap_or(false)
}

/// Takes a query like:
///
/// ```text
/// select id from customers where balance >
///     (select avg(total) from orders where orders.c_id = customers.id)
/// ```
///
/// and optimizes it into:
///
/// ```text
/// select c.id from customers c
/// left join (select c_id, avg(total) from orders group by c_id) o
/// on o.c_id = c.id
/// where c.balance > o."avg(total)"
/// ```
///
/// When [`datafusion_common::config::OptimizerOptions::enable_physical_uncorrelated_scalar_subquery`] is
/// false, this function also handles uncorrelated scalar subqueries, rewriting
/// them as a `Left Join: Filter: Boolean(true)` instead of leaving them for
/// `ScalarSubqueryExec`.
///
/// # Arguments
///
/// * `subquery_plan` - The scalar subquery plan to rewrite (correlated, or
///   uncorrelated when `enable_physical_uncorrelated_scalar_subquery` is false).
/// * `outer_input` - The outer plan that the decorrelated subquery is
///   left-joined onto — the input of the `Filter` or `Projection` node
///   that contained the subquery.
/// * `domain_outer` - The immutable pre-join outer domain snapshot (including
///   any deterministic ancestor/local domain guards) used to restrict nested
///   subquery hosts inside the decorrelated subquery.
/// * `subquery_alias` - The unique alias assigned to the decorrelated
///   subquery; used both to qualify the join condition and to produce
///   column references for the caller to substitute.
///
/// Returns `Ok(None)` if the subquery cannot be decorrelated. On success,
/// returns the rewritten outer plan and a map from each count-bug-affected
/// column to its `CASE WHEN __always_true IS NULL THEN ... END` compensation
/// expression, which the caller must substitute into any expression that
/// references those columns.
fn build_join(
    subquery_plan: &LogicalPlan,
    outer_input: &LogicalPlan,
    domain_outer: &LogicalPlan,
    subquery_alias: &str,
    physical_uncorrelated: bool,
    peel_cardinality_wrapper: bool,
    alias_gen: &AliasGenerator,
    used_names: &mut HashSet<String>,
) -> Result<Option<(LogicalPlan, HashMap<Column, Expr>)>> {
    // `build_join` also handles uncorrelated scalar subqueries (as a left
    // join with `Boolean(true)`) when the
    // `enable_physical_uncorrelated_scalar_subquery` option is disabled.
    let mut pull_up = PullUpCorrelatedExpr::new().with_need_handle_count_bug(true);
    let Ok(decorrelated_subquery) = subquery_plan.clone().rewrite(&mut pull_up).data() else {
        return Ok(None);
    };
    if !pull_up.can_pull_up {
        return Ok(None);
    }

    let collected_count_expr_map = pull_up
        .collected_count_expr_map
        .get(&decorrelated_subquery)
        .cloned();
    let decorrelated_subquery = restrict_nested_subquery_hosts_to_outer_domain(
        decorrelated_subquery,
        domain_outer,
        &pull_up.join_filters,
        physical_uncorrelated,
        peel_cardinality_wrapper,
        alias_gen,
        used_names,
    )?;

    let mut indicator_name = UN_MATCHED_ROW_INDICATOR.to_string();
    let decorrelated_subquery = if outer_input
        .schema()
        .iter()
        .any(|(q, f)| q.is_none() && f.name() == UN_MATCHED_ROW_INDICATOR)
        && decorrelated_subquery
            .schema()
            .has_column_with_unqualified_name(UN_MATCHED_ROW_INDICATOR)
    {
        indicator_name = next_unique_name(alias_gen, used_names, UN_MATCHED_ROW_INDICATOR);
        let proj_exprs: Vec<Expr> = decorrelated_subquery
            .schema()
            .iter()
            .map(|(q, f)| {
                let col = Expr::Column(Column::new(q.cloned(), f.name().clone()));
                if f.name() == UN_MATCHED_ROW_INDICATOR {
                    col.alias_qualified(q.cloned(), indicator_name.clone())
                } else {
                    col
                }
            })
            .collect();
        LogicalPlanBuilder::from(decorrelated_subquery)
            .project(proj_exprs)?
            .build()?
    } else {
        decorrelated_subquery
    };

    let aliased_subquery = LogicalPlanBuilder::from(decorrelated_subquery)
        .alias(subquery_alias.to_string())?
        .build()?;

    let join_filter_opt = build_join_filter(
        pull_up.join_filters,
        pull_up.correlated_subquery_cols_map.values().flatten(),
        subquery_alias,
    )?;

    // When pull-up did not extract any usable join keys (a correlated subquery
    // whose predicate references only outer columns), fall back to `ON true`:
    // the decorrelated subquery still yields at most one row per outer row
    // because its aggregate is grouped by the (empty) set of correlated inner
    // columns.
    let join_filter = join_filter_opt.or_else(|| Some(lit(true)));

    let new_plan = LogicalPlanBuilder::from(outer_input.clone())
        .join_on(aliased_subquery, JoinType::Left, join_filter)?
        .build()?;

    // Add count-bug compensation for each of the subquery's projected
    // expressions that yield non-NULL values on empty input. We wrap each
    // such expression in a CASE that substitutes the empty-input value
    // when the LEFT JOIN produced synthetic right-side NULLs (no inner
    // row matched), and uses the actual right-side value (which may
    // itself be NULL) otherwise.
    let mut compensation_exprs = HashMap::new();
    if let Some(expr_map) = collected_count_expr_map {
        // No session timezone: this builds a *searched* `CASE WHEN`, so the
        // `CASE expr WHEN` comparison rule never applies, and the only type
        // introduced is the untyped `Null` of the HAVING arm. The expressions
        // themselves come from a plan `TypeCoercion` has already coerced.
        let mut expr_rewrite = TypeCoercionRewriter::new(new_plan.schema());
        let having_arm = pull_up
            .pull_up_having_expr
            .as_ref()
            .map(|f| (not(f.clone()), lit(ScalarValue::Null)));
        for (name, result) in expr_map {
            if expr_contains_correlated_subquery(&result) {
                return Ok(None);
            }
            if !expr_contains_any_subquery(&result)
                && evaluates_to_null(result.clone(), result.column_refs())?
            {
                // Aggregates whose empty-input value is NULL (max/min/sum/…)
                // need no compensation: the LEFT JOIN already produces NULL
                // for unmatched outer rows.
                continue;
            }

            let indicator_col = Column::new(Some(subquery_alias), indicator_name.as_str());
            // Qualify with the subquery alias to avoid ambiguity when the
            // outer table has a column with the same name as the aggregate.
            let value_col = Column::new(Some(subquery_alias), name);

            let mut builder = when(Expr::Column(indicator_col).is_null(), result);
            if let Some((when_expr, then_expr)) = &having_arm {
                builder = builder.when(when_expr.clone(), then_expr.clone());
            }
            let compensation_expr = builder.otherwise(Expr::Column(value_col.clone()))?;
            compensation_exprs.insert(
                value_col,
                compensation_expr.rewrite(&mut expr_rewrite).data()?,
            );
        }
    }

    Ok(Some((new_plan, compensation_exprs)))
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/decorrelate.rs#L1207-L1222
/// Combines join filters and qualifies their inner columns with the subquery alias.
///
/// Aliasing must precede stripping outer references so inner and outer columns
/// with the same qualified name remain distinguishable.
fn build_join_filter<'a>(
    join_filters: Vec<Expr>,
    correlated_cols: impl IntoIterator<Item = &'a Column>,
    subquery_alias: &str,
) -> Result<Option<Expr>> {
    let correlated_cols = correlated_cols
        .into_iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    conjunction(join_filters)
        .map(|filter| {
            replace_qualified_name(filter, &correlated_cols, subquery_alias)
                .map(strip_outer_reference)
        })
        .transpose()
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/utils.rs#L146-L158
fn replace_qualified_name(
    expr: Expr,
    cols: &BTreeSet<Column>,
    subquery_alias: &str,
) -> Result<Expr> {
    let alias_cols: Vec<Column> = cols
        .iter()
        .map(|col| Column::new(Some(subquery_alias), &col.name))
        .collect();
    let replace_map: HashMap<&Column, &Column> = cols.iter().zip(alias_cols.iter()).collect();

    replace_col(expr, &replace_map)
}
// SPDX-SnippetEnd
