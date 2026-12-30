// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/scalar_subquery_to_join.rs

//! [`ScalarSubqueryToJoin`] rewriting scalar subquery filters and projections to `JOIN`s

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::optimizer::decorrelate::{PullUpCorrelatedExpr, UN_MATCHED_ROW_INDICATOR};
use datafusion::optimizer::utils::evaluates_to_null;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result, ScalarValue, plan_err};
use datafusion_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion_expr::expr_rewriter::{
    NamePreserver, create_col_from_scalar_expr, replace_col, strip_outer_reference,
};
use datafusion_expr::logical_plan::{Filter, JoinType, check_subquery_expr};
use datafusion_expr::utils::{conjunction, find_out_reference_exprs, split_conjunction};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, lit, not, when};
use sail_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;

use crate::decorrelate_lateral_join::DecorrelateLateralJoin;
use crate::float_decimal_keys::restore_cast_keys;
use crate::push_down_filter::push_down_scope_filters;
use crate::scalar_subquery_keys::{
    SubqueryKind, apply_row_guarded_scalar_subquery, collect_plan_schema_names,
    collect_schema_names, expr_contains_any_subquery, expr_contains_correlated_subquery,
    extract_lateral_subquery_ref, holds_scope_outer_reference, next_unique_name, normalize_keys,
    normalize_lateral_subquery, plan_has_scope_aggregate, plan_has_volatile_expr,
    prepare_row_guarded_scalar_subquery, reserve_key_names, scalar_subquery_guarantees_single_row,
    scope_out_ref_exprs,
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
        let step1 = self.rewrite_node(plan, config, physical_uncorrelated)?;
        changed |= step1.transformed;
        let step2 =
            self.rewrite_remaining_expr_subqueries(step1.data, config, physical_uncorrelated)?;
        changed |= step2.transformed;
        let child_filters_pushed = scope_filters_pushed && !step1.transformed;
        let mut child_schema_changed = false;
        let step3 = step2.data.map_children(|child| {
            if !plan_contains_scalar_subquery_to_rewrite(&child, physical_uncorrelated) {
                return Ok(Transformed::no(child));
            }
            let old_schema = Arc::clone(child.schema());
            let res =
                self.rewrite_plan(child, config, physical_uncorrelated, child_filters_pushed)?;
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
                    let orig_cols: Vec<Expr> = join
                        .schema
                        .iter()
                        .map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name().clone())))
                        .collect();
                    let orig_len = orig_cols.len();
                    let normalized = normalize_lateral_subquery(LogicalPlan::Join(join), config)?;
                    let decorrelated =
                        DecorrelateLateralJoin::new().rewrite(normalized.data, config)?;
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
                let domain_guards: Vec<Expr> = split_conjunction(&filter.predicate)
                    .into_iter()
                    .filter(|c| !c.is_volatile() && !expr_contains_any_subquery(c))
                    .cloned()
                    .collect();

                let Some(rewrite_expr) = rewrite_expr_scalar_subqueries(
                    filter.predicate.clone(),
                    &mut cur_input,
                    &domain_guards,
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
                        &[],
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
        self.rewrite_plan(plan, config, physical_uncorrelated, false)
    }

    fn name(&self) -> &str {
        "scalar_subquery_to_join"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }
}

fn filter_outer_domain_with_guards(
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

fn rewrite_single_scalar_subquery(
    subquery: datafusion_expr::logical_plan::Subquery,
    has_cardinality_wrapper: bool,
    cur_input: &mut LogicalPlan,
    domain_guards: &[Expr],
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
            Expr::OuterReferenceColumn(_, col) if cur_input.schema().has_column(col)
        )
    });
    if !all_outer_refs_in_scope {
        return Ok(Err(subquery));
    }

    if needs_guard {
        if holds_scope_outer_reference(cur_input) {
            return Ok(Err(subquery));
        }
        let outer_snapshot = filter_outer_domain_with_guards(cur_input, domain_guards)?;
        let Some(prepared) = prepare_row_guarded_scalar_subquery(
            candidate_plan,
            cur_input.schema(),
            config.alias_generator(),
            used_names,
            |decorrelated, join_filters, aliases, names| {
                restrict_nested_subquery_hosts_to_outer_domain(
                    decorrelated,
                    &outer_snapshot,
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
            domain_guards,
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
    domain_guards: &[Expr],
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
                    domain_guards,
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
                    domain_guards,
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
        || plan_has_volatile_expr(outer_input)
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

    let domain_plan = LogicalPlanBuilder::from(outer_input.clone())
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
    domain_guards: &[Expr],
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
    let domain_outer = filter_outer_domain_with_guards(outer_input, domain_guards)?;
    let decorrelated_subquery = restrict_nested_subquery_hosts_to_outer_domain(
        decorrelated_subquery,
        &domain_outer,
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
