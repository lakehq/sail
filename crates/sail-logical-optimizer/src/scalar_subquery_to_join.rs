// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/scalar_subquery_to_join.rs

//! [`ScalarSubqueryToJoin`] rewriting scalar subquery filters and projections to `JOIN`s

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::functions_aggregate::{count, sum};
use datafusion::optimizer::decorrelate::{PullUpCorrelatedExpr, UN_MATCHED_ROW_INDICATOR};
use datafusion::optimizer::utils::evaluates_to_null;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, ScalarValue, plan_err};
use datafusion_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion_expr::expr_rewriter::{
    NamePreserver, create_col_from_scalar_expr, replace_col, strip_outer_reference,
};
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, Extension, Filter, Join, JoinType, Projection, SubqueryAlias, Window,
    check_subquery_expr,
};
use datafusion_expr::utils::{conjunction, find_out_reference_exprs, split_conjunction};
use datafusion_expr::{
    AggregateUDF, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarUDF, lit, not, when,
};
use sail_common_datafusion::min_max::min_max_agg::{Max, Min};
use sail_data_source::reuse::is_reusable_source;
use sail_function::aggregate::average::Avg;
use sail_function::aggregate::bit_and_or_xor::BitwiseOperation;
use sail_function::aggregate::bool_and_or::{BoolAnd, BoolOr};
use sail_function::aggregate::first_last::FirstValue;
use sail_function::scalar::misc::scalar_subquery_result::ScalarSubqueryResult;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_logical_plan::monotonic_id::MonotonicIdNode;
use sail_logical_plan::range::RangeNode;
use sail_logical_plan::repartition::ExplicitRepartitionNode;
use sail_logical_plan::schema_pivot::SchemaPivotNode;
use sail_logical_plan::seeded_random::SeededRandomNode;
use sail_logical_plan::shared_subplan::{SharedSubplanNode, SharedSubplanScanNode};
use sail_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};
use sail_logical_plan::spark_partition_id::SparkPartitionIdNode;

use crate::decorrelate_lateral_join::DecorrelateLateralJoin;
use crate::float_decimal_keys::restore_cast_keys;
use crate::push_down_filter::{
    aggregate_pushable_targets, ephemeral_row_id_determinants, push_down_scope_filters,
};
use crate::scalar_subquery_domain::{
    has_unreproducible_volatile_expression, is_shared_cached_uncorrelated_scalar_subquery,
};
use crate::scalar_subquery_keys::{
    SubqueryKind, apply_row_guarded_scalar_subquery, collect_plan_schema_names,
    collect_schema_names, expr_contains_any_subquery, expr_contains_correlated_subquery,
    extract_lateral_subquery_ref, holds_scope_outer_reference, next_unique_name, normalize_keys,
    normalize_lateral_subquery, plan_has_scope_aggregate, prepare_row_guarded_scalar_subquery,
    reserve_key_names, scalar_subquery_guarantees_single_row, scope_out_ref_exprs, strip_aliases,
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
            LogicalPlan::Join(mut join) => {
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
                    let mut left_changed = false;
                    if !holds_scope_outer_reference(&join.left)
                        && plan_contains_scalar_subquery_to_rewrite(
                            &join.left,
                            physical_uncorrelated,
                        )
                    {
                        let old_left_schema = Arc::clone(join.left.schema());
                        let left_res = self.rewrite_plan(
                            Arc::unwrap_or_clone(join.left),
                            &left_guards,
                            config,
                            physical_uncorrelated,
                            false,
                        )?;
                        left_changed = left_res.transformed;
                        join.left = Arc::new(left_res.data);
                        if left_changed && &old_left_schema != join.left.schema() {
                            join = match LogicalPlan::Join(join).recompute_schema()? {
                                LogicalPlan::Join(rebuilt) => rebuilt,
                                _ => return plan_err!("expected Join after recompute_schema"),
                            };
                        }
                    }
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
                        left_changed || normalized.transformed,
                    ));
                }
                Ok(Transformed::no(LogicalPlan::Join(join)))
            }
            LogicalPlan::Filter(mut filter) => {
                // Optimization: skip the rest of the rule and its copies if
                // there are no scalar subqueries this rule should rewrite
                if !contains_scalar_subquery_to_rewrite(&filter.predicate, physical_uncorrelated) {
                    return Ok(Transformed::no(LogicalPlan::Filter(filter)));
                }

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

                let mut input_changed = false;
                if !holds_scope_outer_reference(&filter.input)
                    && plan_contains_scalar_subquery_to_rewrite(
                        &filter.input,
                        physical_uncorrelated,
                    )
                {
                    let input_res = self.rewrite_plan(
                        Arc::unwrap_or_clone(filter.input),
                        &combined_guards,
                        config,
                        physical_uncorrelated,
                        false,
                    )?;
                    input_changed = input_res.transformed;
                    filter.input = Arc::new(input_res.data);
                }

                let mut used_names = HashSet::new();
                collect_plan_schema_names(&mut used_names, &filter.input);
                collect_schema_names(&mut used_names, filter.input.schema());
                let mut reserved = BTreeSet::new();
                reserve_key_names(&mut reserved, filter.input.schema());
                let mut domain_handle = OuterDomainHandle::try_new(
                    filter.input.as_ref().clone(),
                    &combined_guards,
                    physical_uncorrelated,
                )?;

                let Some(rewrite_expr) = rewrite_expr_scalar_subqueries(
                    filter.predicate.clone(),
                    &mut domain_handle,
                    config,
                    physical_uncorrelated,
                    &mut used_names,
                    &mut reserved,
                )?
                else {
                    // if we can't handle all of the subqueries then bail for now
                    return Ok(Transformed::new_transformed(
                        LogicalPlan::Filter(filter),
                        input_changed,
                    ));
                };

                // Preserve original schema as new Join might have more fields than what Filter & parents expect.
                let projection = filter.input.schema().columns().into_iter().map(Expr::from);
                let new_plan = LogicalPlanBuilder::from(domain_handle.main_input.clone())
                    .filter(rewrite_expr)?
                    .project(projection)?
                    .build()?;
                Ok(Transformed::yes(domain_handle.finish(new_plan)?))
            }
            LogicalPlan::Projection(mut projection) => {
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
                let mut input_changed = false;
                if !holds_scope_outer_reference(&projection.input)
                    && plan_contains_scalar_subquery_to_rewrite(
                        &projection.input,
                        physical_uncorrelated,
                    )
                {
                    let old_input_schema = Arc::clone(projection.input.schema());
                    let input_res = self.rewrite_plan(
                        Arc::unwrap_or_clone(projection.input),
                        &proj_domain_guards,
                        config,
                        physical_uncorrelated,
                        false,
                    )?;
                    input_changed = input_res.transformed;
                    projection.input = Arc::new(input_res.data);
                    if input_changed && &old_input_schema != projection.input.schema() {
                        projection = recompute_projection_schema(projection)?;
                    }
                }

                let mut used_names = HashSet::new();
                collect_plan_schema_names(&mut used_names, &projection.input);
                collect_schema_names(&mut used_names, &projection.schema);
                let mut reserved = BTreeSet::new();
                reserve_key_names(&mut reserved, &projection.schema);
                let mut domain_handle = OuterDomainHandle::try_new(
                    projection.input.as_ref().clone(),
                    &proj_domain_guards,
                    physical_uncorrelated,
                )?;

                let mut rewrite_exprs = Vec::with_capacity(projection.expr.len());
                for expr in &projection.expr {
                    if !contains_scalar_subquery_to_rewrite(expr, physical_uncorrelated) {
                        rewrite_exprs.push(expr.clone());
                        continue;
                    }
                    let Some(rewritten) = rewrite_expr_scalar_subqueries(
                        expr.clone(),
                        &mut domain_handle,
                        config,
                        physical_uncorrelated,
                        &mut used_names,
                        &mut reserved,
                    )?
                    else {
                        // if we can't handle all of the subqueries then bail for now
                        return Ok(Transformed::new_transformed(
                            LogicalPlan::Projection(projection),
                            input_changed,
                        ));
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
                let new_plan = LogicalPlanBuilder::from(domain_handle.main_input.clone())
                    .project(proj_exprs)?
                    .build()?;
                Ok(Transformed::yes(domain_handle.finish(new_plan)?))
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

fn remap_predicates_through_targets(
    preds: &[Expr],
    out_schema: &DFSchema,
    in_schema: &DFSchema,
    targets: &[Option<Expr>],
    allow_outer: bool,
) -> Result<Vec<Expr>> {
    if preds.is_empty() || out_schema.fields().len() != targets.len() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for pred in preds {
        if pred.is_volatile()
            || expr_contains_any_subquery(pred)
            || (!allow_outer && pred.contains_outer())
        {
            continue;
        }
        let mut ok = true;
        let mapped = pred
            .clone()
            .transform_down(|sub| {
                if !ok {
                    return Ok(Transformed::new(sub, false, TreeNodeRecursion::Stop));
                }
                match sub {
                    Expr::Column(col) => {
                        let idx = if allow_outer {
                            resolve_unique_column_index(out_schema, &col)
                        } else {
                            out_schema.index_of_column(&col).ok()
                        };
                        let Some(target) =
                            idx.and_then(|i| targets.get(i)).and_then(Option::as_ref)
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
            && !mapped.is_volatile()
            && !expr_contains_any_subquery(&mapped)
            && (allow_outer || !mapped.column_refs().is_empty())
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

fn projection_pushable_targets(proj: &Projection) -> Option<Vec<Option<Expr>>> {
    (proj.schema.fields().len() == proj.expr.len()).then(|| {
        proj.expr
            .iter()
            .map(|e| {
                let inner = strip_aliases(e);
                is_pure_scalar_target(inner).then(|| inner.clone())
            })
            .collect()
    })
}

fn subquery_alias_pushable_targets(sa: &SubqueryAlias) -> Option<Vec<Option<Expr>>> {
    let in_schema = sa.input.schema();
    (sa.schema.fields().len() == in_schema.fields().len()).then(|| {
        (0..in_schema.fields().len())
            .map(|idx| {
                let (q, f) = in_schema.qualified_field(idx);
                Some(Expr::Column(Column::new(q.cloned(), f.name().clone())))
            })
            .collect()
    })
}

fn remap_guards_through_projection(guards: &[Expr], proj: &Projection) -> Result<Vec<Expr>> {
    let Some(targets) = projection_pushable_targets(proj) else {
        return Ok(Vec::new());
    };
    remap_predicates_through_targets(guards, &proj.schema, proj.input.schema(), &targets, false)
}

fn remap_guards_through_aggregate(guards: &[Expr], agg: &Aggregate) -> Result<Vec<Expr>> {
    let Some(targets) = (!guards.is_empty())
        .then(|| aggregate_pushable_targets(agg, false))
        .flatten()
    else {
        return Ok(Vec::new());
    };
    remap_predicates_through_targets(guards, &agg.schema, agg.input.schema(), &targets, false)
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
    let Some(targets) = subquery_alias_pushable_targets(sa) else {
        return Ok(Vec::new());
    };
    remap_predicates_through_targets(guards, &sa.schema, sa.input.schema(), &targets, false)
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
            if any.is::<SharedSubplanNode>()
                && let [input, _subplan] = ext.node.inputs().as_slice()
            {
                return Ok(vec![
                    filter_guards_to_schema(domain_guards, input.schema()),
                    Vec::new(),
                ]);
            }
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

static NEXT_SHARED_SUBPLAN_ID: AtomicUsize = AtomicUsize::new(0);

pub(crate) struct OuterDomainHandle {
    pub(crate) main_input: LogicalPlan,
    pub(crate) domain_outer: LogicalPlan,
    pub(crate) domain_used: bool,
    shared: Option<(usize, String, Arc<LogicalPlan>)>,
}

impl OuterDomainHandle {
    pub(crate) fn try_new(
        outer_input: LogicalPlan,
        domain_guards: &[Expr],
        physical_uncorrelated: bool,
    ) -> Result<Self> {
        if holds_scope_outer_reference(&outer_input)
            || is_set_reproducible_plan(&outer_input, physical_uncorrelated)?
        {
            let domain_outer = filter_outer_domain_with_guards(&outer_input, domain_guards)?;
            return Ok(Self {
                main_input: outer_input,
                domain_outer,
                domain_used: false,
                shared: None,
            });
        }

        let id = NEXT_SHARED_SUBPLAN_ID.fetch_add(1, Ordering::Relaxed);
        let name = format!("__sail_shared_subplan_{id}");
        let scan = LogicalPlan::Extension(Extension {
            node: Arc::new(SharedSubplanScanNode::new(
                id,
                name.clone(),
                Arc::clone(outer_input.schema()),
            )),
        });
        let domain_outer = filter_outer_domain_with_guards(&scan, domain_guards)?;
        Ok(Self {
            main_input: scan,
            domain_outer,
            domain_used: false,
            shared: Some((id, name, Arc::new(outer_input))),
        })
    }

    pub(crate) fn finish(self, result_plan: LogicalPlan) -> Result<LogicalPlan> {
        let Some((id, name, subplan)) = self.shared else {
            return Ok(result_plan);
        };
        if self.domain_used {
            return Ok(LogicalPlan::Extension(Extension {
                node: Arc::new(SharedSubplanNode::new(
                    id,
                    name,
                    Arc::new(result_plan),
                    subplan,
                )),
            }));
        }
        result_plan
            .transform_up(|node| {
                if let LogicalPlan::Extension(ref ext) = node
                    && let Some(scan) = ext.node.as_any().downcast_ref::<SharedSubplanScanNode>()
                    && scan.id() == id
                {
                    return Ok(Transformed::yes(subplan.as_ref().clone()));
                }
                Ok(Transformed::no(node))
            })
            .data()
    }
}

fn recompute_projection_schema(projection: Projection) -> Result<Projection> {
    let old_schema = Arc::clone(&projection.schema);
    let rebuilt = Projection::try_new(projection.expr, projection.input)?;
    if rebuilt
        .schema
        .fields()
        .iter()
        .zip(old_schema.fields())
        .all(|(new_f, old_f)| new_f.metadata() == old_f.metadata())
    {
        return Ok(rebuilt);
    }
    let fields: Vec<_> = rebuilt
        .schema
        .iter()
        .zip(old_schema.fields())
        .map(|((q, new_f), old_f)| {
            let field = if new_f.metadata().is_empty() && !old_f.metadata().is_empty() {
                Arc::new(
                    new_f
                        .as_ref()
                        .clone()
                        .with_metadata(old_f.metadata().clone()),
                )
            } else {
                Arc::clone(new_f)
            };
            (q.cloned(), field)
        })
        .collect();
    let schema = DFSchema::new_with_metadata(fields, rebuilt.schema.metadata().clone())?
        .with_functional_dependencies(rebuilt.schema.functional_dependencies().clone())?;
    Projection::try_new_with_schema(rebuilt.expr, rebuilt.input, Arc::new(schema))
}

fn is_set_reproducible_aggregate(aggregate: &Aggregate) -> Result<bool> {
    if aggregate.group_expr.iter().any(Expr::is_volatile) {
        return Ok(false);
    }
    let schema = aggregate.input.schema();
    for expr in &aggregate.aggr_expr {
        if expr.is_volatile() {
            return Ok(false);
        }
        let mut reproducible = true;
        expr.apply(|sub| {
            let Expr::AggregateFunction(function) = sub else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let params = &function.params;
            reproducible = !params.args.iter().any(Expr::is_volatile)
                && !params.filter.as_deref().is_some_and(Expr::is_volatile)
                && is_set_reproducible_aggregate_func(&function.func, &params.args, schema)?;
            Ok(if reproducible {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })?;
        if !reproducible {
            return Ok(false);
        }
    }
    Ok(true)
}

fn is_set_reproducible_aggregate_func(
    udf: &AggregateUDF,
    args: &[Expr],
    schema: &DFSchema,
) -> Result<bool> {
    if udf == count::count_udaf().as_ref()
        || udf.inner().is::<BitwiseOperation>()
        || udf.inner().is::<BoolAnd>()
        || udf.inner().is::<BoolOr>()
    {
        return Ok(true);
    }

    if udf.inner().is::<Min>()
        || udf.inner().is::<Max>()
        || udf == sum::sum_udaf().as_ref()
        || udf.inner().is::<Avg>()
    {
        if args.is_empty() {
            return Ok(false);
        }
        for arg in args {
            let dt = arg.get_type(schema)?;
            if NormalizeFloatKeys::has_float(&dt) || (udf.inner().is::<Avg>() && dt.is_integer()) {
                return Ok(false);
            }
        }
        return Ok(true);
    }

    Ok(false)
}

fn is_ephemeral_row_id_aggregate(agg: &Aggregate) -> Result<bool> {
    let in_schema = agg.input.schema();
    let has_ephemeral_group_key =
        ephemeral_row_id_determinants(&agg.input).is_some_and(|(row_id_idx, _)| {
            agg.group_expr.iter().any(|g| {
                matches!(
                    strip_aliases(g),
                    Expr::Column(col) if in_schema.index_of_column(col).ok() == Some(row_id_idx)
                )
            })
        });
    if !has_ephemeral_group_key || agg.group_expr.iter().any(Expr::is_volatile) {
        return Ok(false);
    }
    for expr in &agg.aggr_expr {
        let mut ok = true;
        expr.apply(|sub| {
            let Expr::AggregateFunction(function) = sub else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let params = &function.params;
            let allowed = !params.args.iter().any(Expr::is_volatile)
                && !params.filter.as_deref().is_some_and(Expr::is_volatile)
                && (is_set_reproducible_aggregate_func(&function.func, &params.args, in_schema)?
                    || (function.func.inner().is::<FirstValue>()
                        && params.filter.is_none()
                        && params.order_by.is_empty()));
            ok = allowed;
            Ok(if ok {
                TreeNodeRecursion::Jump
            } else {
                TreeNodeRecursion::Stop
            })
        })?;
        if !ok {
            return Ok(false);
        }
    }
    Ok(true)
}

fn is_set_reproducible_plan(plan: &LogicalPlan, physical_uncorrelated: bool) -> Result<bool> {
    if has_unreproducible_volatile_expression(plan, false, physical_uncorrelated)? {
        return Ok(false);
    }
    let root_schema = plan.schema();
    let mut reproducible = true;
    plan.apply(|node| {
        let node_ok = match node {
            LogicalPlan::TableScan(scan) => {
                is_reusable_source(&scan.source) && scan.fetch.is_none()
            }
            LogicalPlan::Values(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::Distinct(Distinct::All(_)) => true,
            LogicalPlan::Sort(s) => s.fetch.is_none(),
            LogicalPlan::Aggregate(agg) => {
                is_set_reproducible_aggregate(agg)? || is_ephemeral_row_id_aggregate(agg)?
            }
            LogicalPlan::Extension(ext) => {
                let any = ext.node.as_any();
                any.is::<RangeNode>()
                    || any.is::<SchemaPivotNode>()
                    || any.is::<ExplicitRepartitionNode>()
                    || any
                        .downcast_ref::<RequiredSortNode>()
                        .is_some_and(|n| n.fetch().is_none())
                    || any
                        .downcast_ref::<SortWithinPartitionsNode>()
                        .is_some_and(|n| n.fetch().is_none())
                    || any.downcast_ref::<MonotonicIdNode>().is_some_and(|mono| {
                        mono.is_ephemeral_row_id()
                            && !root_schema.has_column_with_unqualified_name(mono.column_name())
                    })
            }
            _ => false,
        };
        if !node_ok {
            reproducible = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(|expr| {
            expr.apply(|sub| {
                let nested_plan = match sub {
                    Expr::ScalarSubquery(sq)
                        if !is_shared_cached_uncorrelated_scalar_subquery(
                            sq,
                            physical_uncorrelated,
                        ) =>
                    {
                        Some(sq.subquery.as_ref())
                    }
                    Expr::Exists(ex) => Some(ex.subquery.subquery.as_ref()),
                    Expr::InSubquery(insq) => Some(insq.subquery.subquery.as_ref()),
                    Expr::SetComparison(sc) => Some(sc.subquery.subquery.as_ref()),
                    _ => None,
                };
                if let Some(inner) = nested_plan
                    && !is_set_reproducible_plan(inner, physical_uncorrelated)?
                {
                    reproducible = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(if reproducible {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })?;
        Ok(if reproducible {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(reproducible)
}

fn rewrite_single_scalar_subquery(
    subquery: datafusion_expr::logical_plan::Subquery,
    has_cardinality_wrapper: bool,
    domain: &mut OuterDomainHandle,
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
                if domain.main_input.schema().has_column(col)
                    && domain.domain_outer.schema().has_column(col)
        )
    });
    if !all_outer_refs_in_scope {
        return Ok(Err(subquery));
    }

    if needs_guard {
        if holds_scope_outer_reference(&domain.main_input)
            || holds_scope_outer_reference(&domain.domain_outer)
        {
            return Ok(Err(subquery));
        }
        let prev_used = domain.domain_used;
        let cur_schema = Arc::clone(domain.main_input.schema());
        let Some(prepared) = prepare_row_guarded_scalar_subquery(
            candidate_plan,
            &cur_schema,
            config.alias_generator(),
            used_names,
            |decorrelated, join_filters, aliases, names| {
                restrict_nested_subquery_hosts_to_outer_domain(
                    decorrelated,
                    domain,
                    join_filters,
                    physical_uncorrelated,
                    has_cardinality_wrapper,
                    aliases,
                    names,
                )
            },
        )?
        else {
            domain.domain_used = prev_used;
            return Ok(Err(subquery));
        };
        let packed_col = Column::new_unqualified(prepared.packed_name.clone());
        domain.main_input = apply_row_guarded_scalar_subquery(
            domain.main_input.clone(),
            prepared,
            config.alias_generator(),
            used_names,
        )?;
        collect_schema_names(used_names, domain.main_input.schema());
        let wrapped =
            ScalarUDF::from(ScalarSubqueryResult::new()).call(vec![Expr::Column(packed_col)]);
        Ok(Ok(wrapped))
    } else {
        let scalar_expr = candidate_plan
            .head_output_expr()?
            .map_or(plan_err!("single expression required."), Ok)?;
        let subqry_alias = next_unique_name(config.alias_generator(), used_names, "__scalar_sq");
        let col = create_col_from_scalar_expr(&scalar_expr, subqry_alias.clone())?;
        let prev_used = domain.domain_used;
        let Some((optimized_subquery, compensation_exprs)) = build_join(
            &candidate_plan,
            domain,
            &subqry_alias,
            physical_uncorrelated,
            has_cardinality_wrapper,
            config.alias_generator(),
            used_names,
        )?
        else {
            domain.domain_used = prev_used;
            return Ok(Err(subquery));
        };
        domain.main_input = optimized_subquery;
        collect_schema_names(used_names, domain.main_input.schema());
        let replacement = compensation_exprs
            .get(&col)
            .cloned()
            .unwrap_or_else(|| Expr::Column(col));
        Ok(Ok(replacement))
    }
}

fn rewrite_expr_scalar_subqueries(
    expr: Expr,
    domain: &mut OuterDomainHandle,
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
                    domain,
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
                    domain,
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
    domain: &mut OuterDomainHandle,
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
        || holds_scope_outer_reference(&domain.domain_outer)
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

    let root_conjuncts = canonicalize_outer_conjuncts(
        join_filters,
        decorrelated.schema(),
        domain.domain_outer.schema(),
    )?;
    if root_conjuncts.is_empty() {
        return Ok(decorrelated);
    }

    fn restrict_lowest(
        node: LogicalPlan,
        domain: &mut OuterDomainHandle,
        conjuncts: &[Expr],
        total_outer_conjuncts: usize,
        physical_uncorrelated: bool,
        aliases: &AliasGenerator,
        used_names: &mut HashSet<String>,
    ) -> Result<(LogicalPlan, bool)> {
        if conjuncts.is_empty() || matches!(node, LogicalPlan::Subquery(_)) {
            return Ok((node, false));
        }
        let child_conjuncts = child_outer_conjuncts_for_plan(&node, conjuncts)?;
        let mut child_idx = 0usize;
        let mut checked_children = 0usize;
        let mut all_checked_fully_restricted = true;
        let mut any_child_transformed = false;
        let node = node
            .map_children(|child| {
                let cur_idx = child_idx;
                child_idx += 1;
                if !plan_contains_scalar_subquery_to_rewrite(&child, physical_uncorrelated) {
                    return Ok(Transformed::no(child));
                }
                checked_children += 1;
                let for_child = child_conjuncts.get(cur_idx).map_or(&[][..], Vec::as_slice);
                if for_child.is_empty() {
                    all_checked_fully_restricted = false;
                    return Ok(Transformed::no(child));
                }
                let old_schema = Arc::clone(child.schema());
                let (new_child, fully_restricted) = restrict_lowest(
                    child,
                    domain,
                    for_child,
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
                    &domain.domain_outer,
                    conjuncts,
                    aliases,
                    used_names,
                )?;
                domain.domain_used |= applied > 0;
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
                let proj_input_conjuncts =
                    remap_outer_conjuncts_through_projection(conjuncts, &proj)?;
                if proj_input_conjuncts.is_empty() {
                    return Ok((
                        LogicalPlan::Projection(proj),
                        any_child_transformed && child_fully_restricted,
                    ));
                }
                let (restricted, applied) = build_outer_domain_semi_join(
                    Arc::unwrap_or_clone(proj.input),
                    &domain.domain_outer,
                    &proj_input_conjuncts,
                    aliases,
                    used_names,
                )?;
                domain.domain_used |= applied > 0;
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
        domain,
        &root_conjuncts,
        total_outer_conjuncts,
        physical_uncorrelated,
        aliases,
        used_names,
    )?
    .0)
}

fn resolve_unique_column_index(schema: &DFSchema, col: &Column) -> Option<usize> {
    if let Ok(idx) = schema.index_of_column(col) {
        return Some(idx);
    }
    (schema
        .fields()
        .iter()
        .filter(|f| f.name() == &col.name)
        .count()
        == 1)
        .then(|| schema.index_of_column_by_name(None, &col.name))
        .flatten()
}

fn canonicalize_outer_conjunct_to_schema(
    conjunct: &Expr,
    schema: &DFSchema,
) -> Result<Option<Expr>> {
    if conjunct.is_volatile() || expr_contains_any_subquery(conjunct) {
        return Ok(None);
    }
    let mut ok = true;
    let rewritten = conjunct
        .clone()
        .transform_up(|e| match e {
            Expr::Column(col) => {
                if schema.has_column(&col) {
                    Ok(Transformed::no(Expr::Column(col)))
                } else if let Some(idx) = resolve_unique_column_index(schema, &col) {
                    let (q, f) = schema.qualified_field(idx);
                    Ok(Transformed::yes(Expr::Column(Column::new(
                        q.cloned(),
                        f.name().clone(),
                    ))))
                } else {
                    ok = false;
                    Ok(Transformed::no(Expr::Column(col)))
                }
            }
            other => Ok(Transformed::no(other)),
        })?
        .data;
    Ok(ok.then_some(rewritten))
}

fn canonicalize_outer_conjuncts(
    join_filters: &[Expr],
    schema: &DFSchema,
    outer_schema: &DFSchema,
) -> Result<Vec<Expr>> {
    let mut out = Vec::new();
    for filter_expr in join_filters {
        for conjunct in split_conjunction(filter_expr) {
            let out_refs = find_out_reference_exprs(conjunct);
            if out_refs.is_empty()
                || !out_refs.iter().all(|r| {
                    matches!(
                        r,
                        Expr::OuterReferenceColumn(_, col) if outer_schema.has_column(col)
                    )
                })
            {
                continue;
            }
            if let Some(canon) = canonicalize_outer_conjunct_to_schema(conjunct, schema)?
                && !out.contains(&canon)
            {
                out.push(canon);
            }
        }
    }
    Ok(out)
}

fn filter_outer_conjuncts_to_schema(conjuncts: &[Expr], schema: &DFSchema) -> Result<Vec<Expr>> {
    let mut out = Vec::new();
    for conjunct in conjuncts {
        if let Some(canon) = canonicalize_outer_conjunct_to_schema(conjunct, schema)?
            && !out.contains(&canon)
        {
            out.push(canon);
        }
    }
    Ok(out)
}

fn remap_outer_conjuncts_through_projection(
    conjuncts: &[Expr],
    proj: &Projection,
) -> Result<Vec<Expr>> {
    let Some(targets) = projection_pushable_targets(proj) else {
        return Ok(Vec::new());
    };
    remap_predicates_through_targets(conjuncts, &proj.schema, proj.input.schema(), &targets, true)
}

fn remap_outer_conjuncts_through_subquery_alias(
    conjuncts: &[Expr],
    sa: &SubqueryAlias,
) -> Result<Vec<Expr>> {
    let Some(targets) = subquery_alias_pushable_targets(sa) else {
        return Ok(Vec::new());
    };
    remap_predicates_through_targets(conjuncts, &sa.schema, sa.input.schema(), &targets, true)
}

fn remap_outer_conjuncts_through_aggregate(
    conjuncts: &[Expr],
    agg: &Aggregate,
) -> Result<Vec<Expr>> {
    let Some(targets) = (!conjuncts.is_empty())
        .then(|| aggregate_pushable_targets(agg, false))
        .flatten()
    else {
        return Ok(Vec::new());
    };
    remap_predicates_through_targets(conjuncts, &agg.schema, agg.input.schema(), &targets, true)
}

fn child_outer_conjuncts_for_plan(
    plan: &LogicalPlan,
    conjuncts: &[Expr],
) -> Result<Vec<Vec<Expr>>> {
    match plan {
        LogicalPlan::Filter(f) => Ok(vec![filter_outer_conjuncts_to_schema(
            conjuncts,
            f.input.schema(),
        )?]),
        LogicalPlan::Projection(p) => Ok(vec![remap_outer_conjuncts_through_projection(
            conjuncts, p,
        )?]),
        LogicalPlan::SubqueryAlias(sa) => Ok(vec![remap_outer_conjuncts_through_subquery_alias(
            conjuncts, sa,
        )?]),
        LogicalPlan::Sort(s) if s.fetch.is_none() => Ok(vec![filter_outer_conjuncts_to_schema(
            conjuncts,
            s.input.schema(),
        )?]),
        LogicalPlan::Repartition(r) => Ok(vec![filter_outer_conjuncts_to_schema(
            conjuncts,
            r.input.schema(),
        )?]),
        LogicalPlan::Distinct(Distinct::All(input)) => Ok(vec![filter_outer_conjuncts_to_schema(
            conjuncts,
            input.schema(),
        )?]),
        LogicalPlan::Aggregate(agg) => Ok(vec![remap_outer_conjuncts_through_aggregate(
            conjuncts, agg,
        )?]),
        LogicalPlan::Window(w) => {
            let part_indices = common_window_partition_indices(w);
            let in_schema = w.input.schema();
            let filtered = filter_outer_conjuncts_to_schema(conjuncts, in_schema)?
                .into_iter()
                .filter(|c| {
                    c.column_refs().into_iter().all(|col| {
                        in_schema
                            .index_of_column(col)
                            .is_ok_and(|idx| part_indices.contains(&idx))
                    })
                })
                .collect();
            Ok(vec![filtered])
        }
        LogicalPlan::Extension(ext) => {
            let any = ext.node.as_any();
            if any.is::<SharedSubplanNode>()
                && let [input, _subplan] = ext.node.inputs().as_slice()
            {
                return Ok(vec![
                    filter_outer_conjuncts_to_schema(conjuncts, input.schema())?,
                    Vec::new(),
                ]);
            }
            let can_push = any.is::<SparkPartitionIdNode>()
                || any.is::<ExplicitRepartitionNode>()
                || any
                    .downcast_ref::<MonotonicIdNode>()
                    .is_some_and(MonotonicIdNode::is_ephemeral_row_id)
                || any
                    .downcast_ref::<RequiredSortNode>()
                    .is_some_and(|n| n.fetch().is_none())
                || any
                    .downcast_ref::<SortWithinPartitionsNode>()
                    .is_some_and(|n| n.fetch().is_none());
            if can_push && let [input] = ext.node.inputs().as_slice() {
                Ok(vec![filter_outer_conjuncts_to_schema(
                    conjuncts,
                    input.schema(),
                )?])
            } else {
                Ok(Vec::new())
            }
        }
        LogicalPlan::Join(join) => {
            let left_len = join.left.schema().fields().len();
            let left_only = || -> Vec<Expr> {
                conjuncts
                    .iter()
                    .filter(|c| {
                        !c.is_volatile()
                            && !expr_contains_any_subquery(c)
                            && c.column_refs().into_iter().all(|col| {
                                resolve_unique_column_index(&join.schema, col)
                                    .is_some_and(|idx| idx < left_len)
                                    && join.left.schema().has_column(col)
                            })
                    })
                    .cloned()
                    .collect()
            };
            let right_only = || -> Vec<Expr> {
                conjuncts
                    .iter()
                    .filter(|c| {
                        !c.is_volatile()
                            && !expr_contains_any_subquery(c)
                            && c.column_refs().into_iter().all(|col| {
                                let ok_in_join = if matches!(
                                    join.join_type,
                                    JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark
                                ) {
                                    resolve_unique_column_index(&join.schema, col).is_some()
                                } else {
                                    resolve_unique_column_index(&join.schema, col)
                                        .is_some_and(|idx| idx >= left_len)
                                };
                                ok_in_join && join.right.schema().has_column(col)
                            })
                    })
                    .cloned()
                    .collect()
            };
            match join.join_type {
                JoinType::Inner => Ok(vec![left_only(), right_only()]),
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                    Ok(vec![left_only(), Vec::new()])
                }
                JoinType::Right
                | JoinType::RightSemi
                | JoinType::RightAnti
                | JoinType::RightMark => Ok(vec![Vec::new(), right_only()]),
                _ => Ok(Vec::new()),
            }
        }
        _ => Ok(Vec::new()),
    }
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
/// * `domain` - The outer join spine and immutable pre-join outer domain
///   snapshot (including any deterministic ancestor/local domain guards) used
///   to restrict nested subquery hosts inside the decorrelated subquery.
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
    domain: &mut OuterDomainHandle,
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
        domain,
        &pull_up.join_filters,
        physical_uncorrelated,
        peel_cardinality_wrapper,
        alias_gen,
        used_names,
    )?;

    let mut indicator_name = UN_MATCHED_ROW_INDICATOR.to_string();
    let decorrelated_subquery = if domain
        .main_input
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

    let new_plan = LogicalPlanBuilder::from(domain.main_input.clone())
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
