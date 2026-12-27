// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileScanConfig, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, IsNotNullExpr, IsNullExpr, Literal, NegativeExpr, NotExpr,
};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec, SymmetricHashJoinExec,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use sail_common_datafusion::fallibility::{
    PhysicalColumnResolver, physical_expr_can_fail_with, physical_expr_is_volatile,
};
use sail_common_datafusion::input_file::InputFileMetadataSource;
use sail_common_datafusion::session::time_zone::session_ansi_mode;
use sail_common_datafusion::udf::{sail_barrier_order_physical, strip_sail_barriers_physical};
use sail_physical_plan::streaming::filter::StreamFilterExec;

use crate::projection_pushdown::physical_fallibility_overrides;

#[derive(Debug)]
pub struct PostFilterPushdown;

impl PhysicalOptimizerRule for PostFilterPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = config.clone();
        if plan.exists(|node| {
            Ok(node
                .downcast_ref::<AggregateExec>()
                .is_some_and(|aggregate| {
                    aggregate.aggr_expr().len() > 1
                        && !aggregate.dynamic_expressions_produced().is_empty()
                }))
        })? {
            // A NULL-only partition can reset DataFusion's shared MIN bound to NULL.
            // Omitting that bound from a multi-aggregate filter can prune unread minima.
            // TODO: When upgrading to DataFusion 56, verify whether this issue is fixed before
            // removing the workaround: https://github.com/apache/datafusion/issues/25147
            config.optimizer.enable_aggregate_dynamic_filter_pushdown = false;
        }
        let plan = FilterPushdown::new_post_optimization().optimize(plan, &config)?;
        let plan = unwrap_barriers_and_lower_short_circuits(plan, &config)?;
        crate::mixed_numeric::specialize(plan, &config)
    }

    fn name(&self) -> &str {
        "FilterPushdown(Post)"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn phys_lit_bool(v: Option<bool>) -> Arc<dyn PhysicalExpr> {
    Arc::new(Literal::new(ScalarValue::Boolean(v)))
}

fn is_phys_bool_null_literal(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>()
        .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(None)))
}

fn is_phys_is_not_false_of(cond: &Arc<dyn PhysicalExpr>, target: &Arc<dyn PhysicalExpr>) -> bool {
    let Some(bin) = cond.downcast_ref::<BinaryExpr>() else {
        return false;
    };
    *bin.op() == Operator::IsDistinctFrom
        && ((bin.left().eq(target)
            && bin
                .right()
                .downcast_ref::<Literal>()
                .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false)))))
            || (bin.right().eq(target)
                && bin
                    .left()
                    .downcast_ref::<Literal>()
                    .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false))))))
}

fn is_phys_is_not_true_of(cond: &Arc<dyn PhysicalExpr>, target: &Arc<dyn PhysicalExpr>) -> bool {
    let Some(bin) = cond.downcast_ref::<BinaryExpr>() else {
        return false;
    };
    *bin.op() == Operator::IsDistinctFrom
        && ((bin.left().eq(target)
            && bin
                .right()
                .downcast_ref::<Literal>()
                .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(true)))))
            || (bin.right().eq(target)
                && bin
                    .left()
                    .downcast_ref::<Literal>()
                    .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(true))))))
}

fn matches_phys_negated_guard_3vl(
    when_expr: &Arc<dyn PhysicalExpr>,
    guard: &Arc<dyn PhysicalExpr>,
) -> bool {
    if let Some(not_e) = when_expr.downcast_ref::<NotExpr>() {
        return not_e.arg().eq(guard);
    }
    if let Some(is_null) = when_expr.downcast_ref::<IsNullExpr>() {
        return guard
            .downcast_ref::<IsNotNullExpr>()
            .is_some_and(|g| g.arg().eq(is_null.arg()));
    }
    if let Some(is_not_null) = when_expr.downcast_ref::<IsNotNullExpr>() {
        return guard
            .downcast_ref::<IsNullExpr>()
            .is_some_and(|g| g.arg().eq(is_not_null.arg()));
    }
    if let Some(case_e) = when_expr.downcast_ref::<CaseExpr>()
        && case_e.expr().is_none()
        && case_e.when_then_expr().len() == 1
        && let Some((w, t)) = case_e.when_then_expr().first()
        && let Some(else_e) = case_e.else_expr()
    {
        if t.downcast_ref::<Literal>()
            .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(true))))
        {
            return matches_phys_negated_guard_3vl(w, guard)
                || matches_phys_negated_guard_3vl(else_e, guard);
        }
        if let Some(bin) = t.downcast_ref::<BinaryExpr>()
            && *bin.op() == Operator::Or
            && else_e
                .downcast_ref::<Literal>()
                .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(true))))
            && is_phys_is_not_true_of(w, bin.left())
        {
            return matches_phys_negated_guard_3vl(bin.left(), guard)
                || matches_phys_negated_guard_3vl(bin.right(), guard);
        }
        return false;
    }
    let Some(bin) = when_expr.downcast_ref::<BinaryExpr>() else {
        return false;
    };
    if *bin.op() == Operator::Or {
        return matches_phys_negated_guard_3vl(bin.left(), guard)
            || matches_phys_negated_guard_3vl(bin.right(), guard);
    }
    *bin.op() == Operator::IsNotDistinctFrom
        && ((bin.left().eq(guard)
            && bin
                .right()
                .downcast_ref::<Literal>()
                .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false)))))
            || (bin.right().eq(guard)
                && bin
                    .left()
                    .downcast_ref::<Literal>()
                    .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false))))))
}

fn unwrap_phys_certainly_null_expr(mut expr: &Arc<dyn PhysicalExpr>) -> &Arc<dyn PhysicalExpr> {
    loop {
        if let Some(e) = expr.downcast_ref::<NotExpr>() {
            expr = e.arg();
        } else if let Some(e) = expr.downcast_ref::<NegativeExpr>() {
            expr = e.arg();
        } else if let Some(e) = expr.downcast_ref::<CastExpr>() {
            expr = e.expr();
        } else {
            return expr;
        }
    }
}

fn negate_phys_guard_for_and_3vl(
    g: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Arc<dyn PhysicalExpr> {
    if g.nullable(schema).unwrap_or(true) {
        Arc::new(BinaryExpr::new(
            Arc::clone(g),
            Operator::IsNotDistinctFrom,
            phys_lit_bool(Some(false)),
        ))
    } else {
        Arc::new(NotExpr::new(Arc::clone(g)))
    }
}

fn phys_can_fail(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> bool {
    physical_expr_can_fail_with(
        expr,
        schema,
        ansi_mode,
        physical_fallibility_overrides(),
        col_resolver,
    )
}

fn phys_needs_short_circuit_rhs(
    rhs: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> bool {
    phys_can_fail(rhs, schema, ansi_mode, col_resolver)
        || (include_volatile && physical_expr_is_volatile(rhs))
}

fn build_phys_3vl_short_circuit(
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> Result<Arc<dyn PhysicalExpr>> {
    let g_nullable = left.nullable(schema).unwrap_or(true);
    if !g_nullable {
        let rhs_nullable = right.nullable(schema).unwrap_or(true);
        return Ok(match op {
            Operator::Or => {
                let fast: Arc<dyn PhysicalExpr> = Arc::new(CaseExpr::try_new(
                    None,
                    vec![(Arc::clone(&left), phys_lit_bool(Some(true)))],
                    Some(Arc::clone(&right)),
                )?);
                if rhs_nullable && !fast.nullable(schema).unwrap_or(true) {
                    Arc::new(CaseExpr::try_new(
                        Some(left),
                        vec![(phys_lit_bool(Some(true)), phys_lit_bool(Some(true)))],
                        Some(right),
                    )?)
                } else {
                    fast
                }
            }
            _ => {
                let fast: Arc<dyn PhysicalExpr> = Arc::new(CaseExpr::try_new(
                    None,
                    vec![(Arc::clone(&left), Arc::clone(&right))],
                    Some(phys_lit_bool(Some(false))),
                )?);
                if rhs_nullable && !fast.nullable(schema).unwrap_or(true) {
                    Arc::new(CaseExpr::try_new(
                        Some(left),
                        vec![(phys_lit_bool(Some(true)), right)],
                        Some(phys_lit_bool(Some(false))),
                    )?)
                } else {
                    fast
                }
            }
        });
    }

    let g_must_eval_once =
        physical_expr_is_volatile(&left) || phys_can_fail(&left, schema, ansi_mode, col_resolver);
    if !g_must_eval_once {
        Ok(match op {
            Operator::And => {
                let cond: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    Arc::clone(&left),
                    Operator::IsDistinctFrom,
                    phys_lit_bool(Some(false)),
                ));
                let body: Arc<dyn PhysicalExpr> =
                    Arc::new(BinaryExpr::new(left, Operator::And, right));
                Arc::new(CaseExpr::try_new(
                    None,
                    vec![(cond, body)],
                    Some(phys_lit_bool(Some(false))),
                )?)
            }
            _ => {
                let cond: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    Arc::clone(&left),
                    Operator::IsDistinctFrom,
                    phys_lit_bool(Some(true)),
                ));
                let body: Arc<dyn PhysicalExpr> =
                    Arc::new(BinaryExpr::new(left, Operator::Or, right));
                Arc::new(CaseExpr::try_new(
                    None,
                    vec![(cond, body)],
                    Some(phys_lit_bool(Some(true))),
                )?)
            }
        })
    } else {
        Ok(match op {
            Operator::And => {
                let null_and: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    phys_lit_bool(None),
                    Operator::And,
                    Arc::clone(&right),
                ));
                Arc::new(CaseExpr::try_new(
                    Some(left),
                    vec![
                        (phys_lit_bool(Some(false)), phys_lit_bool(Some(false))),
                        (phys_lit_bool(Some(true)), right),
                    ],
                    Some(null_and),
                )?)
            }
            _ => {
                let null_or: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                    phys_lit_bool(None),
                    Operator::Or,
                    Arc::clone(&right),
                ));
                Arc::new(CaseExpr::try_new(
                    Some(left),
                    vec![
                        (phys_lit_bool(Some(true)), phys_lit_bool(Some(true))),
                        (phys_lit_bool(Some(false)), right),
                    ],
                    Some(null_or),
                )?)
            }
        })
    }
}

fn combine_phys_conjunction(parts: Vec<Arc<dyn PhysicalExpr>>) -> Option<Arc<dyn PhysicalExpr>> {
    parts
        .into_iter()
        .reduce(|acc, item| Arc::new(BinaryExpr::new(acc, Operator::And, item)))
}

fn lower_phys_case_preserving_non_nullable(
    case_expr: &CaseExpr,
    orig_arc: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if case_expr.expr().is_none()
        && case_expr.when_then_expr().len() == 1
        && let Some((w, t)) = case_expr.when_then_expr().first()
        && let Some(else_e) = case_expr.else_expr()
        && let Some(bin) = t.downcast_ref::<BinaryExpr>()
        && ((*bin.op() == Operator::And
            && else_e
                .downcast_ref::<Literal>()
                .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false))))
            && is_phys_is_not_false_of(w, bin.left()))
            || (*bin.op() == Operator::Or
                && else_e
                    .downcast_ref::<Literal>()
                    .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(true))))
                && is_phys_is_not_true_of(w, bin.left())))
    {
        let lg = lower_phys_expr_3vl(
            Arc::clone(bin.left()),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        let lr = lower_phys_expr_3vl(
            Arc::clone(bin.right()),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        if !lg.transformed && !lr.transformed {
            return Ok(Transformed::no(Arc::clone(orig_arc)));
        }
        let cmp_lit = if *bin.op() == Operator::And {
            phys_lit_bool(Some(false))
        } else {
            phys_lit_bool(Some(true))
        };
        let new_w: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&lg.data),
            Operator::IsDistinctFrom,
            cmp_lit,
        ));
        let new_t: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(lg.data, *bin.op(), lr.data));
        return Ok(Transformed::yes(Arc::new(CaseExpr::try_new(
            None,
            vec![(new_w, new_t)],
            Some(Arc::clone(else_e)),
        )?)));
    }

    let orig_nullable = case_expr.nullable(schema).unwrap_or(true);
    if case_expr.expr().is_some() || orig_nullable {
        let mut changed = false;
        let base = match case_expr.expr() {
            Some(b) => {
                let lb = lower_phys_expr_3vl(
                    Arc::clone(b),
                    schema,
                    ansi_mode,
                    include_volatile,
                    col_resolver,
                )?;
                changed |= lb.transformed;
                Some(lb.data)
            }
            None => None,
        };
        let mut wt = Vec::with_capacity(case_expr.when_then_expr().len());
        for (w, t) in case_expr.when_then_expr() {
            let lw = lower_phys_expr_3vl(
                Arc::clone(w),
                schema,
                ansi_mode,
                include_volatile,
                col_resolver,
            )?;
            let lt = lower_phys_expr_3vl(
                Arc::clone(t),
                schema,
                ansi_mode,
                include_volatile,
                col_resolver,
            )?;
            changed |= lw.transformed || lt.transformed;
            wt.push((lw.data, lt.data));
        }
        let else_e = match case_expr.else_expr() {
            Some(e) => {
                let le = lower_phys_expr_3vl(
                    Arc::clone(e),
                    schema,
                    ansi_mode,
                    include_volatile,
                    col_resolver,
                )?;
                changed |= le.transformed;
                Some(le.data)
            }
            None => None,
        };
        if !changed {
            return Ok(Transformed::no(Arc::clone(orig_arc)));
        }
        return Ok(Transformed::yes(Arc::new(CaseExpr::try_new(
            base, wt, else_e,
        )?)));
    }

    let mut changed = false;
    let cur_else = match case_expr.else_expr() {
        Some(e) => {
            let le = lower_phys_expr_3vl(
                Arc::clone(e),
                schema,
                ansi_mode,
                include_volatile,
                col_resolver,
            )?;
            changed |= le.transformed;
            Some(le.data)
        }
        None => None,
    };
    let branches = case_expr.when_then_expr();
    let mut acc_branches: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> = Vec::new();

    for idx in (0..branches.len()).rev() {
        let Some((w_ref, t_ref)) = branches.get(idx) else {
            continue;
        };
        let lt = lower_phys_expr_3vl(
            Arc::clone(t_ref),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        changed |= lt.transformed;
        let t_nullable = lt.data.nullable(schema).unwrap_or(true);

        if t_nullable
            && w_ref
                .downcast_ref::<BinaryExpr>()
                .is_some_and(|b| *b.op() == Operator::And)
        {
            let raw_parts = split_conjunction(w_ref);
            let mut lowered_parts = Vec::with_capacity(raw_parts.len());
            for p in raw_parts {
                let lp = lower_phys_expr_3vl(
                    Arc::clone(p),
                    schema,
                    ansi_mode,
                    include_volatile,
                    col_resolver,
                )?;
                changed |= lp.transformed;
                lowered_parts.push(lp.data);
            }
            let last_sc = lowered_parts
                .iter()
                .enumerate()
                .skip(1)
                .rev()
                .find_map(|(i, p)| {
                    phys_needs_short_circuit_rhs(
                        p,
                        schema,
                        ansi_mode,
                        include_volatile,
                        col_resolver,
                    )
                    .then_some(i)
                });
            if let (Some(last_sc), Some(else_arc)) = (last_sc, cur_else.as_ref()) {
                let rest_expr: Arc<dyn PhysicalExpr> = if acc_branches.is_empty() {
                    Arc::clone(else_arc)
                } else {
                    let mut rev_rest = acc_branches.clone();
                    rev_rest.reverse();
                    Arc::new(CaseExpr::try_new(
                        None,
                        rev_rest,
                        Some(Arc::clone(else_arc)),
                    )?)
                };
                let already_guarded = |guard: &Arc<dyn PhysicalExpr>| -> bool {
                    branches.get(..idx).into_iter().flatten().any(|(pw, pt)| {
                        matches_phys_negated_guard_3vl(pw, guard) && pt.eq(&rest_expr)
                    })
                };
                let missing_guards: Vec<Arc<dyn PhysicalExpr>> = lowered_parts
                    .iter()
                    .take(last_sc)
                    .filter(|g| !already_guarded(g))
                    .cloned()
                    .collect();
                if let Some(flat_and) = combine_phys_conjunction(lowered_parts) {
                    acc_branches.push((flat_and, lt.data));
                    if let Some(neg_disj) = missing_guards
                        .into_iter()
                        .rev()
                        .map(|guard| negate_phys_guard_for_and_3vl(&guard, schema))
                        .reduce(|right, left| Arc::new(BinaryExpr::new(left, Operator::Or, right)))
                    {
                        let lowered_guard = lower_phys_expr_3vl(
                            neg_disj,
                            schema,
                            ansi_mode,
                            include_volatile,
                            col_resolver,
                        )?;
                        acc_branches.push((lowered_guard.data, rest_expr));
                        changed = true;
                    }
                    continue;
                }
            } else if let Some(rebuilt_w) = combine_phys_conjunction(lowered_parts) {
                acc_branches.push((rebuilt_w, lt.data));
                continue;
            }
        }

        let mut lw = lower_phys_expr_3vl(
            Arc::clone(w_ref),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        changed |= lw.transformed;
        if t_nullable
            && lw.transformed
            && let Some(else_arc) = cur_else.as_ref()
        {
            let probe = CaseExpr::try_new(
                None,
                vec![(Arc::clone(&lw.data), Arc::clone(&lt.data))],
                Some(Arc::clone(else_arc)),
            )?;
            if probe.nullable(schema).unwrap_or(true) {
                let c_null = unwrap_phys_certainly_null_expr(&lt.data);
                if !phys_can_fail(c_null, schema, ansi_mode, col_resolver)
                    && !physical_expr_is_volatile(c_null)
                {
                    let not_null: Arc<dyn PhysicalExpr> =
                        Arc::new(IsNotNullExpr::new(Arc::clone(c_null)));
                    lw.data = Arc::new(BinaryExpr::new(lw.data, Operator::And, not_null));
                }
            }
        }
        acc_branches.push((lw.data, lt.data));
    }

    if !changed {
        return Ok(Transformed::no(Arc::clone(orig_arc)));
    }
    acc_branches.reverse();
    Ok(Transformed::yes(Arc::new(CaseExpr::try_new(
        None,
        acc_branches,
        cur_else,
    )?)))
}

fn lower_phys_expr_3vl(
    expr: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let stripped = strip_sail_barriers_physical(expr)?;
    let mut was_stripped = stripped.transformed;
    let expr = stripped.data;

    if let Some(case_e) = expr.downcast_ref::<CaseExpr>() {
        let res = lower_phys_case_preserving_non_nullable(
            case_e,
            &expr,
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        return Ok(Transformed::new_transformed(
            res.data,
            was_stripped || res.transformed,
        ));
    }

    if let Some(bin) = expr.downcast_ref::<BinaryExpr>()
        && matches!(bin.op(), Operator::And | Operator::Or)
    {
        let op = *bin.op();
        let ll = lower_phys_expr_3vl(
            Arc::clone(bin.left()),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        let lr = lower_phys_expr_3vl(
            Arc::clone(bin.right()),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        was_stripped |= ll.transformed || lr.transformed;

        if !is_phys_bool_null_literal(&ll.data)
            && phys_needs_short_circuit_rhs(
                &lr.data,
                schema,
                ansi_mode,
                include_volatile,
                col_resolver,
            )
        {
            let sc = build_phys_3vl_short_circuit(
                ll.data,
                op,
                lr.data,
                schema,
                ansi_mode,
                col_resolver,
            )?;
            return Ok(Transformed::yes(sc));
        }
        if !was_stripped {
            return Ok(Transformed::no(expr));
        }
        return Ok(Transformed::yes(Arc::new(BinaryExpr::new(
            ll.data, op, lr.data,
        ))));
    }

    let children = expr.children();
    if children.is_empty() {
        return Ok(Transformed::new_transformed(expr, was_stripped));
    }
    let mut child_changed = false;
    let mut new_children = Vec::with_capacity(children.len());
    for c in children {
        let lc = lower_phys_expr_3vl(
            Arc::clone(c),
            schema,
            ansi_mode,
            include_volatile,
            col_resolver,
        )?;
        child_changed |= lc.transformed;
        new_children.push(lc.data);
    }
    if !child_changed {
        return Ok(Transformed::new_transformed(expr, was_stripped));
    }
    Ok(Transformed::yes(expr.with_new_children(new_children)?))
}

fn unwrap_and_lower_conjunction(
    predicate: Arc<dyn PhysicalExpr>,
    schema: &Schema,
    ansi_mode: bool,
    include_volatile: bool,
    col_resolver: Option<PhysicalColumnResolver<'_>>,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let raw_parts = split_conjunction(&predicate);
    let mut has_barrier = false;
    let mut ordered_parts: Vec<(u32, usize, Arc<dyn PhysicalExpr>)> = raw_parts
        .into_iter()
        .enumerate()
        .map(|(idx, part)| {
            let order = sail_barrier_order_physical(part).unwrap_or(0);
            has_barrier |= order > 0;
            (order, idx, Arc::clone(part))
        })
        .collect();
    if has_barrier {
        ordered_parts.sort_by_key(|(order, idx, _)| (*order, *idx));
    }

    let mut changed = has_barrier;
    let mut lowered_parts = Vec::with_capacity(ordered_parts.len());
    for (_, _, part) in ordered_parts {
        let stripped = strip_sail_barriers_physical(part)?;
        changed |= stripped.transformed;
        lowered_parts.push(stripped.data);
    }

    let Some(rebuilt) = combine_phys_conjunction(lowered_parts) else {
        return Ok(Transformed::no(predicate));
    };
    let lowered = lower_phys_expr_3vl(rebuilt, schema, ansi_mode, include_volatile, col_resolver)?;
    if !changed && !lowered.transformed {
        return Ok(Transformed::no(predicate));
    }
    Ok(Transformed::yes(lowered.data))
}

fn unwrap_barriers_and_lower_short_circuits(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let ansi_mode = session_ansi_mode(config);
    plan.transform_up(|node| {
        if let Some(filter) = node.downcast_ref::<FilterExec>() {
            let input_schema = filter.input().schema();
            let child_proj = filter.input().downcast_ref::<ProjectionExec>();
            let child_proj_input_schema = child_proj.map(|p| p.input().schema());
            let resolver_fn = |idx: usize| -> Option<(&Arc<dyn PhysicalExpr>, &Schema)> {
                let p = child_proj?;
                let pe = p.expr().get(idx)?;
                let cs = child_proj_input_schema.as_ref()?;
                Some((&pe.expr, cs.as_ref()))
            };
            let resolver: Option<PhysicalColumnResolver<'_>> =
                child_proj.map(|_| &resolver_fn as PhysicalColumnResolver<'_>);

            let res = unwrap_and_lower_conjunction(
                Arc::clone(filter.predicate()),
                input_schema.as_ref(),
                ansi_mode,
                false,
                resolver,
            )?;
            if !res.transformed {
                return Ok(Transformed::no(node));
            }
            let rebuilt = FilterExecBuilder::from(filter)
                .with_predicate(res.data)
                .build()?;
            return Ok(Transformed::yes(Arc::new(rebuilt)));
        }

        if let Some(sf) = node.downcast_ref::<StreamFilterExec>() {
            let input_schema = sf.input().schema();
            let res = unwrap_and_lower_conjunction(
                Arc::clone(sf.predicate()),
                input_schema.as_ref(),
                ansi_mode,
                false,
                None,
            )?;
            if !res.transformed {
                return Ok(Transformed::no(node));
            }
            let rebuilt = StreamFilterExec::try_new(Arc::clone(sf.input()), res.data)?;
            return Ok(Transformed::yes(Arc::new(rebuilt)));
        }

        if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
            let input_schema = projection.input().schema();
            let mut changed = false;
            let exprs = projection
                .expr()
                .iter()
                .map(|pe| {
                    let res = lower_phys_expr_3vl(
                        Arc::clone(&pe.expr),
                        input_schema.as_ref(),
                        ansi_mode,
                        true,
                        None,
                    )?;
                    changed |= res.transformed;
                    Ok(ProjectionExpr::new(res.data, pe.alias.clone()))
                })
                .collect::<Result<Vec<_>>>()?;
            if !changed {
                return Ok(Transformed::no(node));
            }
            let rebuilt = ProjectionExec::try_new_with_schema_metadata(
                exprs,
                Arc::clone(projection.input()),
                projection.schema().as_ref(),
            )?;
            return Ok(Transformed::yes(Arc::new(rebuilt)));
        }

        if let Some(hj) = node.downcast_ref::<HashJoinExec>()
            && let Some(jf) = hj.filter()
        {
            let res = unwrap_and_lower_conjunction(
                Arc::clone(jf.expression()),
                jf.schema(),
                ansi_mode,
                true,
                None,
            )?;
            if !res.transformed {
                return Ok(Transformed::no(node));
            }
            let new_jf = JoinFilter::new(
                res.data,
                jf.column_indices().to_vec(),
                Arc::clone(jf.schema()),
            );
            return Ok(Transformed::yes(
                hj.builder().with_filter(Some(new_jf)).build_exec()?,
            ));
        }

        if let Some(smj) = node.downcast_ref::<SortMergeJoinExec>()
            && let Some(jf) = smj.filter()
        {
            let res = unwrap_and_lower_conjunction(
                Arc::clone(jf.expression()),
                jf.schema(),
                ansi_mode,
                true,
                None,
            )?;
            if !res.transformed {
                return Ok(Transformed::no(node));
            }
            let new_jf = JoinFilter::new(
                res.data,
                jf.column_indices().to_vec(),
                Arc::clone(jf.schema()),
            );
            let rebuilt = SortMergeJoinExec::try_new(
                Arc::clone(smj.left()),
                Arc::clone(smj.right()),
                smj.on().to_vec(),
                Some(new_jf),
                smj.join_type(),
                smj.sort_options().to_vec(),
                smj.null_equality(),
            )?
            .with_projection(smj.projection.clone())?;
            return Ok(Transformed::yes(Arc::new(rebuilt)));
        }

        if let Some(nlj) = node.downcast_ref::<NestedLoopJoinExec>()
            && let Some(jf) = nlj.filter()
        {
            let res = unwrap_and_lower_conjunction(
                Arc::clone(jf.expression()),
                jf.schema(),
                ansi_mode,
                true,
                None,
            )?;
            if !res.transformed {
                return Ok(Transformed::no(node));
            }
            let new_jf = JoinFilter::new(
                res.data,
                jf.column_indices().to_vec(),
                Arc::clone(jf.schema()),
            );
            let rebuilt = NestedLoopJoinExec::try_new(
                Arc::clone(nlj.left()),
                Arc::clone(nlj.right()),
                Some(new_jf),
                nlj.join_type(),
                nlj.projection().as_deref().map(<[usize]>::to_vec),
            )?;
            return Ok(Transformed::yes(Arc::new(rebuilt)));
        }

        if let Some(shj) = node.downcast_ref::<SymmetricHashJoinExec>()
            && let Some(jf) = shj.filter()
        {
            let res = unwrap_and_lower_conjunction(
                Arc::clone(jf.expression()),
                jf.schema(),
                ansi_mode,
                true,
                None,
            )?;
            if !res.transformed {
                return Ok(Transformed::no(node));
            }
            let new_jf = JoinFilter::new(
                res.data,
                jf.column_indices().to_vec(),
                Arc::clone(jf.schema()),
            );
            let rebuilt = SymmetricHashJoinExec::try_new(
                Arc::clone(shj.left()),
                Arc::clone(shj.right()),
                shj.on().to_vec(),
                Some(new_jf),
                shj.join_type(),
                shj.null_equality(),
                shj.left_sort_exprs().cloned(),
                shj.right_sort_exprs().cloned(),
                shj.partition_mode(),
            )?;
            return Ok(Transformed::yes(Arc::new(rebuilt)));
        }

        if let Some(ds) = node.downcast_ref::<DataSourceExec>()
            && let Some(scan) = ds.data_source().downcast_ref::<FileScanConfig>()
        {
            if let Some(pq) = scan.file_source.downcast_ref::<ParquetSource>()
                && let Some(pred) = pq.filter()
            {
                let res = unwrap_and_lower_conjunction(
                    pred,
                    pq.table_schema().table_schema().as_ref(),
                    ansi_mode,
                    false,
                    None,
                )?;
                if res.transformed {
                    let mut new_scan = scan.clone();
                    new_scan.file_source =
                        Arc::new(pq.clone().with_predicate(res.data)) as Arc<dyn FileSource>;
                    return Ok(Transformed::yes(DataSourceExec::from_data_source(new_scan)));
                }
            } else if let Some(meta) = scan.file_source.downcast_ref::<InputFileMetadataSource>()
                && let Some(pq) = meta.file_source().downcast_ref::<ParquetSource>()
                && let Some(pred) = pq.filter()
            {
                let res = unwrap_and_lower_conjunction(
                    pred,
                    pq.table_schema().table_schema().as_ref(),
                    ansi_mode,
                    false,
                    None,
                )?;
                if res.transformed {
                    let updated_pq =
                        Arc::new(pq.clone().with_predicate(res.data)) as Arc<dyn FileSource>;
                    let updated_meta = InputFileMetadataSource::try_new_with_projection(
                        updated_pq,
                        meta.metadata_projection().clone(),
                    )?;
                    let mut new_scan = scan.clone();
                    new_scan.file_source = Arc::new(updated_meta);
                    return Ok(Transformed::yes(DataSourceExec::from_data_source(new_scan)));
                }
            }
        }

        Ok(Transformed::no(node))
    })
    .map(|res| res.data)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::AggregateUDF;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use sail_common_datafusion::min_max::min_max_agg::{Max, Min};

    use super::*;

    fn aggregate_plan(multiple: bool) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let source = Arc::new(ParquetSource::new(Arc::clone(&schema)));
        let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source).build();
        let functions = if multiple {
            vec![
                Arc::new(AggregateUDF::from(Min::new())),
                Arc::new(AggregateUDF::from(Max::new())),
            ]
        } else {
            vec![Arc::new(AggregateUDF::from(Min::new()))]
        };
        let aggregates = functions
            .into_iter()
            .map(|function| {
                let name = function.name().to_string();
                AggregateExprBuilder::new(function, vec![col("v", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias(name)
                    .build()
                    .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let filters = vec![None; aggregates.len()];
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            aggregates,
            filters,
            DataSourceExec::from_data_source(scan),
            schema,
        )?))
    }

    #[test]
    fn multi_aggregate_filters_are_not_pushed_down() -> Result<()> {
        let plan = PostFilterPushdown.optimize(aggregate_plan(true)?, &ConfigOptions::default())?;
        assert!(plan.dynamic_expressions_produced().is_empty());
        Ok(())
    }

    #[test]
    fn single_aggregate_filters_remain_enabled() -> Result<()> {
        let plan =
            PostFilterPushdown.optimize(aggregate_plan(false)?, &ConfigOptions::default())?;
        assert_eq!(plan.dynamic_expressions_produced().len(), 1);
        Ok(())
    }
}
