// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::optimizer::push_down_filter::PushDownFilter as DataFusionPushDownFilter;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::logical_plan::Filter;
use datafusion_expr::utils::{conjunction, split_conjunction_owned};
use datafusion_expr::{Expr, JoinType, LogicalPlan};
use sail_function::aggregate::first_last::FirstValue;
use sail_logical_plan::monotonic_id::MonotonicIdNode;

use crate::scalar_subquery_keys::{expr_contains_any_subquery, has_grouping_set, strip_aliases};

/// Extends DataFusion's filter pushdown to push deterministic outer-row predicates
/// through row-guarded scalar subquery `Aggregate`s keyed by an ephemeral
/// [`MonotonicIdNode`].
///
/// Row-guarded scalar subqueries group by an ephemeral per-row `MonotonicId` and carry
/// float-bearing or unhashable outer columns via `first_value(outer_col)` so that `-0.0`,
/// `NaN` bit patterns, and `Map` values are preserved without hashing. Because every
/// group shares a single ephemeral row ID from the preserved outer input, any column
/// originating from that `MonotonicIdNode` is constant across all rows of each non-empty
/// group (`first_value(outer_col) == outer_col`). Deterministic, subquery-free conjuncts
/// referencing only non-volatile group keys and those preserved `first_value` carries can
/// therefore be pushed directly onto `agg.input`, allowing the top-down traversal to
/// continue pushing them past the `Left Join`, `MonotonicIdNode`, projections, and into
/// table scans.
#[derive(Debug, Default)]
pub(crate) struct PushDownFilter;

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
        let upstream = DataFusionPushDownFilter::new().rewrite(plan, config)?;
        let mut changed = upstream.transformed;
        let tnr = upstream.tnr;
        let LogicalPlan::Filter(keep_filter) = upstream.data else {
            return Ok(Transformed::new(upstream.data, changed, tnr));
        };
        let pushed = push_down_ephemeral_row_id_aggregate(keep_filter)?;
        changed |= pushed.transformed;
        Ok(Transformed::new(pushed.data, changed, tnr))
    }
}

fn push_down_ephemeral_row_id_aggregate(keep_filter: Filter) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Aggregate(agg) = keep_filter.input.as_ref() else {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    };
    if agg.group_expr.is_empty()
        || agg.aggr_expr.is_empty()
        || has_grouping_set(&agg.group_expr)
        || agg.schema.fields().len() != agg.group_expr.len() + agg.aggr_expr.len()
    {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    }

    let Some((row_id_idx, preserved_indices)) = ephemeral_row_id_determinants(&agg.input) else {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    };
    let in_schema = agg.input.schema();
    let groups_by_ephemeral_row_id = agg.group_expr.iter().any(|g| {
        matches!(
            strip_aliases(g),
            Expr::Column(col) if in_schema.index_of_column(col).ok() == Some(row_id_idx)
        )
    });
    if !groups_by_ephemeral_row_id {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    }

    let mut pushable_targets: Vec<Option<Expr>> = Vec::with_capacity(agg.schema.fields().len());
    for g_expr in &agg.group_expr {
        if !g_expr.is_volatile() && !expr_contains_any_subquery(g_expr) && !g_expr.contains_outer()
        {
            pushable_targets.push(Some(strip_aliases(g_expr).clone()));
        } else {
            pushable_targets.push(None);
        }
    }

    let mut has_preserved_first_value = false;
    for a_expr in &agg.aggr_expr {
        let target = if let Expr::AggregateFunction(agg_fn) = strip_aliases(a_expr)
            && agg_fn.func.inner().is::<FirstValue>()
            && agg_fn.params.filter.is_none()
            && agg_fn.params.order_by.is_empty()
            && let [arg] = agg_fn.params.args.as_slice()
            && let Expr::Column(col) = strip_aliases(arg)
            && let Ok(idx) = in_schema.index_of_column(col)
            && preserved_indices.contains(&idx)
        {
            has_preserved_first_value = true;
            let (in_q, in_f) = in_schema.qualified_field(idx);
            Some(Expr::Column(Column::new(
                in_q.cloned(),
                in_f.name().clone(),
            )))
        } else {
            None
        };
        pushable_targets.push(target);
    }

    if !has_preserved_first_value {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    }

    let mut push_predicates = Vec::new();
    let mut still_kept = Vec::new();
    for conj in split_conjunction_owned(keep_filter.predicate.clone()) {
        // Volatile predicates must not cross the aggregate: a Left Join below can
        // duplicate an outer row across multiple inner matches, and evaluating a
        // volatile predicate per joined row could drop a subset of duplicates and
        // alter the cardinality guard's match count.
        if conj.is_volatile() || expr_contains_any_subquery(&conj) || conj.contains_outer() {
            still_kept.push(conj);
            continue;
        }
        match remap_aggregate_output_columns(conj.clone(), &agg.schema, &pushable_targets)? {
            Some(remapped) => push_predicates.push(remapped),
            None => still_kept.push(conj),
        }
    }

    let Some(pushed_pred) = conjunction(push_predicates) else {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    };

    let mut keep_filter = keep_filter;
    let mut agg = match Arc::unwrap_or_clone(keep_filter.input) {
        LogicalPlan::Aggregate(agg) => agg,
        other => {
            keep_filter.input = Arc::new(other);
            return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
        }
    };
    agg.input = Arc::new(LogicalPlan::Filter(Filter::try_new(
        pushed_pred,
        agg.input,
    )?));
    let rebuilt_agg = LogicalPlan::Aggregate(agg);
    let out = match conjunction(still_kept) {
        Some(kept_pred) => LogicalPlan::Filter(Filter::try_new(kept_pred, Arc::new(rebuilt_agg))?),
        None => rebuilt_agg,
    };
    Ok(Transformed::yes(out))
}

fn remap_aggregate_output_columns(
    expr: Expr,
    agg_schema: &DFSchema,
    targets: &[Option<Expr>],
) -> Result<Option<Expr>> {
    let mut ok = true;
    let mapped = expr
        .transform_down(|sub| {
            if !ok {
                return Ok(Transformed::new(sub, false, TreeNodeRecursion::Stop));
            }
            match sub {
                Expr::Column(col) => {
                    let Some(target) = agg_schema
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
    Ok(ok.then_some(mapped))
}

/// Returns `(ephemeral_row_id_field_index, deterministically_preserved_field_indices)`
/// for `plan` if `plan` preserves an ephemeral [`MonotonicIdNode`] row ID along a spine
/// where every row sharing that ephemeral row ID has bit-identical values at every
/// field index in `deterministically_preserved_field_indices`.
///
/// Columns originating from the right side of a `Left` or `Inner` join are excluded
/// from `deterministically_preserved_field_indices` because multiple right matches can
/// produce distinct right-side values for the same outer ephemeral row ID.
fn ephemeral_row_id_determinants(plan: &LogicalPlan) -> Option<(usize, HashSet<usize>)> {
    match plan {
        LogicalPlan::Extension(ext) => {
            let mono = ext.node.as_any().downcast_ref::<MonotonicIdNode>()?;
            if !mono.is_ephemeral_row_id() {
                return None;
            }
            let schema = ext.node.schema();
            let row_id_idx = schema
                .index_of_column(&Column::new_unqualified(mono.column_name()))
                .ok()?;
            let preserved = (0..schema.fields().len()).collect();
            Some((row_id_idx, preserved))
        }
        LogicalPlan::Filter(filter) => ephemeral_row_id_determinants(&filter.input),
        LogicalPlan::Repartition(repartition) => ephemeral_row_id_determinants(&repartition.input),
        LogicalPlan::SubqueryAlias(sa) => {
            if sa.schema.fields().len() != sa.input.schema().fields().len() {
                return None;
            }
            ephemeral_row_id_determinants(&sa.input)
        }
        LogicalPlan::Projection(proj) => {
            if proj.schema.fields().len() != proj.expr.len() {
                return None;
            }
            let (in_row_id, in_preserved) = ephemeral_row_id_determinants(&proj.input)?;
            let in_schema = proj.input.schema();
            let out_row_id = proj.expr.iter().position(|expr| {
                matches!(
                    strip_aliases(expr),
                    Expr::Column(col) if in_schema.index_of_column(col).ok() == Some(in_row_id)
                )
            })?;
            let mut out_preserved = HashSet::with_capacity(proj.expr.len());
            for (idx, expr) in proj.expr.iter().enumerate() {
                if expr_determined_by_indices(expr, in_schema, &in_preserved) {
                    out_preserved.insert(idx);
                }
            }
            Some((out_row_id, out_preserved))
        }
        LogicalPlan::Join(join) => {
            if !matches!(
                join.join_type,
                JoinType::Left | JoinType::Inner | JoinType::LeftSemi | JoinType::LeftAnti
            ) {
                return None;
            }
            let left_len = join.left.schema().fields().len();
            if left_len > join.schema.fields().len() {
                return None;
            }
            ephemeral_row_id_determinants(&join.left)
        }
        _ => None,
    }
}

fn expr_determined_by_indices(expr: &Expr, schema: &DFSchema, preserved: &HashSet<usize>) -> bool {
    if expr.is_volatile() || expr_contains_any_subquery(expr) || expr.contains_outer() {
        return false;
    }
    let mut ok = true;
    let _ = expr.apply(|sub| {
        match sub {
            Expr::Column(col) => {
                if !schema
                    .index_of_column(col)
                    .ok()
                    .is_some_and(|idx| preserved.contains(&idx))
                {
                    ok = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Expr::AggregateFunction(_)
            | Expr::WindowFunction(_)
            | Expr::GroupingSet(_)
            | Expr::Unnest(_)
            | Expr::Placeholder(_) => {
                ok = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}
