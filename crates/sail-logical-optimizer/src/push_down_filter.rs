// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::optimizer::push_down_filter::PushDownFilter as DataFusionPushDownFilter;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::logical_plan::{Aggregate, Extension, Filter, Join};
use datafusion_expr::utils::{conjunction, split_conjunction_owned};
use datafusion_expr::{Expr, ExprSchemable, JoinType, LogicalPlan};
use sail_function::aggregate::first_last::FirstValue;
use sail_function::scalar::normalize_float_keys::NormalizeFloatKeys;
use sail_logical_plan::monotonic_id::MonotonicIdNode;
use sail_logical_plan::repartition::ExplicitRepartitionNode;
use sail_logical_plan::shared_subplan::SharedSubplanNode;
use sail_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};

use crate::scalar_subquery_keys::{
    expr_contains_any_subquery, extract_lateral_subquery_ref, has_grouping_set, strip_aliases,
};
use crate::scalar_subquery_to_join::{contains_scalar_subquery_to_rewrite, is_pure_scalar_target};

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
        mut plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let is_filter_chain_over_shared = if let LogicalPlan::Filter(top_filter) = &plan {
            let mut cursor = top_filter.input.as_ref();
            while let LogicalPlan::Filter(inner_filter) = cursor {
                cursor = inner_filter.input.as_ref();
            }
            matches!(
                cursor,
                LogicalPlan::Extension(ext) if ext.node.as_any().is::<SharedSubplanNode>()
            )
        } else {
            false
        };
        if is_filter_chain_over_shared && let LogicalPlan::Filter(filter) = plan {
            let (collapsed_above, _) = collapse_stacked_filters(filter)?;
            if let LogicalPlan::Extension(ext) = collapsed_above.input.as_ref()
                && let Some(shared) = ext.node.as_any().downcast_ref::<SharedSubplanNode>()
            {
                let (next_filter, _) = collapse_stacked_filters(Filter::try_new(
                    collapsed_above.predicate,
                    Arc::clone(shared.input()),
                )?)?;
                return Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                    node: Arc::new(SharedSubplanNode::new(
                        shared.id(),
                        shared.subplan_name().to_string(),
                        Arc::new(LogicalPlan::Filter(next_filter)),
                        Arc::clone(shared.subplan()),
                    )),
                })));
            }
            plan = LogicalPlan::Filter(collapsed_above);
        }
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

/// Push deterministic outer-scope filters down before correlated subquery or
/// lateral join decorrelation snapshots `outer_input` / `join.left` into an
/// outer-domain semi-join (`__sail_domain_sq`).
///
/// Traversal stays within the current uncorrelated scope:
/// - `LogicalPlan::Subquery` boundaries are not crossed so correlated inner
///   predicates (`OuterReferenceColumn`) are never pushed into `TableScan` or
///   `Join` nodes before `PullUpCorrelatedExpr` extracts them.
/// - Lateral `Join` nodes accept left-only outer `WHERE` predicates into
///   `join.left` (and deterministic left-only `ON` conjuncts for `Inner`
///   lateral joins, while preserving `Left` lateral join `ON` clauses intact),
///   keeping `join.right` untouched for lateral decorrelation.
/// - Volatile conjuncts and conjuncts referencing `Projection` columns that
///   contain a scalar subquery to rewrite stay above that `Projection` so
///   neither volatile predicates nor subquery expressions are pushed into
///   `outer_input` or duplicated below the `Projection`.
pub(crate) fn push_down_scope_filters(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    physical_uncorrelated: bool,
) -> Result<Transformed<LogicalPlan>> {
    plan.transform_down(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        rewrite_scope_filter_node(node, config, physical_uncorrelated)
    })
}

fn collapse_stacked_filters(mut filter: Filter) -> Result<(Filter, bool)> {
    let mut merged = false;
    while matches!(filter.input.as_ref(), LogicalPlan::Filter(_)) {
        match Arc::unwrap_or_clone(filter.input) {
            LogicalPlan::Filter(mut child_filter) => {
                let mut seen = HashSet::new();
                let combined = split_conjunction_owned(child_filter.predicate)
                    .into_iter()
                    .chain(split_conjunction_owned(filter.predicate))
                    .filter(|c| c.is_volatile() || seen.insert(c.clone()));
                let Some(predicate) = conjunction(combined) else {
                    return datafusion_common::plan_err!("at least one expression exists");
                };
                child_filter.predicate = predicate;
                filter = child_filter;
                merged = true;
            }
            other => {
                filter.input = Arc::new(other);
                break;
            }
        }
    }
    Ok((filter, merged))
}

fn is_lateral_left_only_conjunct(conj: &Expr, join: &Join, left_len: usize) -> bool {
    let refs = conj.column_refs();
    !conj.is_volatile()
        && !expr_contains_any_subquery(conj)
        && !conj.contains_outer()
        && !refs.is_empty()
        && refs.into_iter().all(|col| {
            join.schema
                .index_of_column(col)
                .is_ok_and(|idx| idx < left_len)
                && join.left.schema().has_column(col)
        })
}

fn extract_inner_lateral_left_on_conjuncts(join: &mut Join) -> Vec<Expr> {
    if join.join_type != JoinType::Inner {
        return Vec::new();
    }
    let Some(join_filter) = join.filter.take() else {
        return Vec::new();
    };
    let left_len = join.left.schema().fields().len();
    let mut left_push = Vec::new();
    let mut keep = Vec::new();
    for conj in split_conjunction_owned(join_filter) {
        if is_lateral_left_only_conjunct(&conj, join, left_len) {
            if !left_push.contains(&conj) {
                left_push.push(conj);
            }
        } else {
            keep.push(conj);
        }
    }
    join.filter = conjunction(keep);
    left_push
}

fn rewrite_scope_filter_node(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    physical_uncorrelated: bool,
) -> Result<Transformed<LogicalPlan>> {
    match plan {
        LogicalPlan::Join(mut join)
            if extract_lateral_subquery_ref(join.right.as_ref()).is_some() =>
        {
            let left_push = extract_inner_lateral_left_on_conjuncts(&mut join);
            if let Some(pushed_pred) = conjunction(left_push) {
                join.left = Arc::new(LogicalPlan::Filter(Filter::try_new(
                    pushed_pred,
                    join.left,
                )?));
                return Ok(Transformed::yes(LogicalPlan::Join(join)));
            }
            Ok(Transformed::no(LogicalPlan::Join(join)))
        }
        LogicalPlan::Filter(filter) => {
            let (filter, merged_changed) = collapse_stacked_filters(filter)?;
            let mut kept_conjuncts = Vec::new();
            let mut candidate_conjuncts = Vec::new();
            let subquery_proj = match filter.input.as_ref() {
                LogicalPlan::Projection(proj)
                    if proj
                        .expr
                        .iter()
                        .any(|e| contains_scalar_subquery_to_rewrite(e, physical_uncorrelated)) =>
                {
                    Some(proj)
                }
                _ => None,
            };
            for conj in split_conjunction_owned(filter.predicate.clone()) {
                let refs_subquery_proj_col = subquery_proj.is_some_and(|proj| {
                    conj.column_refs().into_iter().any(|col| {
                        proj.schema
                            .index_of_column(col)
                            .ok()
                            .and_then(|idx| proj.expr.get(idx))
                            .is_some_and(|e| {
                                contains_scalar_subquery_to_rewrite(e, physical_uncorrelated)
                            })
                    })
                });
                if conj.is_volatile() || expr_contains_any_subquery(&conj) || refs_subquery_proj_col
                {
                    kept_conjuncts.push(conj);
                } else {
                    candidate_conjuncts.push(conj);
                }
            }

            let is_lateral_join = matches!(
                filter.input.as_ref(),
                LogicalPlan::Join(join)
                    if extract_lateral_subquery_ref(join.right.as_ref()).is_some()
            );

            if kept_conjuncts.is_empty() {
                let res = if is_lateral_join {
                    push_down_lateral_join_left_filter(filter, merged_changed)?
                } else {
                    PushDownFilter.rewrite(LogicalPlan::Filter(filter), config)?
                };
                return Ok(Transformed::new(
                    res.data,
                    res.transformed || merged_changed,
                    res.tnr,
                ));
            }

            let Some(candidate_pred) = conjunction(candidate_conjuncts) else {
                return Ok(Transformed::new_transformed(
                    LogicalPlan::Filter(filter),
                    merged_changed,
                ));
            };
            let candidate_filter = Filter::try_new(candidate_pred, Arc::clone(&filter.input))?;
            let pushed = if is_lateral_join {
                push_down_lateral_join_left_filter(candidate_filter, false)?
            } else {
                PushDownFilter.rewrite(LogicalPlan::Filter(candidate_filter), config)?
            };
            if !pushed.transformed {
                return Ok(Transformed::new_transformed(
                    LogicalPlan::Filter(filter),
                    merged_changed,
                ));
            }
            let out = match conjunction(kept_conjuncts) {
                Some(kept_pred) => {
                    LogicalPlan::Filter(Filter::try_new(kept_pred, Arc::new(pushed.data))?)
                }
                None => pushed.data,
            };
            Ok(Transformed::new(out, true, pushed.tnr))
        }
        other => PushDownFilter.rewrite(other, config),
    }
}

fn push_down_lateral_join_left_filter(
    mut filter: Filter,
    merged_changed: bool,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join_ref) = filter.input.as_ref() else {
        return Ok(Transformed::new_transformed(
            LogicalPlan::Filter(filter),
            merged_changed,
        ));
    };
    if !matches!(join_ref.join_type, JoinType::Inner | JoinType::Left) {
        return Ok(Transformed::new_transformed(
            LogicalPlan::Filter(filter),
            merged_changed,
        ));
    }
    let mut join = match Arc::unwrap_or_clone(filter.input) {
        LogicalPlan::Join(join) => join,
        other => {
            filter.input = Arc::new(other);
            return Ok(Transformed::new_transformed(
                LogicalPlan::Filter(filter),
                merged_changed,
            ));
        }
    };
    let left_len = join.left.schema().fields().len();
    let mut left_push = Vec::new();
    let mut keep = Vec::new();
    for conj in split_conjunction_owned(filter.predicate.clone()) {
        if is_lateral_left_only_conjunct(&conj, &join, left_len) {
            if !left_push.contains(&conj) {
                left_push.push(conj);
            }
        } else {
            keep.push(conj);
        }
    }
    for conj in extract_inner_lateral_left_on_conjuncts(&mut join) {
        if !left_push.contains(&conj) {
            left_push.push(conj);
        }
    }
    let Some(pushed_pred) = conjunction(left_push) else {
        filter.input = Arc::new(LogicalPlan::Join(join));
        return Ok(Transformed::new_transformed(
            LogicalPlan::Filter(filter),
            merged_changed,
        ));
    };
    join.left = Arc::new(LogicalPlan::Filter(Filter::try_new(
        pushed_pred,
        join.left,
    )?));
    let rebuilt_join = LogicalPlan::Join(join);
    let out = match conjunction(keep) {
        Some(kept_pred) => LogicalPlan::Filter(Filter::try_new(kept_pred, Arc::new(rebuilt_join))?),
        None => rebuilt_join,
    };
    Ok(Transformed::yes(out))
}

pub(crate) fn aggregate_pushable_targets(
    agg: &Aggregate,
    require_ephemeral_first_value: bool,
) -> Option<Vec<Option<Expr>>> {
    if agg.group_expr.is_empty()
        || (require_ephemeral_first_value && agg.aggr_expr.is_empty())
        || has_grouping_set(&agg.group_expr)
        || agg.schema.fields().len() != agg.group_expr.len() + agg.aggr_expr.len()
    {
        return None;
    }

    let mut pushable_targets: Vec<Option<Expr>> = Vec::with_capacity(agg.schema.fields().len());
    for g_expr in &agg.group_expr {
        let inner = strip_aliases(g_expr);
        if is_pure_scalar_target(inner) {
            pushable_targets.push(Some(inner.clone()));
        } else {
            pushable_targets.push(None);
        }
    }

    if agg.aggr_expr.is_empty() {
        return (!require_ephemeral_first_value).then_some(pushable_targets);
    }

    let in_schema = agg.input.schema();
    let ephemeral_preserved =
        ephemeral_row_id_determinants(&agg.input).and_then(|(row_id_idx, preserved)| {
            agg.group_expr
                .iter()
                .any(|g| {
                    matches!(
                        strip_aliases(g),
                        Expr::Column(col) if in_schema.index_of_column(col).ok() == Some(row_id_idx)
                    )
                })
                .then_some(preserved)
        });

    let mut has_preserved_first_value = false;
    for a_expr in &agg.aggr_expr {
        let target = if let Expr::AggregateFunction(agg_fn) = strip_aliases(a_expr)
            && (agg_fn.func.inner().is::<FirstValue>()
                || agg_fn
                    .func
                    .inner()
                    .is::<datafusion::functions_aggregate::first_last::FirstValue>())
            && agg_fn.params.filter.is_none()
            && agg_fn.params.order_by.is_empty()
            && let [arg] = agg_fn.params.args.as_slice()
        {
            let stripped_arg = strip_aliases(arg);
            if let Some(ref preserved_indices) = ephemeral_preserved
                && let Expr::Column(col) = stripped_arg
                && let Ok(idx) = in_schema.index_of_column(col)
                && idx < in_schema.fields().len()
                && preserved_indices.contains(&idx)
            {
                has_preserved_first_value = true;
                let (in_q, in_f) = in_schema.qualified_field(idx);
                Some(Expr::Column(Column::new(
                    in_q.cloned(),
                    in_f.name().clone(),
                )))
            } else if !require_ephemeral_first_value
                && is_pure_scalar_target(stripped_arg)
                && agg
                    .group_expr
                    .iter()
                    .any(|g| strip_aliases(g) == stripped_arg)
                && stripped_arg
                    .get_type(in_schema)
                    .is_ok_and(|dt| !NormalizeFloatKeys::has_float(&dt))
            {
                Some(stripped_arg.clone())
            } else {
                None
            }
        } else {
            None
        };
        pushable_targets.push(target);
    }

    if require_ephemeral_first_value && !has_preserved_first_value {
        return None;
    }
    Some(pushable_targets)
}

fn push_down_ephemeral_row_id_aggregate(keep_filter: Filter) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Aggregate(agg) = keep_filter.input.as_ref() else {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    };
    let Some(pushable_targets) = aggregate_pushable_targets(agg, true) else {
        return Ok(Transformed::no(LogicalPlan::Filter(keep_filter)));
    };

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
pub(crate) fn ephemeral_row_id_determinants(plan: &LogicalPlan) -> Option<(usize, HashSet<usize>)> {
    match plan {
        LogicalPlan::Extension(ext) => {
            let any = ext.node.as_any();
            if let Some(mono) = any.downcast_ref::<MonotonicIdNode>() {
                if !mono.is_ephemeral_row_id() {
                    return None;
                }
                let schema = ext.node.schema();
                let row_id_idx = schema
                    .index_of_column(&Column::new_unqualified(mono.column_name()))
                    .ok()?;
                let preserved = (0..schema.fields().len()).collect();
                return Some((row_id_idx, preserved));
            }
            if (any.is::<ExplicitRepartitionNode>()
                || any.is::<RequiredSortNode>()
                || any.is::<SortWithinPartitionsNode>())
                && let [input] = ext.node.inputs().as_slice()
            {
                return ephemeral_row_id_determinants(input);
            }
            None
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
