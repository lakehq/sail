// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Filter, Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair,
    JoinKind, Origin, PlanGraph, Relation, RelationId, RelationKind, RelationSchema, SymbolId,
};
use sail_plan_core::rewrite::{combine_conjuncts, require_mapped_relation, split_conjuncts};

use crate::logical::rewrite_subqueries::filter::rewrite_filter_conjuncts;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, build_join_schema, expr_uses_only_schema, expressions_contain_subquery,
    project_to_attributes,
};
use crate::logical::rewrite_subqueries::scalar::rewrite_scalar_subqueries_in_expr;

pub(crate) fn join_condition_contains_subquery(
    graph: &PlanGraph,
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
) -> bool {
    let Deferred::Ready(cond) = condition else {
        return false;
    };
    if let Some(filter) = cond.filter
        && expressions_contain_subquery(graph, &[filter])
    {
        return true;
    }
    let mut i = 0usize;
    while i < cond.equi_keys.len() {
        if expressions_contain_subquery(graph, &[cond.equi_keys[i].left, cond.equi_keys[i].right]) {
            return true;
        }
        i += 1;
    }
    false
}

fn wrap_optional_residual_filter(
    graph: &mut PlanGraph,
    current: RelationId,
    residuals: &[ExpressionId],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let Some(residual_pred) =
        combine_conjuncts(graph, residuals, ctx.boolean_type, ctx.and_name, ctx.origin)?
    else {
        return Ok(current);
    };
    let cur_schema = graph.require_relation_schema(current, ctx.origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: current,
            predicate: residual_pred,
        }),
        schema: Deferred::Ready(cur_schema),
        origin: ctx.origin,
    })
}

fn rewrite_inner_join_with_subqueries(
    graph: &mut PlanGraph,
    join: Join,
    combined_filter: Option<ExpressionId>,
    orig_out_schema: RelationSchema,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let base_join = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(join),
        schema: Deferred::Ready(orig_out_schema.clone()),
        origin,
    })?;
    let Some(pred) = combined_filter else {
        return Ok(base_join);
    };
    let conjuncts = split_conjuncts(graph, pred)?;
    let mut residuals = Vec::new();
    let current = rewrite_filter_conjuncts(
        graph,
        base_join,
        conjuncts.as_slice(),
        mapped,
        &mut residuals,
        ctx,
    )?;
    let filtered = wrap_optional_residual_filter(graph, current, residuals.as_slice(), ctx)?;
    let final_schema = graph.require_relation_schema(filtered, origin)?.clone();
    if final_schema.attributes.len() != orig_out_schema.attributes.len() {
        return project_to_attributes(
            graph,
            filtered,
            orig_out_schema.attributes.as_slice(),
            origin,
        );
    }
    Ok(filtered)
}

fn rewrite_outer_join_filter(
    graph: &mut PlanGraph,
    left: &mut RelationId,
    right: &mut RelationId,
    combined_filter: Option<ExpressionId>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<ExpressionId>> {
    let Some(filter_expr) = combined_filter else {
        return Ok(None);
    };
    if !expressions_contain_subquery(graph, &[filter_expr]) {
        return Ok(Some(filter_expr));
    }
    let (next_left, f1) =
        rewrite_scalar_subqueries_in_expr(graph, *left, filter_expr, mapped, ctx)?;
    *left = next_left;
    if !expressions_contain_subquery(graph, &[f1]) {
        return Ok(Some(f1));
    }
    let (next_right, f2) = rewrite_scalar_subqueries_in_expr(graph, *right, f1, mapped, ctx)?;
    *right = next_right;
    Ok(Some(f2))
}

pub(crate) fn rewrite_join_with_subqueries(
    graph: &mut PlanGraph,
    join: Join,
    orig_schema_deferred: Deferred<RelationSchema, ()>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let mut left = require_mapped_relation(mapped, join.left, origin)?;
    let mut right = require_mapped_relation(mapped, join.right, origin)?;
    let left_schema = graph.require_relation_schema(left, origin)?.clone();
    let right_schema = graph.require_relation_schema(right, origin)?.clone();
    let orig_out_schema =
        resolve_join_out_schema(orig_schema_deferred, join.kind, &left_schema, &right_schema);
    let Deferred::Ready(cond) = join.condition else {
        return Err(PlanError::ConstraintViolation { origin });
    };

    let (kept_equi, mut extra_filters) =
        split_subquery_join_equi_keys(graph, cond.equi_keys, ctx.boolean_type, origin)?;
    if let Some(f) = cond.filter {
        extra_filters.push(f);
    }
    let combined_filter = combine_conjuncts(
        graph,
        extra_filters.as_slice(),
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;

    if join.kind == JoinKind::Inner {
        let inner_join = Join {
            left,
            right,
            kind: JoinKind::Inner,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: kept_equi,
                filter: None,
                null_aware: cond.null_aware,
            }),
            join_data_type: join.join_data_type,
            strategy: join.strategy,
        };
        return rewrite_inner_join_with_subqueries(
            graph,
            inner_join,
            combined_filter,
            orig_out_schema,
            mapped,
            ctx,
        );
    }

    // Non-inner join: rewrite uncorrelated / left-side subqueries on `left` and
    // right-side subqueries on `right`, then project back to `orig_out_schema`.
    let final_filter =
        rewrite_outer_join_filter(graph, &mut left, &mut right, combined_filter, mapped, ctx)?;
    let updated_left_schema = graph.require_relation_schema(left, origin)?.clone();
    let updated_right_schema = graph.require_relation_schema(right, origin)?.clone();
    let updated_join_schema =
        build_join_schema(join.kind, &updated_left_schema, &updated_right_schema);
    let needs_proj = updated_join_schema.attributes.len() != orig_out_schema.attributes.len();
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left,
            right,
            kind: join.kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: kept_equi,
                filter: final_filter,
                null_aware: cond.null_aware,
            }),
            join_data_type: join.join_data_type,
            strategy: join.strategy,
        }),
        schema: Deferred::Ready(updated_join_schema),
        origin,
    })?;
    if needs_proj {
        project_to_attributes(graph, joined, orig_out_schema.attributes.as_slice(), origin)
    } else {
        Ok(joined)
    }
}

pub(crate) fn split_join_equi_keys(
    graph: &mut PlanGraph,
    filter: Option<ExpressionId>,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<JoinKeyPair>, Option<ExpressionId>)> {
    let Some(pred) = filter else {
        return Ok((Vec::new(), None));
    };
    let conjuncts = split_conjuncts(graph, pred)?;
    let mut equi_keys = Vec::new();
    let mut residuals = Vec::new();
    for &c in &conjuncts {
        if let Some(pair) = try_extract_equi_pair(graph, c, left_schema, right_schema) {
            equi_keys.push(pair);
        } else {
            residuals.push(c);
        }
    }
    let residual_filter =
        combine_conjuncts(graph, residuals.as_slice(), boolean_type, and_name, origin)?;
    Ok((equi_keys, residual_filter))
}

fn split_subquery_join_equi_keys(
    graph: &mut PlanGraph,
    equi_keys: Vec<JoinKeyPair>,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(Vec<JoinKeyPair>, Vec<ExpressionId>)> {
    let mut kept_equi = Vec::with_capacity(equi_keys.len());
    let mut extra_filters = Vec::new();
    for pair in equi_keys {
        if expressions_contain_subquery(graph, &[pair.left, pair.right]) {
            let eq_sym = graph.intern_symbol("__sail_join_eq")?;
            let eq_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::Equal,
                    left: pair.left,
                    right: pair.right,
                },
                field: Deferred::Ready(Field::new(eq_sym, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            extra_filters.push(eq_expr);
        } else {
            kept_equi.push(pair);
        }
    }
    Ok((kept_equi, extra_filters))
}

fn resolve_join_out_schema(
    orig_schema_deferred: Deferred<RelationSchema, ()>,
    kind: JoinKind,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> RelationSchema {
    match orig_schema_deferred {
        Deferred::Ready(s) => s,
        Deferred::Pending(_) => build_join_schema(kind, left_schema, right_schema),
    }
}

fn try_extract_equi_pair(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let (null_safe, left_expr, right_expr) = match expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => (false, left, right),
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } => (true, left, right),
        _ => return None,
    };
    let left_in_left = expr_uses_only_schema(graph, left_expr, left_schema);
    let right_in_right = expr_uses_only_schema(graph, right_expr, right_schema);
    if left_in_left && right_in_right {
        return Some(JoinKeyPair {
            left: left_expr,
            right: right_expr,
            null_safe,
        });
    }
    let left_in_right = expr_uses_only_schema(graph, left_expr, right_schema);
    let right_in_left = expr_uses_only_schema(graph, right_expr, left_schema);
    if left_in_right && right_in_left {
        return Some(JoinKeyPair {
            left: right_expr,
            right: left_expr,
            null_safe,
        });
    }
    None
}
