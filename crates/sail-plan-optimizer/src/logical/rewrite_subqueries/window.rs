// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AttributeId, ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Origin, PlanGraph, Relation, RelationId, RelationKind, RelationSchema,
    WindowExpression, WindowItem, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, append_tail_attributes, expressions_contain_subquery,
    project_to_attributes,
};
use crate::logical::rewrite_subqueries::scalar::rewrite_scalar_subqueries_in_expr;

fn window_items_contain_subquery(graph: &PlanGraph, items: &[WindowItem]) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if expressions_contain_subquery(graph, &[items[i].expression]) {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn rewrite_window_with_subqueries(
    graph: &mut PlanGraph,
    mut win: WindowRelation,
    orig_schema_deferred: Deferred<RelationSchema, ()>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let orig_input = require_mapped_relation(mapped, win.input, origin)?;
    if !window_items_contain_subquery(graph, win.items.as_slice()) {
        win.input = orig_input;
        return graph.add_relation_detached(Relation {
            kind: RelationKind::Window(win),
            schema: orig_schema_deferred,
            origin,
        });
    }
    let orig_in_schema = graph.require_relation_schema(orig_input, origin)?.clone();
    let orig_out_schema = match orig_schema_deferred {
        Deferred::Ready(s) => s,
        Deferred::Pending(_) => return Err(PlanError::ConstraintViolation { origin }),
    };
    let (current, rewritten_items) =
        rewrite_window_items_subqueries(graph, orig_input, win.items, mapped, ctx)?;
    let cur_in_schema = graph.require_relation_schema(current, origin)?.clone();
    let added_cols = cur_in_schema.attributes.len() != orig_in_schema.attributes.len();
    let mut win_out_attrs = cur_in_schema.attributes.clone();
    append_tail_attributes(
        &mut win_out_attrs,
        orig_out_schema.attributes.as_slice(),
        orig_in_schema.attributes.len(),
    );
    let win_relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Window(WindowRelation {
            input: current,
            items: rewritten_items,
        }),
        schema: Deferred::Ready(RelationSchema::new(win_out_attrs)),
        origin,
    })?;
    if added_cols {
        project_to_attributes(
            graph,
            win_relation,
            orig_out_schema.attributes.as_slice(),
            origin,
        )
    } else {
        Ok(win_relation)
    }
}

pub(crate) fn rebuild_window_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut win: WindowRelation,
    win_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    wrapper_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    let extra_partition_exprs =
        collect_window_corr_exprs(graph, current_schema, inner_corr_attrs, wrapper_origin)?;
    let rewritten_items = rewrite_window_items_with_corr(graph, win.items, &extra_partition_exprs)?;
    win.input = rebuilt;
    win.items = rewritten_items;
    let win_item_count = win.items.len();
    let old_total = win_schema.attributes.len();
    #[expect(clippy::implicit_saturating_sub)]
    let tail_start = if old_total >= win_item_count {
        old_total - win_item_count
    } else {
        0
    };
    let mut next_attrs = current_schema.attributes.clone();
    let mut i = tail_start;
    while i < old_total {
        next_attrs.push(win_schema.attributes[i].clone());
        i += 1;
    }
    let next_schema = RelationSchema::new(next_attrs);
    let relation_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Window(win),
        schema: Deferred::Ready(next_schema.clone()),
        origin: wrapper_origin,
    })?;
    Ok((relation_id, next_schema))
}

fn rewrite_window_items_subqueries(
    graph: &mut PlanGraph,
    mut current: RelationId,
    items: Vec<WindowItem>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Vec<WindowItem>)> {
    let mut rewritten_items = Vec::with_capacity(items.len());
    for item in items {
        let (next_in, rewritten_expr) =
            rewrite_scalar_subqueries_in_expr(graph, current, item.expression, mapped, ctx)?;
        current = next_in;
        rewritten_items.push(WindowItem {
            expression: rewritten_expr,
            alias: item.alias,
        });
    }
    Ok((current, rewritten_items))
}

fn collect_window_corr_exprs(
    graph: &mut PlanGraph,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    wrapper_origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut extra_partition_exprs = Vec::new();
    for &attr_id in inner_corr_attrs {
        if let Some(src_attr) = current_schema.find_attribute(attr_id).cloned() {
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
                field: Deferred::Ready(src_attr.field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: wrapper_origin,
            })?;
            extra_partition_exprs.push(col_expr);
        }
    }
    Ok(extra_partition_exprs)
}

fn rewrite_window_items_with_corr(
    graph: &mut PlanGraph,
    items: Vec<WindowItem>,
    extra_partition_exprs: &[ExpressionId],
) -> PlanResult<Vec<WindowItem>> {
    let mut rewritten_items = Vec::with_capacity(items.len());
    for item in items {
        let rewritten_expr =
            prepend_window_partitions(graph, item.expression, extra_partition_exprs)?;
        rewritten_items.push(WindowItem {
            expression: rewritten_expr,
            alias: item.alias,
        });
    }
    Ok(rewritten_items)
}

fn prepend_window_partitions(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    extra: &[ExpressionId],
) -> PlanResult<ExpressionId> {
    if extra.is_empty() {
        return Ok(expr_id);
    }
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(expr_id);
    };
    let ExpressionKind::Window(win) = expr.kind else {
        return Ok(expr_id);
    };
    let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = win.spec
    else {
        return Ok(expr_id);
    };
    let mut partition_by_with_corr = Vec::with_capacity(extra.len() + partition_by.len());
    for &e in extra {
        partition_by_with_corr.push(e);
    }
    for e in partition_by {
        partition_by_with_corr.push(e);
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::Window(WindowExpression {
            function: win.function,
            spec: WindowSpec::Inline {
                cluster_by,
                partition_by: partition_by_with_corr,
                order_by,
                frame,
            },
        }),
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })
}
