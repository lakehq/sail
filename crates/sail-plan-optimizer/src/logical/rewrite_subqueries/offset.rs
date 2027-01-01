// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Attribute, BinaryOperator, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, Join, JoinCondition,
    JoinKeyPair, JoinKind, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem, SortOrderExpression, TypedValue, Value, WindowExpression,
    WindowItem, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::combine_conjuncts;

use crate::logical::rewrite_subqueries::SubqueryPreparedCallKind;
use crate::logical::rewrite_subqueries::filter::strip_outer_filter;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, add_prepared_system_call, build_join_schema, wrap_false_filter,
};
use crate::logical::rewrite_subqueries::in_subquery::build_in_subquery_key_pairs;
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;

pub(crate) struct TopLimitSortInfo {
    inner: RelationId,
    sort_order: Vec<SortOrderExpression>,
    offset: u64,
    fetch: Option<u64>,
    has_limit_or_sort: bool,
    mapped_first_attr: Option<Attribute>,
}

#[derive(Clone, Copy)]
pub(crate) struct InSubqueryTopLimitInput<'a> {
    pub(crate) left: RelationId,
    pub(crate) left_schema: &'a RelationSchema,
    pub(crate) left_expr: ExpressionId,
    pub(crate) orig_sub_schema: &'a RelationSchema,
    pub(crate) negated: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct LateralTopLimitInput<'a> {
    pub(crate) left: RelationId,
    pub(crate) left_schema: &'a RelationSchema,
    pub(crate) right: RelationId,
    pub(crate) join_kind: JoinKind,
    pub(crate) lateral_condition: Option<ExpressionId>,
}

pub(crate) fn effective_subquery_after_top_sort(
    subquery: RelationId,
    top: &TopLimitSortInfo,
) -> RelationId {
    if top.has_limit_or_sort && top.fetch.is_none() && top.offset == 0 {
        top.inner
    } else {
        subquery
    }
}

fn has_limit_or_sort_below(graph: &PlanGraph, mut rel_id: RelationId) -> bool {
    let mut steps = 0usize;
    while steps < 16 {
        steps += 1;
        let Some(rel) = graph.relation(rel_id) else {
            return false;
        };
        match &rel.kind {
            RelationKind::Limit(_) | RelationKind::Sort(_) => return true,
            RelationKind::SubqueryAlias(a) => rel_id = a.input,
            RelationKind::Project(p) => {
                if p.items.len() == 1
                    && let SelectItem::Expression { expression, .. } = p.items[0]
                    && let Some(expr_node) = graph.expression(expression)
                    && matches!(
                        expr_node.kind,
                        ExpressionKind::Column(ColumnReference::Resolved(_))
                    )
                {
                    rel_id = p.input;
                } else {
                    return false;
                }
            }
            _ => return false,
        }
    }
    false
}

pub(crate) fn extract_top_limit_and_sort(
    graph: &PlanGraph,
    subquery: RelationId,
) -> TopLimitSortInfo {
    let mut cur = subquery;
    let mut sort_order = Vec::new();
    let mut offset = 0u64;
    let mut fetch = None;
    let mut has_limit_or_sort = false;
    let mut mapped_first_attr = None;
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            break;
        }
        visited[idx] = true;
        let Some(relation) = graph.relation(cur) else {
            break;
        };
        match &relation.kind {
            RelationKind::Limit(limit) => {
                has_limit_or_sort = true;
                if let Some(f) = limit.resolved_fetch {
                    fetch = match fetch {
                        Some(prev) => Some(if f < prev { f } else { prev }),
                        None => Some(f),
                    };
                }
                if let Some(s) = limit.resolved_skip {
                    offset = offset.saturating_add(s);
                }
                cur = limit.input;
            }
            RelationKind::Sort(sort) => {
                has_limit_or_sort = true;
                if sort_order.is_empty() {
                    sort_order = sort.order.clone();
                }
                if let Some(f) = sort.fetch {
                    fetch = match fetch {
                        Some(prev) => Some(if f < prev { f } else { prev }),
                        None => Some(f),
                    };
                }
                cur = sort.input;
            }
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            RelationKind::Project(proj)
                if !has_limit_or_sort
                    && proj.items.len() == 1
                    && has_limit_or_sort_below(graph, proj.input) =>
            {
                if let SelectItem::Expression { expression, .. } = proj.items[0]
                    && let Some(expr) = graph.expression(expression)
                    && let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind
                    && let Some(in_schema) = graph.relation_schema(proj.input)
                    && let Some(attr) = in_schema.find_attribute(attr_id)
                {
                    mapped_first_attr = Some(attr.clone());
                    cur = proj.input;
                } else {
                    break;
                }
            }
            _ => break,
        }
    }
    TopLimitSortInfo {
        inner: cur,
        sort_order,
        offset,
        fetch,
        has_limit_or_sort,
        mapped_first_attr,
    }
}

pub(crate) fn try_handle_in_subquery_top_limit(
    graph: &mut PlanGraph,
    input: InSubqueryTopLimitInput<'_>,
    top: &TopLimitSortInfo,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<RelationId>> {
    if !top.has_limit_or_sort {
        return Ok(None);
    }
    let origin = ctx.origin;
    match top.fetch {
        Some(0) => {
            if input.negated {
                return Ok(Some(input.left));
            }
            let empty_relation = wrap_false_filter(
                graph,
                input.left,
                input.left_schema,
                ctx.boolean_type,
                origin,
            )?;
            return Ok(Some(empty_relation));
        }
        None if top.offset == 0 => return Ok(None),
        _ => {}
    }
    let Some((windowed_sub, mut equi_keys)) =
        try_rewrite_correlated_limit_subquery(graph, input.left_schema, top, ctx)?
    else {
        return Ok(None);
    };
    let in_keys =
        build_in_subquery_key_pairs(graph, input.left_expr, input.orig_sub_schema, origin)?;
    for pair in in_keys {
        equi_keys.push(pair);
    }
    let kind = if input.negated {
        JoinKind::LeftAnti
    } else {
        JoinKind::LeftSemi
    };
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: input.left,
            right: windowed_sub,
            kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: None,
                null_aware: input.negated,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(input.left_schema.clone()),
        origin,
    })?;
    Ok(Some(joined))
}

pub(crate) fn try_handle_lateral_join_top_limit(
    graph: &mut PlanGraph,
    input: LateralTopLimitInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<RelationId>> {
    let origin = ctx.origin;
    let top = extract_top_limit_and_sort(graph, input.right);
    if !top.has_limit_or_sort {
        return Ok(None);
    }
    let orig_right_schema = graph.require_relation_schema(input.right, origin)?.clone();
    match top.fetch {
        Some(0) => {
            let false_val = graph.add_value(Value::Boolean(false))?;
            let false_sym = graph.intern_symbol("false")?;
            let false_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: ctx.boolean_type,
                    value: Some(false_val),
                }),
                field: Deferred::Ready(Field::new(false_sym, ctx.boolean_type, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            let empty_right = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: input.right,
                    predicate: false_expr,
                }),
                schema: Deferred::Ready(orig_right_schema.clone()),
                origin,
            })?;
            let out_schema =
                build_join_schema(input.join_kind, input.left_schema, &orig_right_schema);
            let joined = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: input.left,
                    right: empty_right,
                    kind: input.join_kind,
                    condition: Deferred::Ready(JoinCondition {
                        equi_keys: Vec::new(),
                        filter: input.lateral_condition,
                        null_aware: false,
                    }),
                    join_data_type: None,
                    strategy: Deferred::pending(),
                }),
                schema: Deferred::Ready(out_schema),
                origin,
            })?;
            return Ok(Some(joined));
        }
        None if top.offset == 0 => return Ok(None),
        _ => {}
    }
    let Some((windowed_sub, equi_keys)) =
        try_rewrite_correlated_limit_subquery(graph, input.left_schema, &top, ctx)?
    else {
        return Ok(None);
    };
    let win_schema = graph.require_relation_schema(windowed_sub, origin)?.clone();
    let joined_schema = build_join_schema(input.join_kind, input.left_schema, &win_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: input.left,
            right: windowed_sub,
            kind: input.join_kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: input.lateral_condition,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(joined_schema),
        origin,
    })?;
    let expected_out = build_join_schema(input.join_kind, input.left_schema, &orig_right_schema);
    let proj_items =
        build_attribute_passthrough_items(graph, expected_out.attributes.as_slice(), origin)?;
    let projected = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: joined,
            items: proj_items,
        }),
        schema: Deferred::Ready(expected_out),
        origin,
    })?;
    Ok(Some(projected))
}

pub(crate) fn try_handle_scalar_subquery_top_limit(
    graph: &mut PlanGraph,
    current: RelationId,
    left_schema: &RelationSchema,
    first_attr: &Attribute,
    top: &TopLimitSortInfo,
    orig_nullable: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    if !top.has_limit_or_sort {
        return Ok(None);
    }
    let origin = ctx.origin;
    match top.fetch {
        Some(0) => {
            let mut null_field = first_attr.field.clone();
            null_field.nullable = orig_nullable;
            let lit_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: first_attr.field.data_type,
                    value: None,
                }),
                field: Deferred::Ready(null_field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            return Ok(Some((current, lit_expr)));
        }
        None if top.offset == 0 => return Ok(None),
        _ => {}
    }
    let Some((windowed_sub, equi_keys)) =
        try_rewrite_correlated_limit_subquery(graph, left_schema, top, ctx)?
    else {
        return Ok(None);
    };
    let win_schema = graph.require_relation_schema(windowed_sub, origin)?.clone();
    let out_schema = build_join_schema(JoinKind::LeftOuter, left_schema, &win_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: current,
            right: windowed_sub,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: None,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(out_schema),
        origin,
    })?;
    let eff_attr = match &top.mapped_first_attr {
        Some(a) => a,
        None => first_attr,
    };
    let mut col_field = eff_attr.field.clone();
    col_field.nullable = orig_nullable;
    let col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(eff_attr.id)),
        field: Deferred::Ready(col_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok(Some((joined, col_expr)))
}

fn try_rewrite_correlated_limit_subquery(
    graph: &mut PlanGraph,
    left_schema: &RelationSchema,
    top: &TopLimitSortInfo,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<(RelationId, Vec<JoinKeyPair>)>> {
    let origin = ctx.origin;
    let (clean_inner, corr_filter) = strip_outer_filter(graph, top.inner, ctx)?;
    let Some(corr_pred) = corr_filter else {
        return Ok(None);
    };
    let clean_schema = graph.require_relation_schema(clean_inner, origin)?.clone();
    let (equi_keys, residual_filter) = split_join_equi_keys(
        graph,
        Some(corr_pred),
        left_schema,
        &clean_schema,
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;
    if equi_keys.is_empty() || residual_filter.is_some() {
        return Ok(None);
    }
    let mut partition_by = Vec::with_capacity(equi_keys.len());
    for pair in &equi_keys {
        partition_by.push(pair.right);
    }
    let (win_relation, rn_attr) = build_row_number_window_relation(
        graph,
        clean_inner,
        &clean_schema,
        partition_by,
        top.sort_order.as_slice(),
        ctx,
    )?;
    let filtered =
        build_rn_range_filter(graph, win_relation, &rn_attr, top.offset, top.fetch, ctx)?;
    Ok(Some((filtered, equi_keys)))
}

fn build_attribute_passthrough_items(
    graph: &mut PlanGraph,
    attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(attrs.len());
    let mut i = 0usize;
    while i < attrs.len() {
        let attr = &attrs[i];
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(attr.field.name),
            metadata: None,
        });
        i += 1;
    }
    Ok(items)
}

pub(crate) fn build_row_number_window_relation(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    partition_by: Vec<ExpressionId>,
    sort_order: &[SortOrderExpression],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Attribute)> {
    let origin = ctx.origin;
    let rn_col_name = graph.intern_symbol("__sail_corr_rn")?;
    let (call_expr, rn_type, rn_nullable) = add_prepared_system_call(
        graph,
        ctx,
        SubqueryPreparedCallKind::RowNumber,
        Vec::new(),
        rn_col_name,
        &DataType::Int32,
        false,
    )?;
    let win_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Window(WindowExpression {
            function: call_expr,
            spec: WindowSpec::Inline {
                cluster_by: Vec::new(),
                partition_by,
                order_by: sort_order.to_vec(),
                frame: None,
            },
        }),
        field: Deferred::Ready(Field::new(rn_col_name, rn_type, rn_nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let rn_attr_id = graph.allocate_attribute_id()?;
    let rn_attr = Attribute {
        id: rn_attr_id,
        field: Field::new(rn_col_name, rn_type, rn_nullable),
    };
    let mut out_attrs = input_schema.attributes.clone();
    out_attrs.push(rn_attr.clone());
    let win_relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Window(WindowRelation {
            input,
            items: vec![WindowItem {
                expression: win_expr,
                alias: rn_col_name,
            }],
        }),
        schema: Deferred::Ready(RelationSchema::new(out_attrs)),
        origin,
    })?;
    Ok((win_relation, rn_attr))
}

struct RnBoundSpec<'a> {
    bound: u64,
    lit_name: &'a str,
    cmp_name: &'a str,
    operator: BinaryOperator,
}

fn build_rn_bound_predicate(
    graph: &mut PlanGraph,
    rn_col: ExpressionId,
    int32_type: DataTypeId,
    spec: RnBoundSpec<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<ExpressionId> {
    let origin = ctx.origin;
    let bound_i32 = if spec.bound > i32::MAX as u64 {
        i32::MAX
    } else {
        spec.bound as i32
    };
    let lit_sym = graph.intern_symbol(spec.lit_name)?;
    let lit_val = graph.add_value(Value::Int32(bound_i32))?;
    let lit_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(lit_val),
        }),
        field: Deferred::Ready(Field::new(lit_sym, int32_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cmp_sym = graph.intern_symbol(spec.cmp_name)?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: spec.operator,
            left: rn_col,
            right: lit_expr,
        },
        field: Deferred::Ready(Field::new(cmp_sym, ctx.boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn append_optional_rn_offset_pred(
    graph: &mut PlanGraph,
    rn_col: ExpressionId,
    int32_type: DataTypeId,
    offset: u64,
    ctx: SubqueryRewriteContext<'_>,
    preds: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    if offset == 0 {
        return Ok(());
    }
    let gt_expr = build_rn_bound_predicate(
        graph,
        rn_col,
        int32_type,
        RnBoundSpec {
            bound: offset,
            lit_name: "__sail_rn_off",
            cmp_name: "__sail_rn_gt",
            operator: BinaryOperator::GreaterThan,
        },
        ctx,
    )?;
    preds.push(gt_expr);
    Ok(())
}

fn append_optional_rn_fetch_pred(
    graph: &mut PlanGraph,
    rn_col: ExpressionId,
    int32_type: DataTypeId,
    offset: u64,
    fetch: Option<u64>,
    ctx: SubqueryRewriteContext<'_>,
    preds: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let Some(lim) = fetch else {
        return Ok(());
    };
    let lte_expr = build_rn_bound_predicate(
        graph,
        rn_col,
        int32_type,
        RnBoundSpec {
            bound: offset.saturating_add(lim),
            lit_name: "__sail_rn_end",
            cmp_name: "__sail_rn_lte",
            operator: BinaryOperator::LessThanOrEqual,
        },
        ctx,
    )?;
    preds.push(lte_expr);
    Ok(())
}

fn build_rn_range_filter(
    graph: &mut PlanGraph,
    input: RelationId,
    rn_attr: &Attribute,
    offset: u64,
    fetch: Option<u64>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let int32_type = rn_attr.field.data_type;
    let rn_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(rn_attr.id)),
        field: Deferred::Ready(rn_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mut preds = Vec::new();
    append_optional_rn_offset_pred(graph, rn_col, int32_type, offset, ctx, &mut preds)?;
    append_optional_rn_fetch_pred(graph, rn_col, int32_type, offset, fetch, ctx, &mut preds)?;
    let Some(predicate) = combine_conjuncts(
        graph,
        preds.as_slice(),
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?
    else {
        return Ok(input);
    };
    let in_schema = graph.require_relation_schema(input, origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter { input, predicate }),
        schema: Deferred::Ready(in_schema),
        origin,
    })
}
