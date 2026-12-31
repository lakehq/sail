// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CaseExpression, CastExpression, CastNaming, ColumnReference, Deferred, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, JoinKind, Origin, PlanGraph,
    Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem, TypedValue,
};
use sail_plan_core::rewrite::{ExpressionRewriter, rewrite_expression};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, append_attrs_to_vec, append_passthrough_select_items,
    combine_optional_filters, expression_has_outer_ref,
};

#[derive(Clone, Copy)]
pub(crate) struct OneRowLateralInput<'a> {
    pub(crate) left: RelationId,
    pub(crate) left_schema: &'a RelationSchema,
    pub(crate) right: RelationId,
    pub(crate) kind: JoinKind,
    pub(crate) condition: Option<ExpressionId>,
}

pub(crate) fn try_rewrite_one_row_lateral_join(
    graph: &mut PlanGraph,
    input: OneRowLateralInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<RelationId>> {
    if !matches!(
        input.kind,
        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftOuter
    ) {
        return Ok(None);
    }
    let Some((raw_items, right_schema, right_filter)) =
        unwrap_one_row_project_relation(graph, input.right, ctx.origin)?
    else {
        return Ok(None);
    };
    let converted_right_filter = match right_filter {
        Some(f) => Some(convert_outer_refs_in_schema(graph, f, input.left_schema)?),
        None => None,
    };
    let converted_cond = match input.condition {
        Some(c) => Some(convert_outer_refs_in_schema(graph, c, input.left_schema)?),
        None => None,
    };
    let combined_pred = combine_optional_filters(
        graph,
        converted_right_filter,
        converted_cond,
        ctx.boolean_type,
        ctx.and_name,
        ctx.origin,
    )?;
    if matches!(input.kind, JoinKind::LeftOuter) {
        return rewrite_one_row_lateral_left_outer(
            graph,
            input.left,
            input.left_schema,
            raw_items.as_slice(),
            &right_schema,
            combined_pred,
            ctx.origin,
        );
    }
    rewrite_one_row_lateral_inner(
        graph,
        input.left,
        input.left_schema,
        raw_items.as_slice(),
        &right_schema,
        combined_pred,
        ctx.origin,
    )
}

fn convert_optional_one_row_filter(
    graph: &mut PlanGraph,
    filter_pred: Option<ExpressionId>,
    left_schema: &RelationSchema,
) -> PlanResult<Option<Option<ExpressionId>>> {
    let Some(p) = filter_pred else {
        return Ok(Some(None));
    };
    let cf = convert_outer_refs_in_schema(graph, p, left_schema)?;
    if expression_has_outer_ref(graph, cf) {
        return Ok(None);
    }
    Ok(Some(Some(cf)))
}

fn wrap_one_row_filter_case(
    graph: &mut PlanGraph,
    pred: ExpressionId,
    converted_expr: ExpressionId,
    field: Field,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut nullable_field = field.clone();
    nullable_field.nullable = true;
    let null_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: field.data_type,
            value: None,
        }),
        field: Deferred::Ready(nullable_field.clone()),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(pred, converted_expr)],
            else_expression: Some(null_lit),
        }),
        field: Deferred::Ready(nullable_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn wrap_nullable_one_row_cast(
    graph: &mut PlanGraph,
    converted_expr: ExpressionId,
    field: Field,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut nullable_field = field.clone();
    nullable_field.nullable = true;
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: converted_expr,
            target_type: field.data_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(nullable_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn has_any_outer_ref(
    graph: &PlanGraph,
    expr: ExpressionId,
    filter_pred: Option<ExpressionId>,
) -> bool {
    if expression_has_outer_ref(graph, expr) {
        return true;
    }
    match filter_pred {
        Some(p) => expression_has_outer_ref(graph, p),
        None => false,
    }
}

pub(crate) fn try_rewrite_one_row_scalar_subquery(
    graph: &mut PlanGraph,
    left_schema: &RelationSchema,
    subquery: RelationId,
    orig_nullable: bool,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some((items, _schema, filter_pred)) =
        unwrap_one_row_project_relation(graph, subquery, origin)?
    else {
        return Ok(None);
    };
    let Some(SelectItem::Expression { expression, .. }) = items.first() else {
        return Ok(None);
    };
    if !has_any_outer_ref(graph, *expression, filter_pred) {
        return Ok(None);
    }
    let converted_expr = convert_outer_refs_in_schema(graph, *expression, left_schema)?;
    if expression_has_outer_ref(graph, converted_expr) {
        return Ok(None);
    }
    let Some(converted_filter) = convert_optional_one_row_filter(graph, filter_pred, left_schema)?
    else {
        return Ok(None);
    };
    if let Some(pred) = converted_filter
        && let Some(field) = graph.expression_field(converted_expr).cloned()
    {
        return Ok(Some(wrap_one_row_filter_case(
            graph,
            pred,
            converted_expr,
            field,
            origin,
        )?));
    }
    if orig_nullable
        && let Some(field) = graph.expression_field(converted_expr).cloned()
        && !field.nullable
    {
        return Ok(Some(wrap_nullable_one_row_cast(
            graph,
            converted_expr,
            field,
            origin,
        )?));
    }
    Ok(Some(converted_expr))
}

pub(crate) fn convert_outer_refs_in_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    if !expression_has_outer_ref(graph, root) {
        return Ok(root);
    }
    let mut rewriter = ScopedOuterRefToColumnRewriter { left_schema };
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct ScopedOuterRefToColumnRewriter<'a> {
    left_schema: &'a RelationSchema,
}

impl ExpressionRewriter for ScopedOuterRefToColumnRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::OuterReference { attribute }
                if self.left_schema.find_attribute(attribute).is_some() =>
            {
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

type OneRowProjectInfo = (Vec<SelectItem>, RelationSchema, Option<ExpressionId>);

fn unwrap_one_row_project_relation(
    graph: &PlanGraph,
    relation_id: RelationId,
    origin: Origin,
) -> PlanResult<Option<OneRowProjectInfo>> {
    let mut cur = relation_id;
    let mut filter_pred = None;
    let mut proj_items = None;
    let mut proj_schema = None;
    let mut visited = vec![false; graph.relations().len()];
    let mut is_one_row = false;
    let mut done = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
            continue;
        }
        visited[idx] = true;
        let relation = graph.require_relation(cur, origin)?.clone();
        match relation.kind {
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            RelationKind::Filter(filter) => {
                if filter_pred.is_some() {
                    done = true;
                } else {
                    filter_pred = Some(filter.predicate);
                    cur = filter.input;
                }
            }
            RelationKind::Project(proj) => {
                if proj_items.is_some() || filter_pred.is_some() {
                    done = true;
                } else if let Deferred::Ready(schema) = relation.schema {
                    proj_items = Some(proj.items);
                    proj_schema = Some(schema);
                    cur = proj.input;
                } else {
                    done = true;
                }
            }
            RelationKind::Empty(empty) => {
                if empty.produce_one_row {
                    is_one_row = true;
                }
                done = true;
            }
            _ => {
                done = true;
            }
        }
    }
    if !is_one_row {
        return Ok(None);
    }
    match (proj_items, proj_schema) {
        (Some(items), Some(schema)) => Ok(Some((items, schema, filter_pred))),
        _ => Ok(None),
    }
}

fn convert_one_row_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    left_schema: &RelationSchema,
    nullable_wrap_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let converted = convert_single_one_row_select_item(
            graph,
            &items[i],
            left_schema,
            nullable_wrap_pred,
            origin,
        )?;
        out.push(converted);
        i += 1;
    }
    Ok(out)
}

fn convert_single_one_row_select_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    left_schema: &RelationSchema,
    nullable_wrap_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let mut expr = convert_outer_refs_in_schema(graph, *expression, left_schema)?;
            if let Some(pred) = nullable_wrap_pred
                && let Some(field) = graph.expression_field(expr).cloned()
            {
                let mut nullable_field = field.clone();
                nullable_field.nullable = true;
                let null_lit = graph.add_expression(Expression {
                    kind: ExpressionKind::Literal(TypedValue {
                        data_type: field.data_type,
                        value: None,
                    }),
                    field: Deferred::Ready(nullable_field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })?;
                expr = graph.add_expression(Expression {
                    kind: ExpressionKind::Case(CaseExpression {
                        operand: None,
                        when_then: vec![(pred, expr)],
                        else_expression: Some(null_lit),
                    }),
                    field: Deferred::Ready(nullable_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?;
            }
            Ok(SelectItem::Expression {
                expression: expr,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        other => Ok(other.clone()),
    }
}

fn rewrite_one_row_lateral_left_outer(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    raw_items: &[SelectItem],
    right_schema: &RelationSchema,
    combined_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    let mut out_attrs = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut out_attrs,
    )?;
    let right_items =
        convert_one_row_select_items(graph, raw_items, left_schema, combined_pred, origin)?;
    for item in right_items {
        proj_items.push(item);
    }
    let mut i = 0usize;
    while i < right_schema.attributes.len() {
        let mut attr = right_schema.attributes[i].clone();
        attr.field.nullable = true;
        out_attrs.push(attr);
        i += 1;
    }
    let relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: left,
            items: proj_items,
        }),
        schema: Deferred::Ready(RelationSchema::new(out_attrs)),
        origin,
    })?;
    Ok(Some(relation))
}

fn rewrite_one_row_lateral_inner(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    raw_items: &[SelectItem],
    right_schema: &RelationSchema,
    combined_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    let mut out_attrs = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut out_attrs,
    )?;
    let right_items = convert_one_row_select_items(graph, raw_items, left_schema, None, origin)?;
    for item in right_items {
        proj_items.push(item);
    }
    append_attrs_to_vec(&mut out_attrs, right_schema.attributes.as_slice());
    let out_schema = RelationSchema::new(out_attrs);
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: left,
            items: proj_items,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    let final_relation = match combined_pred {
        Some(pred) => graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: proj,
                predicate: pred,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })?,
        None => proj,
    };
    Ok(Some(final_relation))
}
