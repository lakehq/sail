// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CaseExpression, CastExpression, CastNaming, ColumnReference, Deferred, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, Join, JoinCondition,
    JoinKind, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema,
    SelectItem, TypedValue,
};
use sail_plan_core::rewrite::{ExpressionRewriter, rewrite_expression};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::filter::strip_outer_filter;
use crate::logical::rewrite_subqueries::grouping::{
    build_null_safe_domain_join_keys, try_seed_correlated_global_aggregate,
};
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, append_attrs_to_vec, append_passthrough_select_items,
    build_join_schema, combine_optional_filters, expression_has_outer_ref,
    is_expr_null_literal_or_null_cast, project_to_attributes, relation_contains_outer_ref,
};
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;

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
    if items.is_empty() {
        return Ok(None);
    }
    let SelectItem::Expression { expression, .. } = &items[0] else {
        return Ok(None);
    };
    let expr_id = *expression;
    if !has_any_outer_ref(graph, expr_id, filter_pred) {
        if filter_pred.is_none()
            && let Some(folded) =
                try_fold_constant_one_row_scalar_expr(graph, expr_id, orig_nullable)?
        {
            return Ok(Some(folded));
        }
        return Ok(None);
    }
    let converted_expr = convert_outer_refs_in_schema(graph, expr_id, left_schema)?;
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
        if let Some(attribute) = expression.kind.as_outer_reference()
            && self.left_schema.find_attribute(attribute).is_some()
        {
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                field: expression.field,
                properties: expression.properties,
                origin,
            });
        }
        rebuild_analyzed_expression(graph, expression, mapped)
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

fn try_fold_constant_one_row_scalar_expr(
    graph: &mut PlanGraph,
    expression: ExpressionId,
    orig_nullable: bool,
) -> PlanResult<Option<ExpressionId>> {
    let Some(expr_node) = graph.expression(expression).cloned() else {
        return Ok(None);
    };
    let Deferred::Ready(props) = expr_node.properties else {
        return Ok(None);
    };
    if !props.constant || props.volatile || props.fallible {
        return Ok(None);
    }
    let Deferred::Ready(mut field) = expr_node.field else {
        return Ok(None);
    };
    if matches!(expr_node.kind, ExpressionKind::Literal(_)) {
        if field.nullable == orig_nullable {
            return Ok(Some(expression));
        }
        field.nullable = orig_nullable;
        let adjusted = graph.add_expression(Expression {
            kind: expr_node.kind,
            field: Deferred::Ready(field),
            properties: expr_node.properties,
            origin: expr_node.origin,
        })?;
        return Ok(Some(adjusted));
    }
    if is_expr_null_literal_or_null_cast(graph, expression) {
        field.nullable = true;
        let null_lit = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: field.data_type,
                value: None,
            }),
            field: Deferred::Ready(field),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin: expr_node.origin,
        })?;
        return Ok(Some(null_lit));
    }
    Ok(None)
}

pub(crate) fn select_items_contain_outer_ref(graph: &PlanGraph, items: &[SelectItem]) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &items[i]
            && expression_has_outer_ref(graph, *expression)
        {
            return true;
        }
        i += 1;
    }
    false
}

type LateralProjectLayer = (Vec<SelectItem>, RelationSchema, Origin);

fn collect_lateral_project_layers(
    graph: &PlanGraph,
    right: RelationId,
    origin: Origin,
) -> PlanResult<(Vec<LateralProjectLayer>, RelationId, bool)> {
    let mut layers: Vec<LateralProjectLayer> = Vec::new();
    let mut cur = right;
    let mut visited = vec![false; graph.relations().len()];
    let mut is_one_row_empty = false;
    let mut done = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
        } else {
            visited[idx] = true;
            let rel = graph.require_relation(cur, origin)?.clone();
            match rel.kind {
                RelationKind::SubqueryAlias(alias) => {
                    cur = alias.input;
                }
                RelationKind::Project(proj) => {
                    if let Deferred::Ready(schema) = rel.schema {
                        layers.push((proj.items, schema, rel.origin));
                        cur = proj.input;
                    } else {
                        done = true;
                    }
                }
                RelationKind::Empty(empty) if empty.produce_one_row => {
                    is_one_row_empty = true;
                    done = true;
                }
                _ => {
                    done = true;
                }
            }
        }
    }
    Ok((layers, cur, is_one_row_empty))
}

fn any_lateral_layer_has_outer_ref(graph: &PlanGraph, layers: &[LateralProjectLayer]) -> bool {
    let mut li = 0usize;
    while li < layers.len() {
        if select_items_contain_outer_ref(graph, layers[li].0.as_slice()) {
            return true;
        }
        li += 1;
    }
    false
}

fn append_select_items_slice(dest: &mut Vec<SelectItem>, src: &[SelectItem]) {
    let mut i = 0usize;
    while i < src.len() {
        dest.push(src[i].clone());
        i += 1;
    }
}

fn apply_lateral_project_layers(
    graph: &mut PlanGraph,
    mut cur: RelationId,
    left_schema: &RelationSchema,
    layers: &[LateralProjectLayer],
) -> PlanResult<RelationId> {
    let mut rev = layers.len();
    while rev > 0 {
        rev -= 1;
        let (ref raw_items, ref layer_schema, layer_origin) = layers[rev];
        let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
        let mut out_attrs = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
        append_passthrough_select_items(
            graph,
            left_schema.attributes.as_slice(),
            layer_origin,
            &mut proj_items,
            &mut out_attrs,
        )?;
        let right_items = convert_one_row_select_items(
            graph,
            raw_items.as_slice(),
            left_schema,
            None,
            layer_origin,
        )?;
        append_select_items_slice(&mut proj_items, right_items.as_slice());
        append_attrs_to_vec(&mut out_attrs, layer_schema.attributes.as_slice());
        let next_schema = RelationSchema::new(out_attrs);
        cur = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: cur,
                items: proj_items,
            }),
            schema: Deferred::Ready(next_schema),
            origin: layer_origin,
        })?;
    }
    Ok(cur)
}

pub(crate) fn try_rewrite_project_stack_lateral_join(
    graph: &mut PlanGraph,
    input: OneRowLateralInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<RelationId>> {
    let origin = ctx.origin;
    if !matches!(
        input.kind,
        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftOuter
    ) {
        return Ok(None);
    }
    let (layers, base_cur, is_one_row_empty) =
        collect_lateral_project_layers(graph, input.right, origin)?;
    if layers.is_empty() {
        return Ok(None);
    }
    let any_layer_outer = any_lateral_layer_has_outer_ref(graph, layers.as_slice());
    let base_rel = if !is_one_row_empty {
        if !any_layer_outer || !matches!(input.kind, JoinKind::Inner | JoinKind::Cross) {
            return Ok(None);
        }
        let (clean_base, base_corr) = strip_outer_filter(graph, base_cur, ctx)?;
        if relation_contains_outer_ref(graph, clean_base) {
            return Ok(None);
        }
        let base_schema = graph.require_relation_schema(clean_base, origin)?.clone();
        let (equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            base_corr,
            input.left_schema,
            &base_schema,
            ctx.boolean_type,
            ctx.and_name,
            origin,
        )?;
        let join_kind = if equi_keys.is_empty() && residual_filter.is_none() {
            JoinKind::Cross
        } else {
            JoinKind::Inner
        };
        let join_schema = build_join_schema(join_kind, input.left_schema, &base_schema);
        graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: input.left,
                right: clean_base,
                kind: join_kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(join_schema),
            origin,
        })?
    } else {
        if matches!(input.kind, JoinKind::LeftOuter) && input.condition.is_some() {
            return Ok(None);
        }
        input.left
    };

    let mut cur =
        apply_lateral_project_layers(graph, base_rel, input.left_schema, layers.as_slice())?;
    if let Some(cond) = input.condition {
        let converted_cond = convert_outer_refs_in_schema(graph, cond, input.left_schema)?;
        let cur_schema = graph.require_relation_schema(cur, origin)?.clone();
        cur = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: cur,
                predicate: converted_cond,
            }),
            schema: Deferred::Ready(cur_schema),
            origin,
        })?;
    }
    Ok(Some(cur))
}

pub(crate) fn try_rewrite_seeded_global_agg_lateral_join(
    graph: &mut PlanGraph,
    input: OneRowLateralInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<RelationId>> {
    let origin = ctx.origin;
    if !matches!(
        input.kind,
        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftOuter
    ) {
        return Ok(None);
    }
    let orig_right_schema = graph.require_relation_schema(input.right, origin)?.clone();
    let Some((seeded_rel, domain_attrs, outer_attrs)) = try_seed_correlated_global_aggregate(
        graph,
        input.left,
        input.left_schema,
        input.right,
        ctx,
    )?
    else {
        return Ok(None);
    };
    let seeded_schema = graph.require_relation_schema(seeded_rel, origin)?.clone();
    let equi_keys = build_null_safe_domain_join_keys(graph, &outer_attrs, &domain_attrs, origin)?;
    let join_kind = if matches!(input.kind, JoinKind::LeftOuter) {
        JoinKind::LeftOuter
    } else {
        JoinKind::Inner
    };
    let joined_schema = build_join_schema(join_kind, input.left_schema, &seeded_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: input.left,
            right: seeded_rel,
            kind: join_kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: input.condition,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(joined_schema),
        origin,
    })?;
    let mut keep_attrs =
        Vec::with_capacity(input.left_schema.attributes.len() + orig_right_schema.attributes.len());
    append_attrs_to_vec(&mut keep_attrs, input.left_schema.attributes.as_slice());
    let mut r_i = 0usize;
    while r_i < orig_right_schema.attributes.len() {
        let mut attr = orig_right_schema.attributes[r_i].clone();
        if matches!(input.kind, JoinKind::LeftOuter) {
            attr.field.nullable = true;
        }
        keep_attrs.push(attr);
        r_i += 1;
    }
    let projected = project_to_attributes(graph, joined, keep_attrs.as_slice(), origin)?;
    Ok(Some(projected))
}
