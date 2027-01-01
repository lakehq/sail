// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, BinaryOperator, CastExpression, CastNaming, ColumnReference, DataType, DataTypeId,
    Deferred, Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, Join,
    JoinCondition, JoinKeyPair, JoinKind, Origin, PlanGraph, Relation, RelationId, RelationKind,
    RelationSchema, SymbolId, TimeUnit, TimestampZone, TypedValue, UnaryOperator, Value,
};

use crate::logical::rewrite_subqueries::exists::{
    build_exists_marker_relation, build_marker_check_expr, conjoin_pair_exprs,
};
use crate::logical::rewrite_subqueries::filter::strip_outer_filter;
use crate::logical::rewrite_subqueries::grouping::{
    build_null_safe_domain_join_keys, try_seed_correlated_global_aggregate,
};
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, all_equi_keys_non_nullable, build_join_schema,
    build_left_mark_check_expr, is_opt_expr_none, project_subquery_equi_keys,
};
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;
use crate::logical::rewrite_subqueries::offset::{
    InSubqueryTopLimitInput, effective_subquery_after_top_sort, extract_top_limit_and_sort,
    try_handle_in_subquery_top_limit,
};

pub(crate) fn rewrite_in_subquery(
    graph: &mut PlanGraph,
    left: RelationId,
    left_expr: ExpressionId,
    subquery: RelationId,
    negated: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let left_schema = graph.require_relation_schema(left, origin)?.clone();
    let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
    let top = extract_top_limit_and_sort(graph, subquery);
    if let Some(handled) = try_handle_in_subquery_top_limit(
        graph,
        InSubqueryTopLimitInput {
            left,
            left_schema: &left_schema,
            left_expr,
            orig_sub_schema: &orig_sub_schema,
            negated,
        },
        &top,
        ctx,
    )? {
        return Ok(handled);
    }
    let effective_sub = effective_subquery_after_top_sort(subquery, &top);
    let (clean_sub, mut equi_keys, mut residual_filter) =
        if let Some((seeded_rel, domain_attrs, outer_attrs)) =
            try_seed_correlated_global_aggregate(graph, left, &left_schema, effective_sub, ctx)?
        {
            let keys =
                build_null_safe_domain_join_keys(graph, &outer_attrs, &domain_attrs, origin)?;
            (seeded_rel, keys, None)
        } else {
            let (clean_sub, corr_filter) = strip_outer_filter(graph, effective_sub, ctx)?;
            let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
            let (equi_keys, residual_filter) = split_join_equi_keys(
                graph,
                corr_filter,
                &left_schema,
                &sub_schema,
                ctx.boolean_type,
                ctx.and_name,
                origin,
            )?;
            (clean_sub, equi_keys, residual_filter)
        };
    let in_keys = build_in_subquery_key_pairs(graph, left_expr, &orig_sub_schema, origin)?;
    let use_multi_key_null_aware_filter = negated && in_keys.len() > 1;
    let null_aware = if use_multi_key_null_aware_filter {
        residual_filter = conjoin_pair_exprs(
            graph,
            residual_filter,
            in_keys.as_slice(),
            true,
            ctx.boolean_type,
            ctx.and_name,
            origin,
        )?;
        false
    } else {
        for pair in in_keys {
            equi_keys.push(pair);
        }
        negated
    };
    let kind = if negated {
        JoinKind::LeftAnti
    } else {
        JoinKind::LeftSemi
    };
    graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left,
            right: clean_sub,
            kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: residual_filter,
                null_aware,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(left_schema),
        origin,
    })
}

fn merge_in_subquery_keys(
    graph: &mut PlanGraph,
    mut equi_keys: Vec<JoinKeyPair>,
    mut residual_filter: Option<ExpressionId>,
    in_keys: Vec<JoinKeyPair>,
    negated: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(Vec<JoinKeyPair>, Option<ExpressionId>)> {
    let use_multi_key_null_aware_filter = negated && in_keys.len() > 1;
    if !use_multi_key_null_aware_filter {
        for pair in in_keys {
            equi_keys.push(pair);
        }
        return Ok((equi_keys, residual_filter));
    }
    if !equi_keys.is_empty() {
        residual_filter = conjoin_pair_exprs(
            graph,
            residual_filter,
            equi_keys.as_slice(),
            false,
            ctx.boolean_type,
            ctx.and_name,
            ctx.origin,
        )?;
        equi_keys = Vec::new();
    }
    residual_filter = conjoin_pair_exprs(
        graph,
        residual_filter,
        in_keys.as_slice(),
        true,
        ctx.boolean_type,
        ctx.and_name,
        ctx.origin,
    )?;
    Ok((equi_keys, residual_filter))
}

fn prepare_value_in_subquery_input(
    graph: &mut PlanGraph,
    clean_sub: RelationId,
    sub_schema: RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    has_residual_filter: bool,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Vec<JoinKeyPair>)> {
    if has_residual_filter {
        return Ok((clean_sub, sub_schema, equi_keys));
    }
    let (proj_sub, proj_schema, projected_keys) =
        project_subquery_equi_keys(graph, clean_sub, equi_keys.as_slice(), origin)?;
    Ok((proj_sub, proj_schema, projected_keys))
}

pub(crate) fn rewrite_value_in_subquery(
    graph: &mut PlanGraph,
    current: &mut RelationId,
    left_expr: ExpressionId,
    subquery: RelationId,
    negated: bool,
    nullable: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<ExpressionId> {
    let origin = ctx.origin;
    let left_schema = graph.require_relation_schema(*current, origin)?.clone();
    let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
    let (clean_sub, sub_schema, equi_keys, residual_filter) =
        if let Some((seeded_rel, domain_attrs, outer_attrs)) =
            try_seed_correlated_global_aggregate(graph, *current, &left_schema, subquery, ctx)?
        {
            let keys =
                build_null_safe_domain_join_keys(graph, &outer_attrs, &domain_attrs, origin)?;
            let seeded_schema = graph.require_relation_schema(seeded_rel, origin)?.clone();
            (seeded_rel, seeded_schema, keys, None)
        } else {
            let (clean_sub, corr_filter) = strip_outer_filter(graph, subquery, ctx)?;
            let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
            let (equi_keys, residual_filter) = split_join_equi_keys(
                graph,
                corr_filter,
                &left_schema,
                &sub_schema,
                ctx.boolean_type,
                ctx.and_name,
                origin,
            )?;
            (clean_sub, sub_schema, equi_keys, residual_filter)
        };
    let in_keys = build_in_subquery_key_pairs(graph, left_expr, &orig_sub_schema, origin)?;
    let (equi_keys, residual_filter) =
        merge_in_subquery_keys(graph, equi_keys, residual_filter, in_keys, negated, ctx)?;
    let (dedup_sub, dedup_schema, equi_keys) = prepare_value_in_subquery_input(
        graph,
        clean_sub,
        sub_schema,
        equi_keys,
        !is_opt_expr_none(residual_filter),
        origin,
    )?;
    if !negated
        && is_opt_expr_none(residual_filter)
        && !equi_keys.is_empty()
        && (!nullable || all_equi_keys_non_nullable(graph, equi_keys.as_slice()))
    {
        let mark_name = graph.intern_symbol("__sail_subquery_mark")?;
        let mark_attr = Attribute {
            id: graph.allocate_attribute_id()?,
            field: Field::new(mark_name, ctx.boolean_type, false),
        };
        let mut out_attrs = left_schema.attributes.clone();
        out_attrs.push(mark_attr.clone());
        let out_schema = RelationSchema::new(out_attrs);
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: *current,
                right: dedup_sub,
                kind: JoinKind::LeftMark,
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
        *current = joined;
        return build_left_mark_check_expr(
            graph,
            mark_attr,
            negated,
            ctx.boolean_type,
            nullable,
            origin,
        );
    }
    let (marked_sub, mark_attr) =
        build_exists_marker_relation(graph, dedup_sub, &dedup_schema, ctx.boolean_type, origin)?;
    let marked_schema = graph.require_relation_schema(marked_sub, origin)?.clone();
    let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &marked_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: *current,
            right: marked_sub,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: residual_filter,
                null_aware: negated,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(out_schema),
        origin,
    })?;
    *current = joined;
    build_marker_check_expr(
        graph,
        mark_attr,
        negated,
        ctx.boolean_type,
        nullable,
        origin,
    )
}

pub(crate) fn unwrap_boolean_in_subquery_filter(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(ExpressionId, RelationId, bool)> {
    let mut current = expr_id;
    let mut flip = false;
    let mut found = None;
    let mut visited = vec![false; graph.expressions().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
            match step_unwrap_boolean_in_subquery(graph, current, flip) {
                UnwrapInSubqueryStep::Found(e, s, n) => {
                    found = Some((e, s, n));
                    keep_going = false;
                }
                UnwrapInSubqueryStep::Continue(next, next_flip) => {
                    current = next;
                    flip = next_flip;
                }
                UnwrapInSubqueryStep::Stop => {
                    keep_going = false;
                }
            }
        }
    }
    found
}

pub(crate) fn build_in_subquery_key_pairs(
    graph: &mut PlanGraph,
    left_expr: ExpressionId,
    sub_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let n = sub_schema.attributes.len();
    if n == 0 {
        return Err(PlanError::InvalidProjection { origin });
    }
    let left_parts = extract_in_left_tuple_exprs(graph, left_expr, n, origin)?;
    build_in_subquery_key_pairs_loop(
        graph,
        left_parts.as_slice(),
        sub_schema.attributes.as_slice(),
        origin,
    )
}

pub(crate) fn is_boolean_data_type(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(graph.data_type(dt), Some(DataType::Boolean))
}

pub(crate) fn data_type_contains_map(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    let mut stack = vec![dt_id];
    let mut visited = vec![false; graph.data_types().len()];
    let mut found = false;
    while !found {
        match stack.pop() {
            Some(cur_id) => {
                let idx = cur_id.0 as usize;
                if idx >= visited.len() || visited[idx] {
                    continue;
                }
                visited[idx] = true;
                if let Some(dt) = graph.data_type(cur_id) {
                    match dt {
                        DataType::Map { .. } => {
                            found = true;
                        }
                        DataType::List { item }
                        | DataType::LargeList { item }
                        | DataType::FixedSizeList { item, .. } => {
                            stack.push(item.data_type);
                        }
                        DataType::Struct { fields } => {
                            push_struct_field_types(fields.as_slice(), &mut stack);
                        }
                        _ => {}
                    }
                }
            }
            None => {
                break;
            }
        }
    }
    found
}

enum UnwrapInSubqueryStep {
    Found(ExpressionId, RelationId, bool),
    Continue(ExpressionId, bool),
    Stop,
}

fn extract_boolean_literal(graph: &PlanGraph, expr_id: ExpressionId) -> Option<bool> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    let val = graph.value(val_id)?;
    match val {
        Value::Boolean(b) => Some(*b),
        _ => None,
    }
}

fn step_unwrap_boolean_in_subquery(
    graph: &PlanGraph,
    current: ExpressionId,
    flip: bool,
) -> UnwrapInSubqueryStep {
    let Some(expr) = graph.expression(current) else {
        return UnwrapInSubqueryStep::Stop;
    };
    let kind = expr.kind.clone();
    match kind {
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => UnwrapInSubqueryStep::Found(expression, subquery, negated ^ flip),
        ExpressionKind::Alias(a) => UnwrapInSubqueryStep::Continue(a.expression, flip),
        ExpressionKind::Cast(c) => {
            if is_boolean_data_type(graph, c.target_type) {
                UnwrapInSubqueryStep::Continue(c.expression, flip)
            } else {
                UnwrapInSubqueryStep::Stop
            }
        }
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression,
        } => UnwrapInSubqueryStep::Continue(expression, !flip),
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => {
            if let Some(b) = extract_boolean_literal(graph, right) {
                let next_flip = if !b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(left, next_flip)
            } else if let Some(b) = extract_boolean_literal(graph, left) {
                let next_flip = if !b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(right, next_flip)
            } else {
                UnwrapInSubqueryStep::Stop
            }
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::NotEqual,
            left,
            right,
        } => {
            if let Some(b) = extract_boolean_literal(graph, right) {
                let next_flip = if b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(left, next_flip)
            } else if let Some(b) = extract_boolean_literal(graph, left) {
                let next_flip = if b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(right, next_flip)
            } else {
                UnwrapInSubqueryStep::Stop
            }
        }
        _ => UnwrapInSubqueryStep::Stop,
    }
}

fn is_struct_function_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    match graph.symbols().get(def.key.name) {
        Some(name) => name.eq_ignore_ascii_case("struct"),
        None => false,
    }
}

fn extract_struct_fields_as_exprs(
    graph: &mut PlanGraph,
    left_expr: ExpressionId,
    left_nullable: bool,
    fields: &[Field],
    utf8_type: DataTypeId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        let field = &fields[i];
        let name_val = graph.add_value(Value::Utf8(field.name))?;
        let key_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: utf8_type,
                value: Some(name_val),
            }),
            field: Deferred::Ready(Field::new(field.name, utf8_type, false)),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })?;
        let extracted = graph.add_expression(Expression {
            kind: ExpressionKind::ExtractValue {
                child: left_expr,
                extraction: key_expr,
            },
            field: Deferred::Ready(Field {
                name: field.name,
                data_type: field.data_type,
                nullable: left_nullable || field.nullable,
                metadata: field.metadata.clone(),
            }),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        out.push(extracted);
        i += 1;
    }
    Ok(out)
}

fn struct_call_arg_exprs(graph: &PlanGraph, left_expr: ExpressionId) -> Option<Vec<ExpressionId>> {
    if !is_struct_function_call(graph, left_expr) {
        return None;
    }
    let expr = graph.expression(left_expr)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let mut out = Vec::with_capacity(call.arguments.len());
    let mut i = 0usize;
    while i < call.arguments.len() {
        out.push(call.arguments[i].expression);
        i += 1;
    }
    Some(out)
}

fn matching_struct_call_arg_exprs(
    graph: &PlanGraph,
    left_expr: ExpressionId,
    expected_len: usize,
) -> Option<Vec<ExpressionId>> {
    let arg_exprs = struct_call_arg_exprs(graph, left_expr)?;
    if arg_exprs.len() == expected_len {
        Some(arg_exprs)
    } else {
        None
    }
}

fn struct_fields_of_data_type(graph: &PlanGraph, data_type: DataTypeId) -> Option<Vec<Field>> {
    match graph.data_type(data_type)? {
        DataType::Struct { fields } => Some(fields.clone()),
        _ => None,
    }
}

fn extract_in_left_tuple_exprs(
    graph: &mut PlanGraph,
    left_expr: ExpressionId,
    expected_len: usize,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    if expected_len == 1 {
        return Ok(vec![left_expr]);
    }
    if let Some(arg_exprs) = matching_struct_call_arg_exprs(graph, left_expr, expected_len) {
        return Ok(arg_exprs);
    }
    let Some(left_field) = graph.expression_field(left_expr).cloned() else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let Some(fields) = struct_fields_of_data_type(graph, left_field.data_type) else {
        return Err(PlanError::InvalidProjection { origin });
    };
    if fields.len() != expected_len {
        return Err(PlanError::InvalidProjection { origin });
    }
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    extract_struct_fields_as_exprs(
        graph,
        left_expr,
        left_field.nullable,
        fields.as_slice(),
        utf8_type,
        origin,
    )
}

fn build_in_subquery_key_pairs_loop(
    graph: &mut PlanGraph,
    left_parts: &[ExpressionId],
    sub_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let n = sub_attrs.len();
    let mut pairs = Vec::with_capacity(n);
    let mut i = 0usize;
    while i < n {
        let attr = sub_attrs[i].clone();
        let right_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let (coerced_left, coerced_right) =
            coerce_in_subquery_key_pair(graph, left_parts[i], right_col, origin)?;
        pairs.push(JoinKeyPair {
            left: coerced_left,
            right: coerced_right,
            null_safe: false,
        });
        i += 1;
    }
    Ok(pairs)
}

fn coerce_in_subquery_key_pair(
    graph: &mut PlanGraph,
    left_expr: ExpressionId,
    right_expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(ExpressionId, ExpressionId)> {
    let Some(left_field) = graph.expression_field(left_expr).cloned() else {
        return Ok((left_expr, right_expr));
    };
    let Some(right_field) = graph.expression_field(right_expr).cloned() else {
        return Ok((left_expr, right_expr));
    };
    if data_type_contains_map(graph, left_field.data_type)
        || data_type_contains_map(graph, right_field.data_type)
    {
        return Err(PlanError::TypeMismatch { origin });
    }
    let Some(left_type) = graph.data_type(left_field.data_type).cloned() else {
        return Ok((left_expr, right_expr));
    };
    let Some(right_type) = graph.data_type(right_field.data_type).cloned() else {
        return Ok((left_expr, right_expr));
    };
    if left_type == right_type {
        return Ok((left_expr, right_expr));
    }
    let ansi_mode = graph.context().semantic.ansi_mode;
    if let Some(common_id) = common_in_subquery_type_id(
        graph,
        left_field.data_type,
        right_field.data_type,
        ansi_mode,
    )? {
        let next_left = if left_field.data_type == common_id {
            left_expr
        } else {
            wrap_key_cast(graph, left_expr, common_id, left_field.name, origin)?
        };
        let next_right = if right_field.data_type == common_id {
            right_expr
        } else {
            wrap_key_cast(graph, right_expr, common_id, right_field.name, origin)?
        };
        return Ok((next_left, next_right));
    }
    Err(PlanError::TypeMismatch { origin })
}

fn wrap_key_cast(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    target_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: expr,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field::new(name, target_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn push_struct_field_types(fields: &[Field], stack: &mut Vec<DataTypeId>) {
    let mut i = 0usize;
    while i < fields.len() {
        stack.push(fields[i].data_type);
        i += 1;
    }
}

fn common_in_subquery_scalar_type_id(
    graph: &mut PlanGraph,
    left_id: DataTypeId,
    right_id: DataTypeId,
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    let Some(left) = graph.data_type(left_id).cloned() else {
        return Ok(None);
    };
    let Some(right) = graph.data_type(right_id).cloned() else {
        return Ok(None);
    };
    if left == right {
        return Ok(Some(left_id));
    }
    if left == DataType::Null {
        return Ok(Some(right_id));
    }
    if right == DataType::Null {
        return Ok(Some(left_id));
    }
    if let Some(common_dt) = common_in_subquery_scalar_type(&left, &right, ansi_mode) {
        let dt = graph.add_data_type(common_dt)?;
        Ok(Some(dt))
    } else {
        Ok(None)
    }
}

fn common_struct_fields_scalar(
    graph: &mut PlanGraph,
    left_fields: &[Field],
    right_fields: &[Field],
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if left_fields.len() != right_fields.len() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(left_fields.len());
    let mut i = 0usize;
    let mut ok = true;
    while i < left_fields.len() && ok {
        let lf = &left_fields[i];
        let rf = &right_fields[i];
        match common_in_subquery_scalar_type_id(graph, lf.data_type, rf.data_type, ansi_mode)? {
            Some(dt) => {
                out.push(Field {
                    name: lf.name,
                    data_type: dt,
                    nullable: lf.nullable || rf.nullable,
                    metadata: lf.metadata.clone(),
                });
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok {
        let dt = graph.add_data_type(DataType::Struct { fields: out })?;
        Ok(Some(dt))
    } else {
        Ok(None)
    }
}

fn common_in_subquery_type_l2(
    graph: &mut PlanGraph,
    left_id: DataTypeId,
    right_id: DataTypeId,
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(scalar) = common_in_subquery_scalar_type_id(graph, left_id, right_id, ansi_mode)? {
        return Ok(Some(scalar));
    }
    let Some(left) = graph.data_type(left_id).cloned() else {
        return Ok(None);
    };
    let Some(right) = graph.data_type(right_id).cloned() else {
        return Ok(None);
    };
    if let Some(lf) = left.as_struct_fields() {
        let Some(rf) = right.as_struct_fields() else {
            return Ok(None);
        };
        return common_struct_fields_scalar(graph, lf, rf, ansi_mode);
    }
    if let Some(li) = left.as_list_item() {
        let Some(ri) = right.as_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_scalar_type_id(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::List {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some(li) = left.as_large_list_item() {
        let Some(ri) = right.as_large_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_scalar_type_id(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::LargeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some((li, ll)) = left.as_fixed_size_list() {
        let Some((ri, rl)) = right.as_fixed_size_list() else {
            return Ok(None);
        };
        if ll == rl
            && let Some(elem_dt) =
                common_in_subquery_scalar_type_id(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::FixedSizeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
                length: ll,
            })?;
            return Ok(Some(dt));
        }
    }
    Ok(None)
}

fn common_struct_fields_l2(
    graph: &mut PlanGraph,
    left_fields: &[Field],
    right_fields: &[Field],
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if left_fields.len() != right_fields.len() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(left_fields.len());
    let mut i = 0usize;
    let mut ok = true;
    while i < left_fields.len() && ok {
        let lf = &left_fields[i];
        let rf = &right_fields[i];
        match common_in_subquery_type_l2(graph, lf.data_type, rf.data_type, ansi_mode)? {
            Some(dt) => {
                out.push(Field {
                    name: lf.name,
                    data_type: dt,
                    nullable: lf.nullable || rf.nullable,
                    metadata: lf.metadata.clone(),
                });
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok {
        let dt = graph.add_data_type(DataType::Struct { fields: out })?;
        Ok(Some(dt))
    } else {
        Ok(None)
    }
}

fn common_decimal_in_type(
    left_precision: u8,
    left_scale: i8,
    right_precision: u8,
    right_scale: i8,
) -> Option<DataType> {
    let left_int_digits = (left_precision as i32) - (left_scale as i32);
    let right_int_digits = (right_precision as i32) - (right_scale as i32);
    let max_int = if left_int_digits > right_int_digits {
        left_int_digits
    } else {
        right_int_digits
    };
    let max_scale = if left_scale > right_scale {
        left_scale
    } else {
        right_scale
    };
    let prec = max_int + (max_scale as i32);
    let clamped_prec = if prec > 38 {
        38u8
    } else if prec < 1 {
        1u8
    } else {
        prec as u8
    };
    let clamped_scale = if max_scale as i32 > clamped_prec as i32 {
        clamped_prec as i8
    } else {
        max_scale
    };
    Some(DataType::Decimal128 {
        precision: clamped_prec,
        scale: clamped_scale,
    })
}

fn int_decimal_precision(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(20),
        _ => None,
    }
}

fn common_in_subquery_type_id(
    graph: &mut PlanGraph,
    left_id: DataTypeId,
    right_id: DataTypeId,
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(scalar) = common_in_subquery_scalar_type_id(graph, left_id, right_id, ansi_mode)? {
        return Ok(Some(scalar));
    }
    let Some(left) = graph.data_type(left_id).cloned() else {
        return Ok(None);
    };
    let Some(right) = graph.data_type(right_id).cloned() else {
        return Ok(None);
    };
    if let Some(lf) = left.as_struct_fields() {
        let Some(rf) = right.as_struct_fields() else {
            return Ok(None);
        };
        return common_struct_fields_l2(graph, lf, rf, ansi_mode);
    }
    if let Some(li) = left.as_list_item() {
        let Some(ri) = right.as_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_type_l2(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::List {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some(li) = left.as_large_list_item() {
        let Some(ri) = right.as_large_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_type_l2(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::LargeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some((li, ll)) = left.as_fixed_size_list() {
        let Some((ri, rl)) = right.as_fixed_size_list() else {
            return Ok(None);
        };
        if ll == rl
            && let Some(elem_dt) =
                common_in_subquery_type_l2(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::FixedSizeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
                length: ll,
            })?;
            return Ok(Some(dt));
        }
    }
    Ok(None)
}

#[derive(Clone, Copy)]
enum InScalarClass {
    Int(u8),
    Float32,
    Float64,
    Decimal128(u8, i8),
    Other,
}

fn classify_in_scalar(dt: &DataType) -> InScalarClass {
    match dt {
        DataType::Int8 => InScalarClass::Int(1),
        DataType::Int16 => InScalarClass::Int(2),
        DataType::Int32 => InScalarClass::Int(3),
        DataType::Int64 => InScalarClass::Int(4),
        DataType::Float32 => InScalarClass::Float32,
        DataType::Float64 => InScalarClass::Float64,
        DataType::Decimal128 { precision, scale } => InScalarClass::Decimal128(*precision, *scale),
        _ => InScalarClass::Other,
    }
}

fn signed_int_from_rank(rank: u8) -> Option<DataType> {
    match rank {
        2 => Some(DataType::Int16),
        3 => Some(DataType::Int32),
        4 => Some(DataType::Int64),
        _ => None,
    }
}

fn common_in_subquery_scalar_type(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    match (classify_in_scalar(left), classify_in_scalar(right)) {
        (InScalarClass::Int(a), InScalarClass::Int(b)) => {
            let max_rank = if a > b { a } else { b };
            if max_rank > 1 {
                signed_int_from_rank(max_rank)
            } else {
                common_in_subquery_string_temporal_type(left, right, ansi_mode)
            }
        }
        (InScalarClass::Int(_), InScalarClass::Float32)
        | (InScalarClass::Float32, InScalarClass::Int(_)) => {
            if ansi_mode {
                Some(DataType::Float64)
            } else {
                Some(DataType::Float32)
            }
        }
        (
            InScalarClass::Int(_)
            | InScalarClass::Float32
            | InScalarClass::Float64
            | InScalarClass::Decimal128(..),
            InScalarClass::Float64,
        )
        | (
            InScalarClass::Float64,
            InScalarClass::Int(_) | InScalarClass::Float32 | InScalarClass::Decimal128(..),
        ) => Some(DataType::Float64),
        (InScalarClass::Decimal128(..), InScalarClass::Float32)
        | (InScalarClass::Float32, InScalarClass::Decimal128(..)) => Some(DataType::Float64),
        (
            InScalarClass::Decimal128(left_precision, left_scale),
            InScalarClass::Decimal128(right_precision, right_scale),
        ) => common_decimal_in_type(left_precision, left_scale, right_precision, right_scale),
        (InScalarClass::Decimal128(left_precision, left_scale), _) => {
            let right_precision = int_decimal_precision(right)?;
            common_decimal_in_type(left_precision, left_scale, right_precision, 0)
        }
        (_, InScalarClass::Decimal128(right_precision, right_scale)) => {
            let left_precision = int_decimal_precision(left)?;
            common_decimal_in_type(left_precision, 0, right_precision, right_scale)
        }
        _ => common_in_subquery_string_temporal_type(left, right, ansi_mode),
    }
}

fn is_in_string_type(dt: &DataType) -> bool {
    dt.is_string()
}

fn is_in_date_type(dt: &DataType) -> bool {
    dt.is_date()
}

fn common_in_subquery_string_temporal_type(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    if is_in_string_type(left) {
        if is_in_string_type(right) {
            return Some(DataType::Utf8);
        }
        return common_in_subquery_string_other_type(right, ansi_mode);
    }
    if is_in_string_type(right) {
        return common_in_subquery_string_other_type(left, ansi_mode);
    }
    if is_in_date_type(left) && is_in_date_type(right) {
        return Some(DataType::Date32);
    }
    if let Some((left_unit, left_zone)) = left.as_timestamp()
        && let Some((right_unit, right_zone)) = right.as_timestamp()
    {
        let unit = max_in_time_unit(left_unit, right_unit);
        let zone = combine_in_timestamp_zones(left_zone, right_zone);
        return Some(DataType::Timestamp { unit, zone });
    }
    if let Some((left_unit, left_zone)) = left.as_timestamp()
        && is_in_date_type(right)
    {
        let zone = normalize_in_timestamp_zone(left_zone);
        return Some(DataType::Timestamp {
            unit: left_unit,
            zone,
        });
    }
    if is_in_date_type(left)
        && let Some((right_unit, right_zone)) = right.as_timestamp()
    {
        let zone = normalize_in_timestamp_zone(right_zone);
        return Some(DataType::Timestamp {
            unit: right_unit,
            zone,
        });
    }
    None
}

fn normalize_in_timestamp_zone(zone: TimestampZone) -> TimestampZone {
    if zone == TimestampZone::None {
        TimestampZone::None
    } else {
        TimestampZone::Local
    }
}

fn combine_in_timestamp_zones(z1: TimestampZone, z2: TimestampZone) -> TimestampZone {
    if z1 == TimestampZone::None && z2 == TimestampZone::None {
        TimestampZone::None
    } else if z1 == z2 {
        z1
    } else {
        TimestampZone::Local
    }
}

fn max_in_time_unit(a: TimeUnit, b: TimeUnit) -> TimeUnit {
    match (a, b) {
        (TimeUnit::Nanosecond, _) | (_, TimeUnit::Nanosecond) => TimeUnit::Nanosecond,
        (TimeUnit::Microsecond, _) | (_, TimeUnit::Microsecond) => TimeUnit::Microsecond,
        (TimeUnit::Millisecond, _) | (_, TimeUnit::Millisecond) => TimeUnit::Millisecond,
        (TimeUnit::Second, TimeUnit::Second) => TimeUnit::Second,
    }
}

fn common_in_subquery_string_other_type(other: &DataType, ansi_mode: bool) -> Option<DataType> {
    if !ansi_mode {
        return Some(DataType::Utf8);
    }
    match other {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(DataType::Int64),
        DataType::Float32
        | DataType::Float64
        | DataType::Decimal128 { .. }
        | DataType::Decimal256 { .. } => Some(DataType::Float64),
        DataType::Boolean => Some(DataType::Boolean),
        DataType::Date32 | DataType::Date64 => Some(DataType::Date32),
        DataType::Timestamp { zone, .. } => Some(DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: normalize_in_timestamp_zone(*zone),
        }),
        _ => Some(DataType::Utf8),
    }
}
