// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, Attribute, BinaryOperator, CallArgument, CastExpression, CastNaming,
    ColumnReference, DataType, DataTypeId, Deferred, Distinct, Expression, ExpressionId,
    ExpressionKind, ExpressionProperties, Field, Filter, Join, JoinCondition, JoinKeyPair,
    JoinKind, Limit, MonotonicId, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    RelationSchema, SelectItem, SymbolId, TypedValue, UnaryOperator, Value,
};

use crate::logical::rewrite_subqueries::SubqueryPreparedCallKind;
use crate::logical::rewrite_subqueries::filter::strip_outer_filter;
use crate::logical::rewrite_subqueries::grouping::{
    build_null_safe_domain_join_keys, try_seed_correlated_global_aggregate,
};
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, add_prepared_system_call, append_grouping_col_exprs,
    append_passthrough_select_items, build_join_schema, build_left_mark_check_expr,
    project_subquery_equi_keys, wrap_false_filter,
};
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;

fn is_pure_project_item(graph: &PlanGraph, item: &SelectItem) -> bool {
    match item {
        SelectItem::Expression { expression, .. } => match graph.expression(*expression) {
            Some(expr) => match &expr.properties {
                Deferred::Ready(props) => !props.volatile && !props.fallible,
                Deferred::Pending(_) => false,
            },
            None => false,
        },
        _ => false,
    }
}

fn is_pure_project_items_at(graph: &PlanGraph, items: &[SelectItem], idx: usize) -> bool {
    if idx >= items.len() {
        true
    } else if !is_pure_project_item(graph, &items[idx]) {
        false
    } else {
        is_pure_project_items_at(graph, items, idx + 1)
    }
}

fn is_pure_project_items(graph: &PlanGraph, items: &[SelectItem]) -> bool {
    is_pure_project_items_at(graph, items, 0)
}

fn strip_exists_top_pure_project(graph: &PlanGraph, mut rel_id: RelationId) -> RelationId {
    let mut fuel = graph.relations().len();
    let mut keep_going = true;
    while keep_going && fuel > 0 {
        fuel -= 1;
        match graph.relation(rel_id) {
            Some(rel) => match &rel.kind {
                RelationKind::SubqueryAlias(alias) => {
                    rel_id = alias.input;
                }
                RelationKind::Project(project)
                    if is_pure_project_items(graph, project.items.as_slice()) =>
                {
                    rel_id = project.input;
                }
                _ => {
                    keep_going = false;
                }
            },
            None => {
                keep_going = false;
            }
        }
    }
    rel_id
}

pub(crate) fn rewrite_exists_subquery(
    graph: &mut PlanGraph,
    left: RelationId,
    subquery: RelationId,
    negated: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let left_schema = graph.require_relation_schema(left, origin)?.clone();
    let (stripped_sub, exists_offset, zero_limit) =
        strip_exists_top_limit_and_sort(graph, subquery)?;
    if zero_limit {
        if negated {
            return Ok(left);
        }
        return wrap_false_filter(graph, left, &left_schema, ctx.boolean_type, origin);
    }
    if is_guaranteed_single_row_aggregate(graph, stripped_sub) {
        let keep = (exists_offset == 0) != negated;
        if keep {
            return Ok(left);
        }
        return wrap_false_filter(graph, left, &left_schema, ctx.boolean_type, origin);
    }
    if exists_offset == 0
        && let Some((seeded_rel, domain_attrs, outer_attrs)) =
            try_seed_correlated_global_aggregate(graph, left, &left_schema, stripped_sub, ctx)?
    {
        let equi_keys =
            build_null_safe_domain_join_keys(graph, &outer_attrs, &domain_attrs, origin)?;
        let kind = if negated {
            JoinKind::LeftAnti
        } else {
            JoinKind::LeftSemi
        };
        return graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right: seeded_rel,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: None,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(left_schema),
            origin,
        });
    }
    let stripped_sub = strip_exists_top_pure_project(graph, stripped_sub);
    let (clean_sub, corr_filter) = strip_outer_filter(graph, stripped_sub, ctx)?;
    let right_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
    let (equi_keys, residual_filter) = split_join_equi_keys(
        graph,
        corr_filter,
        &left_schema,
        &right_schema,
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;
    if exists_offset > 0 {
        return rewrite_exists_with_offset(
            graph,
            OffsetExistsInput {
                left,
                left_schema: &left_schema,
                clean_sub,
                sub_schema: &right_schema,
                equi_keys,
                residual_filter,
                offset: exists_offset,
                negated,
            },
            ctx,
        );
    }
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
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(left_schema),
        origin,
    })
}

fn make_exists_bool_literal(
    graph: &mut PlanGraph,
    value: bool,
    boolean_type: DataTypeId,
    nullable: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let val = graph.add_value(Value::Boolean(value))?;
    let name = graph.intern_symbol("exists")?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(val),
        }),
        field: Deferred::Ready(Field::new(name, boolean_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn prepare_value_exists_subquery(
    graph: &mut PlanGraph,
    clean_sub: RelationId,
    sub_schema: RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    residual_filter: Option<ExpressionId>,
    exists_offset: u64,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(
    RelationId,
    RelationSchema,
    Vec<JoinKeyPair>,
    Option<ExpressionId>,
)> {
    let origin = ctx.origin;
    if residual_filter.is_some() {
        let (final_keys, final_filter) = if !equi_keys.is_empty() {
            let merged = conjoin_pair_exprs(
                graph,
                residual_filter,
                equi_keys.as_slice(),
                false,
                ctx.boolean_type,
                ctx.and_name,
                origin,
            )?;
            (Vec::new(), merged)
        } else {
            (equi_keys, residual_filter)
        };
        return Ok((clean_sub, sub_schema, final_keys, final_filter));
    }
    if equi_keys.is_empty() {
        let resolved_skip = if exists_offset > 0 {
            Some(exists_offset)
        } else {
            None
        };
        let lim = graph.add_relation_detached(Relation {
            kind: RelationKind::Limit(Limit {
                input: clean_sub,
                skip: None,
                fetch: None,
                resolved_skip,
                resolved_fetch: Some(1),
            }),
            schema: Deferred::Ready(sub_schema),
            origin,
        })?;
        let lim_schema = graph.require_relation_schema(lim, origin)?.clone();
        return Ok((lim, lim_schema, equi_keys, None));
    }
    let (proj_sub, proj_schema, projected_keys) =
        project_subquery_equi_keys(graph, clean_sub, equi_keys.as_slice(), origin)?;
    Ok((proj_sub, proj_schema, projected_keys, None))
}

pub(crate) fn rewrite_value_exists(
    graph: &mut PlanGraph,
    current: &mut RelationId,
    subquery: RelationId,
    negated: bool,
    nullable: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<ExpressionId> {
    let origin = ctx.origin;
    let left_schema = graph.require_relation_schema(*current, origin)?.clone();
    let (stripped_sub, exists_offset, zero_limit) =
        strip_exists_top_limit_and_sort(graph, subquery)?;
    if zero_limit {
        return make_exists_bool_literal(graph, negated, ctx.boolean_type, nullable, origin);
    }
    if is_guaranteed_single_row_aggregate(graph, stripped_sub) {
        let result_val = (exists_offset == 0) != negated;
        return make_exists_bool_literal(graph, result_val, ctx.boolean_type, nullable, origin);
    }
    let stripped_sub = strip_exists_top_pure_project(graph, stripped_sub);
    let (clean_sub, corr_filter) = strip_outer_filter(graph, stripped_sub, ctx)?;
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
    let is_uncorrelated = equi_keys.is_empty() && residual_filter.is_none();
    let needs_offset_rewrite = exists_offset > 0 && !is_uncorrelated;
    if needs_offset_rewrite {
        let (next_relation, flag_expr) = rewrite_value_exists_with_offset(
            graph,
            OffsetExistsInput {
                left: *current,
                left_schema: &left_schema,
                clean_sub,
                sub_schema: &sub_schema,
                equi_keys,
                residual_filter,
                offset: exists_offset,
                negated,
            },
            nullable,
            ctx,
        )?;
        *current = next_relation;
        return Ok(flag_expr);
    }
    let use_mark_join = residual_filter.is_some();
    if !use_mark_join && !equi_keys.is_empty() {
        let (proj_sub, _proj_schema, new_keys) =
            project_subquery_equi_keys(graph, clean_sub, equi_keys.as_slice(), origin)?;
        let mark_name = graph.intern_symbol("__sail_subquery_mark")?;
        let mark_attr_id = graph.allocate_attribute_id()?;
        let mark_attr = Attribute {
            id: mark_attr_id,
            field: Field::new(mark_name, ctx.boolean_type, false),
        };
        let mut out_attrs = left_schema.attributes.clone();
        out_attrs.push(mark_attr.clone());
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: *current,
                right: proj_sub,
                kind: JoinKind::LeftMark,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys: new_keys,
                    filter: None,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(RelationSchema::new(out_attrs)),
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
    let (dedup_sub, dedup_schema, equi_keys, residual_filter) = prepare_value_exists_subquery(
        graph,
        clean_sub,
        sub_schema,
        equi_keys,
        residual_filter,
        exists_offset,
        ctx,
    )?;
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
                null_aware: use_mark_join,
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

pub(crate) fn build_exists_marker_relation(
    graph: &mut PlanGraph,
    subquery: RelationId,
    sub_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, Attribute)> {
    let distinct_sub = graph.add_relation_detached(Relation {
        kind: RelationKind::Distinct(Distinct {
            input: subquery,
            on_expressions: None,
        }),
        schema: Deferred::Ready(sub_schema.clone()),
        origin,
    })?;
    let mark_name = graph.intern_symbol("__sail_subquery_mark")?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(mark_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mark_attr_id = graph.allocate_attribute_id()?;
    let mark_attr = Attribute {
        id: mark_attr_id,
        field: Field::new(mark_name, boolean_type, false),
    };
    let mut items = Vec::with_capacity(sub_schema.attributes.len() + 1);
    let mut attrs = Vec::with_capacity(sub_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        sub_schema.attributes.as_slice(),
        origin,
        &mut items,
        &mut attrs,
    )?;
    items.push(SelectItem::Expression {
        expression: true_expr,
        alias: Some(mark_name),
        metadata: None,
    });
    attrs.push(mark_attr.clone());
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: distinct_sub,
            items,
        }),
        schema: Deferred::Ready(RelationSchema::new(attrs)),
        origin,
    })?;
    Ok((proj, mark_attr))
}

pub(crate) fn build_marker_check_expr(
    graph: &mut PlanGraph,
    mark_attr: Attribute,
    negated: bool,
    boolean_type: DataTypeId,
    nullable: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut nullable_field = mark_attr.field;
    nullable_field.nullable = true;
    let mark_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(mark_attr.id)),
        field: Deferred::Ready(nullable_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let op = if negated {
        UnaryOperator::IsNull
    } else {
        UnaryOperator::IsNotNull
    };
    let check_name = graph.intern_symbol("exists")?;
    let check_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: op,
            expression: mark_col,
        },
        field: Deferred::Ready(Field::new(check_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    if nullable {
        graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: check_expr,
                target_type: boolean_type,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            field: Deferred::Ready(Field::new(check_name, boolean_type, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    } else {
        Ok(check_expr)
    }
}

pub(crate) fn conjoin_pair_exprs(
    graph: &mut PlanGraph,
    mut acc: Option<ExpressionId>,
    pairs: &[JoinKeyPair],
    null_aware: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let mut i = 0usize;
    while i < pairs.len() {
        let pred = build_join_pair_predicate(graph, pairs[i], null_aware, boolean_type, origin)?;
        acc = match acc {
            Some(prev) => Some(graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::And,
                    left: prev,
                    right: pred,
                },
                field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?),
            None => Some(pred),
        };
        i += 1;
    }
    Ok(acc)
}

struct OffsetExistsInput<'a> {
    left: RelationId,
    left_schema: &'a RelationSchema,
    clean_sub: RelationId,
    sub_schema: &'a RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    residual_filter: Option<ExpressionId>,
    offset: u64,
    negated: bool,
}

fn strip_exists_top_limit_and_sort(
    graph: &PlanGraph,
    subquery: RelationId,
) -> PlanResult<(RelationId, u64, bool)> {
    let mut cur = subquery;
    let mut offset = 0u64;
    let mut zero_limit = false;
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
                if let Some(fetch) = limit.resolved_fetch
                    && fetch == 0
                {
                    zero_limit = true;
                }
                if let Some(skip) = limit.resolved_skip {
                    offset = offset.saturating_add(skip);
                }
                cur = limit.input;
            }
            RelationKind::Sort(sort) => {
                if let Some(fetch) = sort.fetch
                    && fetch == 0
                {
                    zero_limit = true;
                }
                cur = sort.input;
            }
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            _ => break,
        }
    }
    Ok((cur, offset, zero_limit))
}

fn is_guaranteed_single_row_aggregate(graph: &PlanGraph, relation_id: RelationId) -> bool {
    let mut cur = relation_id;
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return false;
        }
        visited[idx] = true;
        let Some(relation) = graph.relation(cur) else {
            return false;
        };
        match &relation.kind {
            RelationKind::Aggregate(agg) => {
                return agg.grouping.is_empty() && agg.having.is_none();
            }
            RelationKind::Project(proj) => {
                cur = proj.input;
            }
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            _ => return false,
        }
    }
}

fn build_join_pair_predicate(
    graph: &mut PlanGraph,
    pair: JoinKeyPair,
    null_aware: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let eq_op = if pair.null_safe {
        BinaryOperator::IsNotDistinctFrom
    } else {
        BinaryOperator::Equal
    };
    let eq_name = graph.intern_symbol("eq")?;
    let eq_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: eq_op,
            left: pair.left,
            right: pair.right,
        },
        field: Deferred::Ready(Field::new(eq_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    if !null_aware || pair.null_safe {
        return Ok(eq_expr);
    }
    let null_name = graph.intern_symbol("is_null")?;
    let left_null = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: pair.left,
        },
        field: Deferred::Ready(Field::new(null_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let right_null = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: pair.right,
        },
        field: Deferred::Ready(Field::new(null_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let or_name = graph.intern_symbol("or")?;
    let or_left = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: eq_expr,
            right: left_null,
        },
        field: Deferred::Ready(Field::new(or_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: or_left,
            right: right_null,
        },
        field: Deferred::Ready(Field::new(or_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn rewrite_value_exists_with_offset(
    graph: &mut PlanGraph,
    input: OffsetExistsInput<'_>,
    nullable: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, ExpressionId)> {
    let origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let rid_name = graph.intern_symbol("__sail_exists_rid")?;
    let rid_attr_id = graph.allocate_attribute_id()?;
    let rid_attr = Attribute {
        id: rid_attr_id,
        field: Field::new(rid_name, int64_type, false),
    };
    let mut left_with_rid_attrs = input.left_schema.attributes.clone();
    left_with_rid_attrs.push(rid_attr);
    let left_with_rid_schema = RelationSchema::new(left_with_rid_attrs);
    let left_with_rid = graph.add_relation_detached(Relation {
        kind: RelationKind::MonotonicId(MonotonicId {
            input: input.left,
            column_name: rid_name,
        }),
        schema: Deferred::Ready(left_with_rid_schema.clone()),
        origin,
    })?;

    let hit_name = graph.intern_symbol("__sail_exists_hit")?;
    let hit_attr_id = graph.allocate_attribute_id()?;
    let hit_attr = Attribute {
        id: hit_attr_id,
        field: Field::new(hit_name, boolean_type, false),
    };
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mut sub_proj_items = Vec::with_capacity(input.sub_schema.attributes.len() + 1);
    let mut sub_proj_attrs = Vec::with_capacity(input.sub_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        input.sub_schema.attributes.as_slice(),
        origin,
        &mut sub_proj_items,
        &mut sub_proj_attrs,
    )?;
    sub_proj_items.push(SelectItem::Expression {
        expression: true_lit,
        alias: Some(hit_name),
        metadata: None,
    });
    sub_proj_attrs.push(hit_attr.clone());
    let sub_with_hit_schema = RelationSchema::new(sub_proj_attrs);
    let sub_with_hit = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: input.clean_sub,
            items: sub_proj_items,
        }),
        schema: Deferred::Ready(sub_with_hit_schema.clone()),
        origin,
    })?;

    let join_schema = build_join_schema(
        JoinKind::LeftOuter,
        &left_with_rid_schema,
        &sub_with_hit_schema,
    );
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: left_with_rid,
            right: sub_with_hit,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: input.equi_keys,
                filter: input.residual_filter,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(join_schema),
        origin,
    })?;

    let mut grouping = Vec::with_capacity(left_with_rid_schema.attributes.len());
    let mut agg_attrs = Vec::with_capacity(left_with_rid_schema.attributes.len() + 1);
    append_grouping_col_exprs(
        graph,
        left_with_rid_schema.attributes.as_slice(),
        origin,
        &mut grouping,
        &mut agg_attrs,
    )?;

    let hit_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(hit_attr.id)),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cnt_name = graph.intern_symbol("__sail_exists_cnt")?;
    let (count_call, cnt_type, cnt_nullable) = add_prepared_system_call(
        graph,
        ctx,
        SubqueryPreparedCallKind::CountBoolean,
        vec![CallArgument {
            name: None,
            expression: hit_col,
        }],
        cnt_name,
        &DataType::Int64,
        false,
    )?;
    let cnt_attr_id = graph.allocate_attribute_id()?;
    let cnt_attr = Attribute {
        id: cnt_attr_id,
        field: Field::new(cnt_name, cnt_type, cnt_nullable),
    };
    agg_attrs.push(cnt_attr.clone());
    let agg_schema = RelationSchema::new(agg_attrs);
    let agg_relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: joined,
            grouping,
            aggregates: vec![count_call],
            aggregate_aliases: vec![Some(cnt_name)],
            having: None,
            with_grouping_expressions: true,
            mode: AggregateMode::Single,
            limit: None,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(agg_schema),
        origin,
    })?;

    let cnt_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(cnt_attr.id)),
        field: Deferred::Ready(cnt_attr.field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let offset_i64 = if input.offset > i64::MAX as u64 {
        i64::MAX
    } else {
        input.offset as i64
    };
    let off_val = graph.add_value(Value::Int64(offset_i64))?;
    let off_name = graph.intern_symbol("__sail_exists_offset")?;
    let off_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(off_val),
        }),
        field: Deferred::Ready(Field::new(off_name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cmp_op = if input.negated {
        BinaryOperator::LessThanOrEqual
    } else {
        BinaryOperator::GreaterThan
    };
    let flag_name = graph.intern_symbol("exists")?;
    let flag_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: cmp_op,
            left: cnt_col,
            right: off_lit,
        },
        field: Deferred::Ready(Field::new(flag_name, boolean_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok((agg_relation, flag_expr))
}

fn rewrite_exists_with_offset(
    graph: &mut PlanGraph,
    input: OffsetExistsInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let rid_name = graph.intern_symbol("__sail_exists_rid")?;
    let rid_attr_id = graph.allocate_attribute_id()?;
    let rid_attr = Attribute {
        id: rid_attr_id,
        field: Field::new(rid_name, int64_type, false),
    };
    let mut left_with_rid_attrs = input.left_schema.attributes.clone();
    left_with_rid_attrs.push(rid_attr);
    let left_with_rid_schema = RelationSchema::new(left_with_rid_attrs);
    let left_with_rid = graph.add_relation_detached(Relation {
        kind: RelationKind::MonotonicId(MonotonicId {
            input: input.left,
            column_name: rid_name,
        }),
        schema: Deferred::Ready(left_with_rid_schema.clone()),
        origin,
    })?;

    // Append a non-null marker column to `clean_sub` so `count(hit)` counts matching right rows.
    let hit_name = graph.intern_symbol("__sail_exists_hit")?;
    let hit_attr_id = graph.allocate_attribute_id()?;
    let hit_attr = Attribute {
        id: hit_attr_id,
        field: Field::new(hit_name, boolean_type, false),
    };
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mut sub_proj_items = Vec::with_capacity(input.sub_schema.attributes.len() + 1);
    let mut sub_proj_attrs = Vec::with_capacity(input.sub_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        input.sub_schema.attributes.as_slice(),
        origin,
        &mut sub_proj_items,
        &mut sub_proj_attrs,
    )?;
    sub_proj_items.push(SelectItem::Expression {
        expression: true_lit,
        alias: Some(hit_name),
        metadata: None,
    });
    sub_proj_attrs.push(hit_attr.clone());
    let sub_with_hit_schema = RelationSchema::new(sub_proj_attrs);
    let sub_with_hit = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: input.clean_sub,
            items: sub_proj_items,
        }),
        schema: Deferred::Ready(sub_with_hit_schema.clone()),
        origin,
    })?;

    let join_schema = build_join_schema(
        JoinKind::LeftOuter,
        &left_with_rid_schema,
        &sub_with_hit_schema,
    );
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: left_with_rid,
            right: sub_with_hit,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: input.equi_keys,
                filter: input.residual_filter,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(join_schema),
        origin,
    })?;

    // Group by all `left_with_rid` columns and compute `count(__sail_exists_hit)`.
    let mut grouping = Vec::with_capacity(left_with_rid_schema.attributes.len());
    let mut agg_attrs = Vec::with_capacity(left_with_rid_schema.attributes.len() + 1);
    append_grouping_col_exprs(
        graph,
        left_with_rid_schema.attributes.as_slice(),
        origin,
        &mut grouping,
        &mut agg_attrs,
    )?;

    let hit_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(hit_attr.id)),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cnt_name = graph.intern_symbol("__sail_exists_cnt")?;
    let (count_call, cnt_type, cnt_nullable) = add_prepared_system_call(
        graph,
        ctx,
        SubqueryPreparedCallKind::CountBoolean,
        vec![CallArgument {
            name: None,
            expression: hit_col,
        }],
        cnt_name,
        &DataType::Int64,
        false,
    )?;
    let cnt_attr_id = graph.allocate_attribute_id()?;
    let cnt_attr = Attribute {
        id: cnt_attr_id,
        field: Field::new(cnt_name, cnt_type, cnt_nullable),
    };
    agg_attrs.push(cnt_attr.clone());
    let agg_schema = RelationSchema::new(agg_attrs);
    let agg_relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: joined,
            grouping,
            aggregates: vec![count_call],
            aggregate_aliases: vec![Some(cnt_name)],
            having: None,
            with_grouping_expressions: true,
            mode: AggregateMode::Single,
            limit: None,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(agg_schema.clone()),
        origin,
    })?;

    let cnt_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(cnt_attr.id)),
        field: Deferred::Ready(cnt_attr.field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let offset_i64 = if input.offset > (i64::MAX as u64) {
        i64::MAX
    } else {
        input.offset as i64
    };
    let offset_val = graph.add_value(Value::Int64(offset_i64))?;
    let offset_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(offset_val),
        }),
        field: Deferred::Ready(Field::new(cnt_name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cmp_op = if input.negated {
        BinaryOperator::LessThanOrEqual
    } else {
        BinaryOperator::GreaterThan
    };
    let cmp_pred = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: cmp_op,
            left: cnt_col,
            right: offset_lit,
        },
        field: Deferred::Ready(Field::new(cnt_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let filtered = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: agg_relation,
            predicate: cmp_pred,
        }),
        schema: Deferred::Ready(agg_schema),
        origin,
    })?;

    // Project back to the exact original `left_schema`.
    let mut final_items = Vec::with_capacity(input.left_schema.attributes.len());
    let mut final_attrs = Vec::with_capacity(input.left_schema.attributes.len());
    append_passthrough_select_items(
        graph,
        input.left_schema.attributes.as_slice(),
        origin,
        &mut final_items,
        &mut final_attrs,
    )?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: filtered,
            items: final_items,
        }),
        schema: Deferred::Ready(input.left_schema.clone()),
        origin,
    })
}
