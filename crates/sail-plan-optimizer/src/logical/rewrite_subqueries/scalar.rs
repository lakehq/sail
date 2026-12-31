// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, BinaryOperator, CaseExpression, CastExpression, CastNaming,
    ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, FunctionId, Join, JoinCondition, JoinKeyPair, JoinKind, Limit,
    MonotonicId, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema,
    SeededRandom, SelectItem, SortOrderExpression, SymbolId, TypedValue, UnaryOperator, Value,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::PreparedSubqueryFunctions;
use crate::logical::rewrite_subqueries::exists::rewrite_value_exists;
use crate::logical::rewrite_subqueries::filter::strip_outer_filter;
use crate::logical::rewrite_subqueries::grouping::try_rewrite_empty_grouping_set_scalar_subquery;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, append_attrs_to_vec, append_grouping_col_exprs,
    append_passthrough_select_items, build_join_schema, expression_has_outer_ref,
    expressions_contain_subquery, relation_contains_outer_ref, remap_subquery_relation,
};
use crate::logical::rewrite_subqueries::in_subquery::{
    data_type_contains_map, rewrite_value_in_subquery,
};
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;
use crate::logical::rewrite_subqueries::lateral::{
    convert_outer_refs_in_schema, try_rewrite_one_row_scalar_subquery,
};
use crate::logical::rewrite_subqueries::offset::{
    effective_subquery_after_top_sort, extract_top_limit_and_sort,
    try_handle_scalar_subquery_top_limit,
};

pub(crate) fn rewrite_project_scalar_subqueries(
    graph: &mut PlanGraph,
    mut current: RelationId,
    items: Vec<SelectItem>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let (staged_input, staged_items) =
        stage_unconditional_seeded_randoms_in_items(graph, current, items, ctx.origin)?;
    current = staged_input;
    let mut out = Vec::with_capacity(staged_items.len());
    for item in staged_items {
        let (next, rewritten) = rewrite_project_item_subqueries(graph, current, item, mapped, ctx)?;
        current = next;
        out.push(rewritten);
    }
    Ok((current, out))
}

pub(crate) fn rewrite_expr_list_subqueries(
    graph: &mut PlanGraph,
    mut current: RelationId,
    exprs: Vec<ExpressionId>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Vec<ExpressionId>)> {
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let (next, rewritten) =
            rewrite_scalar_subqueries_in_expr(graph, current, expr, mapped, ctx)?;
        current = next;
        out.push(rewritten);
    }
    Ok((current, out))
}

pub(crate) fn rewrite_sort_orders_subqueries(
    graph: &mut PlanGraph,
    mut current: RelationId,
    orders: Vec<SortOrderExpression>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Vec<SortOrderExpression>)> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        let (next, rewritten) =
            rewrite_scalar_subqueries_in_expr(graph, current, order.expression, mapped, ctx)?;
        current = next;
        out.push(SortOrderExpression {
            expression: rewritten,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok((current, out))
}

pub(crate) fn rewrite_scalar_subqueries_in_expr(
    graph: &mut PlanGraph,
    current: RelationId,
    root: ExpressionId,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, ExpressionId)> {
    if !expressions_contain_subquery(graph, &[root]) {
        return Ok((current, root));
    }
    let mut rewriter = ScalarSubqueryExtractor {
        current,
        mapped_relations: mapped,
        boolean_type: ctx.boolean_type,
        and_name: ctx.and_name,
        prepared: ctx.prepared,
    };
    let rewritten = rewrite_expression(graph, root, false, &mut rewriter)?;
    Ok((rewriter.current, rewritten))
}

pub(crate) fn is_count_aggregate_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    if let ExpressionKind::FunctionCall(call) = &expr.kind
        && let Deferred::Ready(fn_id) = call.function
        && let Some(def) = graph.resources().function(fn_id)
        && let Some(name) = graph.symbols().get(def.key.name)
    {
        return name.eq_ignore_ascii_case("count") || name.eq_ignore_ascii_case("count_if");
    }
    false
}

fn rewrite_project_item_subqueries(
    graph: &mut PlanGraph,
    current: RelationId,
    item: SelectItem,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, SelectItem)> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let (next, rewritten) =
                rewrite_scalar_subqueries_in_expr(graph, current, expression, mapped, ctx)?;
            Ok((
                next,
                SelectItem::Expression {
                    expression: rewritten,
                    alias,
                    metadata,
                },
            ))
        }
        other => Ok((current, other)),
    }
}

struct ScalarSubqueryExtractor<'a> {
    current: RelationId,
    mapped_relations: &'a [Option<RelationId>],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    prepared: &'a PreparedSubqueryFunctions,
}

impl ExpressionRewriter for ScalarSubqueryExtractor<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let orig_nullable = match &expression.field {
            Deferred::Ready(f) => f.nullable,
            Deferred::Pending(_) => true,
        };
        let expr_ctx = SubqueryRewriteContext {
            boolean_type: self.boolean_type,
            and_name: self.and_name,
            prepared: self.prepared,
            origin,
        };
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_subquery_relation(self.mapped_relations, subquery);
                let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
                if let Some(inlined_expr) = try_rewrite_one_row_scalar_subquery(
                    graph,
                    &left_schema,
                    subquery,
                    orig_nullable,
                    origin,
                )? {
                    return Ok(inlined_expr);
                }
                if let Some((joined_relation, col_expr)) =
                    try_rewrite_empty_grouping_set_scalar_subquery(
                        graph,
                        self.current,
                        &left_schema,
                        subquery,
                        orig_nullable,
                        expr_ctx,
                    )?
                {
                    self.current = joined_relation;
                    return Ok(col_expr);
                }
                let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
                let Some(first_attr) = orig_sub_schema.attributes.first().cloned() else {
                    return Err(PlanError::InvalidProjection { origin });
                };
                let top = extract_top_limit_and_sort(graph, subquery);
                if let Some((next_current, col_expr)) = try_handle_scalar_subquery_top_limit(
                    graph,
                    self.current,
                    &left_schema,
                    &first_attr,
                    &top,
                    orig_nullable,
                    expr_ctx,
                )? {
                    self.current = next_current;
                    return Ok(col_expr);
                }
                let effective_sub = effective_subquery_after_top_sort(subquery, &top);
                if let Some((next_current, col_expr)) = try_rewrite_inequality_scalar_aggregate(
                    graph,
                    self.current,
                    &left_schema,
                    effective_sub,
                    orig_nullable,
                    expr_ctx,
                )? {
                    self.current = next_current;
                    return Ok(col_expr);
                }
                let (clean_sub, corr_filter) = strip_outer_filter(graph, effective_sub, expr_ctx)?;
                let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
                let (equi_keys, residual_filter) = split_join_equi_keys(
                    graph,
                    corr_filter,
                    &left_schema,
                    &sub_schema,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let is_uncorrelated = equi_keys.is_empty() && residual_filter.is_none();
                let limited_sub = if is_uncorrelated {
                    graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input: clean_sub,
                            skip: None,
                            fetch: None,
                            resolved_skip: None,
                            resolved_fetch: Some(1),
                        }),
                        schema: Deferred::Ready(sub_schema.clone()),
                        origin,
                    })?
                } else {
                    clean_sub
                };
                let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &sub_schema);
                let joined = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left: self.current,
                        right: limited_sub,
                        kind: JoinKind::LeftOuter,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter: residual_filter,
                            null_aware: false,
                        }),
                        join_data_type: None,
                        strategy: Deferred::pending(),
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })?;
                self.current = joined;
                let mut col_field = first_attr.field.clone();
                col_field.nullable = orig_nullable;
                let col_expr = graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
                    field: Deferred::Ready(col_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?;
                if !is_uncorrelated && is_zero_on_empty_count_subquery(graph, clean_sub) {
                    wrap_zero_on_null_i64(
                        graph,
                        col_expr,
                        first_attr.field.name,
                        first_attr.field.data_type,
                        self.boolean_type,
                        orig_nullable,
                        origin,
                    )
                } else {
                    Ok(col_expr)
                }
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_subquery_relation(self.mapped_relations, subquery);
                rewrite_value_exists(
                    graph,
                    &mut self.current,
                    subquery,
                    negated,
                    orig_nullable,
                    expr_ctx,
                )
            }
            ExpressionKind::InSubquery {
                expression: left_expr_id,
                subquery,
                negated,
            } => {
                let subquery = remap_subquery_relation(self.mapped_relations, subquery);
                let left_expr = require_mapped_expression(mapped, left_expr_id, origin)?;
                rewrite_value_in_subquery(
                    graph,
                    &mut self.current,
                    left_expr,
                    subquery,
                    negated,
                    orig_nullable,
                    expr_ctx,
                )
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn is_zero_on_empty_count_subquery(graph: &PlanGraph, relation_id: RelationId) -> bool {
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
                return agg.aggregates.len() == 1
                    && is_count_aggregate_expr(graph, agg.aggregates[0]);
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

fn wrap_zero_on_null_i64(
    graph: &mut PlanGraph,
    col_expr: ExpressionId,
    name: SymbolId,
    int64_type: DataTypeId,
    boolean_type: DataTypeId,
    nullable: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(DataType::Int64) = graph.data_type(int64_type) else {
        return Ok(col_expr);
    };
    let is_null = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: col_expr,
        },
        field: Deferred::Ready(Field::new(name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let zero_val = graph.add_value(Value::Int64(0))?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(zero_val),
        }),
        field: Deferred::Ready(Field::new(name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(is_null, zero_lit)],
            else_expression: Some(col_expr),
        }),
        field: Deferred::Ready(Field::new(name, int64_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

struct InequalityScalarAggSpec {
    top_proj_expr: Option<ExpressionId>,
    top_proj_attr: Option<Attribute>,
    having_pred: Option<ExpressionId>,
    agg: Aggregate,
    agg_schema: RelationSchema,
    agg_origin: Origin,
}

struct InequalityJoinedAggInput<'a> {
    outer_with_rid: RelationId,
    outer_rid_schema: &'a RelationSchema,
    clean_input: RelationId,
    clean_input_schema: &'a RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    residual_filter: Option<ExpressionId>,
    agg: Aggregate,
    agg_schema: &'a RelationSchema,
    agg_origin: Origin,
}

fn try_rewrite_inequality_scalar_aggregate(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    subquery: RelationId,
    orig_nullable: bool,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    let origin = ctx.origin;
    let Some(spec) = unwrap_inequality_scalar_agg(graph, subquery) else {
        return Ok(None);
    };
    if schema_contains_map(graph, left_schema)
        || !relation_contains_outer_ref(graph, spec.agg.input)
    {
        return Ok(None);
    }
    let (having_ok, having_pred) =
        convert_optional_outer_expr(graph, spec.having_pred, left_schema)?;
    if !having_ok {
        return Ok(None);
    }
    let (proj_ok, top_proj_expr) =
        convert_optional_outer_expr(graph, spec.top_proj_expr, left_schema)?;
    if !proj_ok {
        return Ok(None);
    }
    let (clean_input, corr_filter) = strip_outer_filter(graph, spec.agg.input, ctx)?;
    if corr_filter.is_none() || relation_contains_outer_ref(graph, clean_input) {
        return Ok(None);
    }
    let clean_input_schema = graph.require_relation_schema(clean_input, origin)?.clone();
    let (equi_keys, residual_filter) = split_join_equi_keys(
        graph,
        corr_filter,
        left_schema,
        &clean_input_schema,
        ctx.boolean_type,
        ctx.and_name,
        origin,
    )?;
    if residual_filter.is_none() {
        return Ok(None);
    }
    let (outer_with_rid, outer_rid_schema) =
        build_inequality_outer_with_rid(graph, current_left, left_schema, origin)?;
    let Some(grouped) = build_inequality_joined_agg(
        graph,
        InequalityJoinedAggInput {
            outer_with_rid,
            outer_rid_schema: &outer_rid_schema,
            clean_input,
            clean_input_schema: &clean_input_schema,
            equi_keys,
            residual_filter,
            agg: spec.agg,
            agg_schema: &spec.agg_schema,
            agg_origin: spec.agg_origin,
        },
        ctx,
    )?
    else {
        return Ok(None);
    };
    let (val_expr, out_field) = build_inequality_scalar_val_expr(
        graph,
        &spec.agg_schema,
        top_proj_expr,
        spec.top_proj_attr,
        having_pred,
        orig_nullable,
        origin,
    )?;
    let result = build_inequality_scalar_final_project(
        graph,
        grouped,
        left_schema,
        val_expr,
        out_field,
        origin,
    )?;
    Ok(Some(result))
}

fn skip_subquery_alias_and_sort(graph: &PlanGraph, start: RelationId) -> RelationId {
    let mut cur = start;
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
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            RelationKind::Sort(sort) => {
                cur = sort.input;
            }
            _ => break,
        }
    }
    cur
}

fn extract_single_project_expr(items: &[SelectItem]) -> Option<ExpressionId> {
    if items.len() != 1 {
        return None;
    }
    match &items[0] {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn unwrap_inequality_scalar_agg(
    graph: &PlanGraph,
    subquery: RelationId,
) -> Option<InequalityScalarAggSpec> {
    let mut cur = skip_subquery_alias_and_sort(graph, subquery);
    let mut top_proj_expr = None;
    let mut top_proj_attr = None;
    if let Some(relation) = graph.relation(cur)
        && let RelationKind::Project(proj) = &relation.kind
        && let Deferred::Ready(proj_schema) = &relation.schema
        && proj_schema.attributes.len() == 1
        && let Some(expr_id) = extract_single_project_expr(proj.items.as_slice())
    {
        top_proj_expr = Some(expr_id);
        top_proj_attr = Some(proj_schema.attributes[0].clone());
        cur = skip_subquery_alias_and_sort(graph, proj.input);
    }
    let mut having_pred = None;
    if let Some(relation) = graph.relation(cur)
        && let RelationKind::Filter(filter) = &relation.kind
    {
        having_pred = Some(filter.predicate);
        cur = skip_subquery_alias_and_sort(graph, filter.input);
    }
    let agg_relation = graph.relation(cur)?;
    let RelationKind::Aggregate(agg) = &agg_relation.kind else {
        return None;
    };
    let Deferred::Ready(agg_schema) = &agg_relation.schema else {
        return None;
    };
    if !agg.grouping.is_empty()
        || agg.aggregates.is_empty()
        || agg_schema.attributes.len() != agg.aggregates.len()
    {
        return None;
    }
    Some(InequalityScalarAggSpec {
        top_proj_expr,
        top_proj_attr,
        having_pred,
        agg: agg.clone(),
        agg_schema: agg_schema.clone(),
        agg_origin: agg_relation.origin,
    })
}

fn schema_contains_map(graph: &PlanGraph, schema: &RelationSchema) -> bool {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if data_type_contains_map(graph, schema.attributes[i].field.data_type) {
            return true;
        }
        i += 1;
    }
    false
}

struct RefreshExprColumnsFromSchema<'a> {
    schema: &'a RelationSchema,
}

impl ExpressionRewriter for RefreshExprColumnsFromSchema<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
                if let Some(attr) = self.schema.find_attribute(attr_id) {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                        field: Deferred::Ready(attr.field.clone()),
                        properties: expression.properties,
                        origin,
                    })
                } else {
                    graph.add_expression(expression)
                }
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn refresh_expr_columns_from_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = RefreshExprColumnsFromSchema { schema };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn attach_filter_to_agg_expr(
    graph: &mut PlanGraph,
    agg_expr_id: ExpressionId,
    filter_pred: ExpressionId,
    joined_schema: &RelationSchema,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<ExpressionId>> {
    let refreshed_id = refresh_expr_columns_from_schema(graph, agg_expr_id, joined_schema)?;
    let Some(expr) = graph.expression(refreshed_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::FunctionCall(mut call) = expr.kind else {
        return Ok(None);
    };
    let next_filter = match call.filter {
        Some(existing) => graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: existing,
                right: filter_pred,
            },
            field: Deferred::Ready(Field::new(ctx.and_name, ctx.boolean_type, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: ctx.origin,
        })?,
        None => filter_pred,
    };
    call.filter = Some(next_filter);
    let updated = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(call),
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })?;
    Ok(Some(updated))
}

fn attach_filter_to_all_agg_exprs(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
    filter_pred: ExpressionId,
    joined_schema: &RelationSchema,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(aggregates.len());
    let mut i = 0usize;
    while i < aggregates.len() {
        let Some(updated) =
            attach_filter_to_agg_expr(graph, aggregates[i], filter_pred, joined_schema, ctx)?
        else {
            return Ok(None);
        };
        out.push(updated);
        i += 1;
    }
    Ok(Some(out))
}

fn convert_optional_outer_expr(
    graph: &mut PlanGraph,
    expr_opt: Option<ExpressionId>,
    left_schema: &RelationSchema,
) -> PlanResult<(bool, Option<ExpressionId>)> {
    match expr_opt {
        Some(expr_id) => {
            if expression_has_outer_ref(graph, expr_id) {
                let converted = convert_outer_refs_in_schema(graph, expr_id, left_schema)?;
                if expression_has_outer_ref(graph, converted) {
                    Ok((false, None))
                } else {
                    Ok((true, Some(converted)))
                }
            } else {
                Ok((true, Some(expr_id)))
            }
        }
        None => Ok((true, None)),
    }
}

fn append_present_marker_project(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Attribute)> {
    let present_name = graph.intern_symbol("__sail_corr_present")?;
    let present_val = graph.add_value(Value::Boolean(true))?;
    let present_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(present_val),
        }),
        field: Deferred::Ready(Field::new(present_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let present_attr_id = graph.allocate_attribute_id()?;
    let present_attr = Attribute {
        id: present_attr_id,
        field: Field::new(present_name, boolean_type, false),
    };
    let mut items = Vec::with_capacity(input_schema.attributes.len() + 1);
    let mut attrs = Vec::with_capacity(input_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        input_schema.attributes.as_slice(),
        origin,
        &mut items,
        &mut attrs,
    )?;
    items.push(SelectItem::Expression {
        expression: present_lit,
        alias: Some(present_name),
        metadata: None,
    });
    attrs.push(present_attr.clone());
    let marked_schema = RelationSchema::new(attrs);
    let marked_relation = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(marked_schema.clone()),
        origin,
    })?;
    Ok((marked_relation, marked_schema, present_attr))
}

fn build_inequality_outer_with_rid(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let rid_name = graph.intern_symbol("__sail_corr_rid")?;
    let rid_attr_id = graph.allocate_attribute_id()?;
    let rid_attr = Attribute {
        id: rid_attr_id,
        field: Field::new(rid_name, int64_type, false),
    };
    let mut outer_rid_attrs = left_schema.attributes.clone();
    outer_rid_attrs.push(rid_attr);
    let outer_rid_schema = RelationSchema::new(outer_rid_attrs);
    let outer_with_rid = graph.add_relation_detached(Relation {
        kind: RelationKind::MonotonicId(MonotonicId {
            input: current_left,
            column_name: rid_name,
        }),
        schema: Deferred::Ready(outer_rid_schema.clone()),
        origin,
    })?;
    Ok((outer_with_rid, outer_rid_schema))
}

fn build_inequality_present_not_null(
    graph: &mut PlanGraph,
    present_attr: &Attribute,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let present_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(present_attr.id)),
        field: Deferred::Ready(Field::new(present_attr.field.name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: present_col,
        },
        field: Deferred::Ready(Field::new(present_attr.field.name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn build_inequality_joined_agg(
    graph: &mut PlanGraph,
    input: InequalityJoinedAggInput<'_>,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<Option<RelationId>> {
    let origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let (marked_inner, marked_inner_schema, present_attr) = append_present_marker_project(
        graph,
        input.clean_input,
        input.clean_input_schema,
        boolean_type,
        origin,
    )?;
    let joined_schema = build_join_schema(
        JoinKind::LeftOuter,
        input.outer_rid_schema,
        &marked_inner_schema,
    );
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: input.outer_with_rid,
            right: marked_inner,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: input.equi_keys,
                filter: input.residual_filter,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(joined_schema.clone()),
        origin,
    })?;
    let present_not_null =
        build_inequality_present_not_null(graph, &present_attr, boolean_type, origin)?;
    let Some(filtered_aggs) = attach_filter_to_all_agg_exprs(
        graph,
        input.agg.aggregates.as_slice(),
        present_not_null,
        &joined_schema,
        ctx,
    )?
    else {
        return Ok(None);
    };
    let mut grouping = Vec::with_capacity(input.outer_rid_schema.attributes.len());
    let mut grouped_attrs = Vec::with_capacity(
        input.outer_rid_schema.attributes.len() + input.agg_schema.attributes.len(),
    );
    append_grouping_col_exprs(
        graph,
        input.outer_rid_schema.attributes.as_slice(),
        origin,
        &mut grouping,
        &mut grouped_attrs,
    )?;
    append_attrs_to_vec(&mut grouped_attrs, input.agg_schema.attributes.as_slice());
    let grouped = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: joined,
            grouping,
            aggregates: filtered_aggs,
            aggregate_aliases: input.agg.aggregate_aliases,
            having: None,
            with_grouping_expressions: true,
            mode: input.agg.mode,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(RelationSchema::new(grouped_attrs)),
        origin: input.agg_origin,
    })?;
    Ok(Some(grouped))
}

fn build_inequality_scalar_val_expr(
    graph: &mut PlanGraph,
    agg_schema: &RelationSchema,
    top_proj_expr: Option<ExpressionId>,
    top_proj_attr: Option<Attribute>,
    having_pred: Option<ExpressionId>,
    orig_nullable: bool,
    origin: Origin,
) -> PlanResult<(ExpressionId, Field)> {
    let (base_val_expr, base_attr) = match (top_proj_expr, top_proj_attr) {
        (Some(expr_id), Some(attr)) => (expr_id, attr),
        _ => {
            let first = agg_schema.attributes[0].clone();
            let col = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(first.id)),
                field: Deferred::Ready(first.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            (col, first)
        }
    };
    let mut out_field = base_attr.field;
    match having_pred {
        Some(pred) => {
            out_field.nullable = true;
            let null_lit = graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: out_field.data_type,
                    value: None,
                }),
                field: Deferred::Ready(out_field.clone()),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin,
            })?;
            let gated = graph.add_expression(Expression {
                kind: ExpressionKind::Case(CaseExpression {
                    operand: None,
                    when_then: vec![(pred, base_val_expr)],
                    else_expression: Some(null_lit),
                }),
                field: Deferred::Ready(out_field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            Ok((gated, out_field))
        }
        None => {
            if orig_nullable && !out_field.nullable {
                out_field.nullable = true;
                let wrapped = graph.add_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: base_val_expr,
                        target_type: out_field.data_type,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    field: Deferred::Ready(out_field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?;
                Ok((wrapped, out_field))
            } else {
                Ok((base_val_expr, out_field))
            }
        }
    }
}

fn build_inequality_scalar_final_project(
    graph: &mut PlanGraph,
    grouped: RelationId,
    left_schema: &RelationSchema,
    val_expr: ExpressionId,
    out_field: Field,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId)> {
    let out_attr_id = graph.allocate_attribute_id()?;
    let out_attr = Attribute {
        id: out_attr_id,
        field: out_field.clone(),
    };
    let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + 1);
    let mut proj_attrs = Vec::with_capacity(left_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut proj_attrs,
    )?;
    proj_items.push(SelectItem::Expression {
        expression: val_expr,
        alias: Some(out_field.name),
        metadata: None,
    });
    proj_attrs.push(out_attr);
    let final_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: grouped,
            items: proj_items,
        }),
        schema: Deferred::Ready(RelationSchema::new(proj_attrs)),
        origin,
    })?;
    let col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(out_attr_id)),
        field: Deferred::Ready(out_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok((final_proj, col_expr))
}

fn extract_constant_int64_seed(graph: &PlanGraph, mut expr_id: ExpressionId) -> Option<i64> {
    let mut depth = 0usize;
    while depth < 8 {
        let expr = graph.expression(expr_id)?;
        match &expr.kind {
            ExpressionKind::Cast(cast) if !cast.is_try => {
                expr_id = cast.expression;
                depth += 1;
            }
            ExpressionKind::Literal(tv) => {
                let vid = tv.value?;
                return match graph.values().get(vid)? {
                    Value::Int8(v) => Some(i64::from(*v)),
                    Value::Int16(v) => Some(i64::from(*v)),
                    Value::Int32(v) => Some(i64::from(*v)),
                    Value::Int64(v) => Some(*v),
                    Value::UInt8(v) => Some(i64::from(*v)),
                    Value::UInt16(v) => Some(i64::from(*v)),
                    Value::UInt32(v) => Some(i64::from(*v)),
                    _ => None,
                };
            }
            _ => return None,
        }
    }
    None
}

fn is_seeded_rand_primitive(graph: &PlanGraph, fn_id: FunctionId) -> bool {
    let Some(fn_def) = graph.resources().function(fn_id) else {
        return false;
    };
    let Some(prim_name) = graph.symbols().get(fn_def.primitive.name) else {
        return false;
    };
    if prim_name.eq_ignore_ascii_case("spark.scalar.rand") {
        return true;
    }
    prim_name.eq_ignore_ascii_case("spark.scalar.random")
}

fn match_seeded_rand_call(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(i64, Field, Origin)> {
    let expr = graph.expression(expr_id)?;
    let expr_origin = expr.origin;
    let field = match &expr.field {
        Deferred::Ready(f) => f.clone(),
        Deferred::Pending(_) => return None,
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    if call.arguments.len() != 1 || call.filter.is_some() || !call.order_by.is_empty() {
        return None;
    }
    let seed_expr = call.arguments[0].expression;
    if !is_seeded_rand_primitive(graph, fn_id) {
        return None;
    }
    let seed = extract_constant_int64_seed(graph, seed_expr)?;
    Some((seed, field, expr_origin))
}

fn stage_seeded_rand_item(
    graph: &mut PlanGraph,
    current: RelationId,
    item: SelectItem,
    origin: Origin,
) -> PlanResult<(RelationId, SelectItem)> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let matched = match_seeded_rand_call(graph, expression);
            let Some((seed, field, expr_origin)) = matched else {
                return Ok((
                    current,
                    SelectItem::Expression {
                        expression,
                        alias,
                        metadata,
                    },
                ));
            };
            let mut schema = graph.require_relation_schema(current, origin)?.clone();
            let col_sym = graph.intern_symbol("__sail_staged_rand")?;
            let staged_field = Field::new(col_sym, field.data_type, false);
            let attrs = graph.allocate_attributes(&[staged_field])?;
            let attr = attrs[0].clone();
            let attr_id = attr.id;
            schema.attributes.push(attr);
            let staged_relation = graph.add_relation_detached(Relation {
                kind: RelationKind::SeededRandom(SeededRandom {
                    input: current,
                    column_name: col_sym,
                    seed,
                }),
                schema: Deferred::Ready(schema),
                origin: expr_origin,
            })?;
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                field: Deferred::Ready(field),
                properties: Deferred::Ready(ExpressionProperties {
                    volatile: false,
                    fallible: false,
                    constant: false,
                }),
                origin: expr_origin,
            })?;
            Ok((
                staged_relation,
                SelectItem::Expression {
                    expression: col_expr,
                    alias,
                    metadata,
                },
            ))
        }
        other => Ok((current, other)),
    }
}

fn stage_unconditional_seeded_randoms_in_items(
    graph: &mut PlanGraph,
    mut current: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let (next, rewritten) = stage_seeded_rand_item(graph, current, item, origin)?;
        current = next;
        out.push(rewritten);
    }
    Ok((current, out))
}
