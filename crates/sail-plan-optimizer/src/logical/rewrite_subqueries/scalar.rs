// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, CallArgument, CaseExpression,
    CastExpression, CastNaming, ColumnReference, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, FunctionCall, FunctionId,
    Join, JoinCondition, JoinKeyPair, JoinKind, Limit, MonotonicId, Origin, PlanGraph, Project,
    Relation, RelationId, RelationKind, RelationSchema, SeededRandom, SeededRandomColumn,
    SelectItem, SetOpKind, SortOrderExpression, SymbolId, TypedValue, UnaryOperator, Value,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::logical::helpers::rebuild_analyzed_expression;
use crate::logical::rewrite_subqueries::exists::rewrite_value_exists;
use crate::logical::rewrite_subqueries::filter::{has_grouping_set_expr, strip_outer_filter};
use crate::logical::rewrite_subqueries::grouping::try_rewrite_empty_grouping_set_scalar_subquery;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, add_prepared_system_call, append_attrs_to_vec,
    append_grouping_col_exprs, append_passthrough_select_items, build_join_schema,
    expr_contains_non_reproducible_volatile, expression_has_outer_ref,
    expressions_contain_subquery, relation_contains_any_outer_ref, relation_contains_outer_ref,
    relation_contains_volatile_expr, remap_subquery_relation,
    reproducible_seeded_random_seed_index_for_replay, stage_input_file_metadata_in_items,
};
use crate::logical::rewrite_subqueries::in_predicate::{literal_values_equal, strip_alias_expr};
use crate::logical::rewrite_subqueries::in_subquery::{
    data_type_contains_map, rewrite_value_in_subquery,
};
use crate::logical::rewrite_subqueries::join::split_join_equi_keys;
use crate::logical::rewrite_subqueries::lateral::{
    convert_outer_refs_in_schema, try_rewrite_one_row_scalar_subquery,
};
use crate::logical::rewrite_subqueries::offset::{
    build_row_number_window_relation, effective_subquery_after_top_sort,
    extract_top_limit_and_sort, try_handle_scalar_subquery_top_limit,
};
use crate::logical::rewrite_subqueries::{PreparedSubqueryFunctions, SubqueryPreparedCallKind};

type ReusedUncorrelatedScalarCache = Vec<(RelationId, ExpressionId, bool)>;

pub(crate) fn rewrite_project_scalar_subqueries(
    graph: &mut PlanGraph,
    mut current: RelationId,
    items: Vec<SelectItem>,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let (staged_input, staged_items) =
        stage_unconditional_seeded_randoms_in_items(graph, current, items, ctx.origin)?;
    let (staged_input, staged_items) =
        stage_input_file_metadata_in_items(graph, staged_input, staged_items, ctx.origin)?;
    current = staged_input;
    let mut reused_uncorrelated: ReusedUncorrelatedScalarCache = Vec::new();
    let mut out = Vec::with_capacity(staged_items.len());
    for item in staged_items {
        let (next, rewritten, next_reused) = rewrite_project_item_subqueries(
            graph,
            current,
            item,
            mapped,
            ctx,
            reused_uncorrelated,
        )?;
        current = next;
        reused_uncorrelated = next_reused;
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
    let (next, rewritten, _) = rewrite_scalar_subqueries_in_expr_with_cache(
        graph,
        current,
        root,
        mapped,
        ctx,
        Vec::new(),
    )?;
    Ok((next, rewritten))
}

fn rewrite_scalar_subqueries_in_expr_with_cache(
    graph: &mut PlanGraph,
    current: RelationId,
    root: ExpressionId,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
    reused_uncorrelated: ReusedUncorrelatedScalarCache,
) -> PlanResult<(RelationId, ExpressionId, ReusedUncorrelatedScalarCache)> {
    if !expressions_contain_subquery(graph, &[root]) {
        return Ok((current, root, reused_uncorrelated));
    }
    let mut rewriter = ScalarSubqueryExtractor {
        current,
        mapped_relations: mapped,
        boolean_type: ctx.boolean_type,
        and_name: ctx.and_name,
        prepared: ctx.prepared,
        reused_uncorrelated,
    };
    let rewritten = rewrite_expression(graph, root, false, &mut rewriter)?;
    Ok((rewriter.current, rewritten, rewriter.reused_uncorrelated))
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
        return name.eq_ignore_ascii_case("count")
            || name.eq_ignore_ascii_case("count_if")
            || name.eq_ignore_ascii_case("regr_count");
    }
    false
}

fn rewrite_project_item_subqueries(
    graph: &mut PlanGraph,
    current: RelationId,
    item: SelectItem,
    mapped: &[Option<RelationId>],
    ctx: SubqueryRewriteContext<'_>,
    reused_uncorrelated: ReusedUncorrelatedScalarCache,
) -> PlanResult<(RelationId, SelectItem, ReusedUncorrelatedScalarCache)> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let (next, rewritten, next_reused) = rewrite_scalar_subqueries_in_expr_with_cache(
                graph,
                current,
                expression,
                mapped,
                ctx,
                reused_uncorrelated,
            )?;
            Ok((
                next,
                SelectItem::Expression {
                    expression: rewritten,
                    alias,
                    metadata,
                },
                next_reused,
            ))
        }
        other => Ok((current, other, reused_uncorrelated)),
    }
}

struct ScalarSubqueryExtractor<'a> {
    current: RelationId,
    mapped_relations: &'a [Option<RelationId>],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    prepared: &'a PreparedSubqueryFunctions,
    reused_uncorrelated: ReusedUncorrelatedScalarCache,
}

impl ScalarSubqueryExtractor<'_> {
    fn rewrite_scalar_subquery_body(
        &mut self,
        graph: &mut PlanGraph,
        subquery: RelationId,
        orig_nullable: bool,
        expr_ctx: SubqueryRewriteContext<'_>,
    ) -> PlanResult<ExpressionId> {
        let origin = expr_ctx.origin;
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
        if let Some((joined_relation, col_expr)) = try_rewrite_empty_grouping_set_scalar_subquery(
            graph,
            self.current,
            &left_schema,
            subquery,
            orig_nullable,
            expr_ctx,
        )? {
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
        let has_filter_above_agg = subquery_has_filter_above_aggregate(graph, effective_sub);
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
        if relation_contains_any_outer_ref(graph, clean_sub) {
            return Err(PlanError::NotImplemented { origin });
        }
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
        let fuel = graph.relations().len();
        let mut guarded_rn_attr: Option<Attribute> = None;
        let (limited_sub, join_right_schema) = if is_uncorrelated {
            if is_guaranteed_at_most_one_row(graph, clean_sub, fuel) {
                (clean_sub, sub_schema.clone())
            } else if self
                .prepared
                .find(SubqueryPreparedCallKind::RaiseError)
                .is_some()
                && self
                    .prepared
                    .find(SubqueryPreparedCallKind::RowNumber)
                    .is_some()
            {
                let guarded =
                    build_uncorrelated_single_row_guard(graph, clean_sub, &sub_schema, expr_ctx)?;
                (guarded, sub_schema.clone())
            } else {
                let lim = graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: clean_sub,
                        skip: None,
                        fetch: None,
                        resolved_skip: None,
                        resolved_fetch: Some(1),
                    }),
                    schema: Deferred::Ready(sub_schema.clone()),
                    origin,
                })?;
                (lim, sub_schema.clone())
            }
        } else if !is_guaranteed_at_most_one_row(graph, clean_sub, fuel)
            && !is_single_row_per_equi_keys(graph, clean_sub, equi_keys.as_slice(), fuel)
            && !equi_keys.is_empty()
            && residual_filter.is_none()
            && self
                .prepared
                .find(SubqueryPreparedCallKind::RaiseError)
                .is_some()
            && self
                .prepared
                .find(SubqueryPreparedCallKind::RowNumber)
                .is_some()
        {
            let mut part_exprs = Vec::with_capacity(equi_keys.len());
            let mut k = 0usize;
            while k < equi_keys.len() {
                part_exprs.push(equi_keys[k].right);
                k += 1;
            }
            let (win_rel, rn_attr) = build_row_number_window_relation(
                graph,
                clean_sub,
                &sub_schema,
                part_exprs,
                &[],
                expr_ctx,
            )?;
            let win_schema = graph.require_relation_schema(win_rel, origin)?.clone();
            guarded_rn_attr = Some(rn_attr);
            (win_rel, win_schema)
        } else {
            (clean_sub, sub_schema.clone())
        };
        let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &join_right_schema);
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
            field: Deferred::Ready(col_field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let col_expr = if let Some(rn_attr) = guarded_rn_attr {
            wrap_correlated_single_row_guard_expr(graph, col_expr, &col_field, &rn_attr, expr_ctx)?
        } else {
            col_expr
        };
        if !is_uncorrelated
            && !has_filter_above_agg
            && is_zero_on_empty_count_subquery(graph, clean_sub, first_attr.id)
        {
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
        if let Some(subquery) = expression.kind.as_scalar_subquery() {
            let subquery = remap_subquery_relation(self.mapped_relations, subquery);
            let shareable_uncorrelated = !relation_contains_outer_ref(graph, subquery)
                && is_shareable_uncorrelated_scalar_subquery(graph, subquery);
            if shareable_uncorrelated
                && let Some(reused) = find_reused_uncorrelated_scalar(
                    graph,
                    self.reused_uncorrelated.as_slice(),
                    subquery,
                    orig_nullable,
                )
            {
                return Ok(reused);
            }
            let result =
                self.rewrite_scalar_subquery_body(graph, subquery, orig_nullable, expr_ctx)?;
            if shareable_uncorrelated {
                self.reused_uncorrelated
                    .push((subquery, result, orig_nullable));
            }
            return Ok(result);
        }
        if let Some((subquery, negated)) = expression.kind.as_exists() {
            let subquery = remap_subquery_relation(self.mapped_relations, subquery);
            return rewrite_value_exists(
                graph,
                &mut self.current,
                subquery,
                negated,
                orig_nullable,
                expr_ctx,
            );
        }
        if let Some((left_expr_id, subquery, negated)) = expression.kind.as_in_subquery() {
            let subquery = remap_subquery_relation(self.mapped_relations, subquery);
            let left_expr = require_mapped_expression(mapped, left_expr_id, origin)?;
            return rewrite_value_in_subquery(
                graph,
                &mut self.current,
                left_expr,
                subquery,
                negated,
                orig_nullable,
                expr_ctx,
            );
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn subquery_has_filter_above_aggregate(graph: &PlanGraph, relation_id: RelationId) -> bool {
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
            RelationKind::Filter(_) => return true,
            RelationKind::Aggregate(agg) => return agg.having.is_some(),
            RelationKind::Project(proj) => cur = proj.input,
            RelationKind::SubqueryAlias(alias) => cur = alias.input,
            RelationKind::Sort(sort) if sort.fetch.is_none() => cur = sort.input,
            _ => return false,
        }
    }
}

fn is_zero_on_empty_count_subquery(
    graph: &PlanGraph,
    relation_id: RelationId,
    mut target_attr: AttributeId,
) -> bool {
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
                if agg.having.is_some() {
                    return false;
                }
                let Deferred::Ready(schema) = &relation.schema else {
                    return false;
                };
                let Some(pos) = schema.find_position(target_attr) else {
                    return false;
                };
                let pos = pos as usize;
                if pos < agg.grouping.len() {
                    return false;
                }
                let agg_idx = pos - agg.grouping.len();
                return agg_idx < agg.aggregates.len()
                    && is_count_aggregate_expr(graph, agg.aggregates[agg_idx]);
            }
            RelationKind::Project(proj) => {
                // Only look through a bare passthrough projection for `target_attr`. Computed
                // expressions like `count(*) + 10` or `count(*) > 0` do NOT evaluate to 0 on
                // an empty group. Extra correlation-key columns alongside `target_attr` are fine.
                let Deferred::Ready(schema) = &relation.schema else {
                    return false;
                };
                let Some(pos) = schema.find_position(target_attr) else {
                    return false;
                };
                let Some(SelectItem::Expression { expression, .. }) = proj.items.get(pos as usize)
                else {
                    return false;
                };
                let Some(expr) = graph.expression(*expression) else {
                    return false;
                };
                let ExpressionKind::Column(ColumnReference::Resolved(inner_attr)) = expr.kind
                else {
                    return false;
                };
                target_attr = inner_attr;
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
    let residual_volatile = match residual_filter {
        Some(p) => expr_contains_non_reproducible_volatile(graph, p),
        None => false,
    };
    if relation_contains_volatile_expr(graph, clean_input)
        || relation_contains_volatile_expr(graph, current_left)
        || residual_volatile
    {
        return Err(PlanError::NotImplemented { origin });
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
            RelationKind::Sort(sort) if sort.fetch.is_none() => {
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

pub(crate) fn schema_contains_map(graph: &PlanGraph, schema: &RelationSchema) -> bool {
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
        if let Some(attr_id) = expression.kind.as_resolved_column() {
            return if let Some(attr) = self.schema.find_attribute(attr_id) {
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                    field: Deferred::Ready(attr.field.clone()),
                    properties: expression.properties,
                    origin,
                })
            } else {
                graph.add_expression(expression)
            };
        }
        rebuild_analyzed_expression(graph, expression, mapped)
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
            limit: input.agg.limit,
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
            let Some((_seed, field, expr_origin)) = matched else {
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
                    columns: vec![SeededRandomColumn {
                        name: col_sym,
                        expression,
                    }],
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

fn bytes_starts_with(haystack: &[u8], prefix: &[u8]) -> bool {
    if haystack.len() < prefix.len() {
        return false;
    }
    let mut i = 0usize;
    while i < prefix.len() {
        if haystack[i] != prefix[i] {
            return false;
        }
        i += 1;
    }
    true
}

fn bytes_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

fn bytes_prefix_before_leased(bytes: &[u8]) -> Option<&[u8]> {
    let needle = b"#leased_";
    if bytes.len() < needle.len() {
        return None;
    }
    let limit = bytes.len() - needle.len();
    let mut pos = 0usize;
    while pos <= limit {
        let mut matched = true;
        let mut j = 0usize;
        while matched && j < needle.len() {
            if bytes[pos + j] != needle[j] {
                matched = false;
            }
            j += 1;
        }
        if matched {
            return Some(&bytes[..pos]);
        }
        pos += 1;
    }
    None
}

fn is_leased_udf_primitive(prim: &str) -> bool {
    let bytes = prim.as_bytes();
    bytes_starts_with(bytes, b"sail.leased.udf.") || bytes_starts_with(bytes, b"sail.leased.udaf.")
}

fn is_shareable_volatile_call(graph: &PlanGraph, call: &FunctionCall) -> bool {
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    let Some(prim) = graph.symbols().get(def.primitive.name) else {
        return false;
    };
    if is_leased_udf_primitive(prim) {
        return true;
    }
    if matches!(
        prim,
        "spark.scalar.input_file_name"
            | "spark.scalar.input_file_block_start"
            | "spark.scalar.input_file_block_length"
    ) {
        return true;
    }
    reproducible_seeded_random_seed_index_for_replay(graph, call).is_some()
}

fn expr_is_shareable_for_scalar_reuse(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    let mut ok = true;
    while ok && !stack.is_empty() {
        let Some(eid) = stack.pop() else {
            break;
        };
        let idx = eid.0 as usize;
        if idx >= visited.len() {
            ok = false;
            continue;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(eid) else {
            ok = false;
            continue;
        };
        let is_volatile = match expr.properties {
            Deferred::Ready(props) => props.volatile,
            Deferred::Pending(_) => false,
        };
        match &expr.kind {
            ExpressionKind::FunctionCall(call) => {
                if is_volatile && !is_shareable_volatile_call(graph, call) {
                    ok = false;
                } else {
                    expr.push_children(&mut stack);
                }
            }
            ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. } => {
                ok = false;
            }
            _ => {
                if is_volatile {
                    ok = false;
                } else {
                    expr.push_children(&mut stack);
                }
            }
        }
    }
    ok
}

fn all_exprs_shareable_for_scalar_reuse(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    let mut ok = true;
    while ok && i < exprs.len() {
        if !expr_is_shareable_for_scalar_reuse(graph, exprs[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn is_shareable_uncorrelated_scalar_subquery(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.relations().len()];
    let mut ok = true;
    while ok && !stack.is_empty() {
        let Some(rid) = stack.pop() else {
            break;
        };
        let idx = rid.0 as usize;
        if idx >= visited.len() {
            ok = false;
            continue;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rid) else {
            ok = false;
            continue;
        };
        if matches!(rel.kind, RelationKind::Extension(_)) {
            ok = false;
            continue;
        }
        if let RelationKind::Scan(scan) = &rel.kind
            && let Deferred::Ready(source_id) = scan.source
            && let Some(source) = graph.resources().source(source_id)
            && !source.capabilities.is_reusable
        {
            ok = false;
            continue;
        }
        let mut exprs = Vec::new();
        rel.kind.push_root_expressions(&mut exprs);
        if !all_exprs_shareable_for_scalar_reuse(graph, exprs.as_slice()) {
            ok = false;
            continue;
        }
        rel.kind.push_inputs(&mut stack);
    }
    ok
}

fn functions_share_equiv(graph: &PlanGraph, fn_a: FunctionId, fn_b: FunctionId) -> bool {
    if fn_a.0 == fn_b.0 {
        return true;
    }
    let Some(da) = graph.resources().function(fn_a) else {
        return false;
    };
    let Some(db) = graph.resources().function(fn_b) else {
        return false;
    };
    if da.kind != db.kind || da.options != db.options {
        return false;
    }
    let Some(pa) = graph.symbols().get(da.primitive.name) else {
        return false;
    };
    let Some(pb) = graph.symbols().get(db.primitive.name) else {
        return false;
    };
    if !is_leased_udf_primitive(pa) || !is_leased_udf_primitive(pb) {
        return false;
    }
    let Some(ka) = graph.symbols().get(da.key.name) else {
        return false;
    };
    let Some(kb) = graph.symbols().get(db.key.name) else {
        return false;
    };
    let Some(pre_a) = bytes_prefix_before_leased(ka.as_bytes()) else {
        return false;
    };
    let Some(pre_b) = bytes_prefix_before_leased(kb.as_bytes()) else {
        return false;
    };
    bytes_eq(pre_a, pre_b)
}

enum ReuseEquivTask {
    Rel(RelationId, RelationId),
    Expr(ExpressionId, ExpressionId, RelationId, RelationId),
}

fn attr_index_in_relation(
    graph: &PlanGraph,
    rel_id: RelationId,
    attr_id: AttributeId,
) -> Option<usize> {
    let schema = graph.relation_schema(rel_id)?;
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if schema.attributes[i].id.0 == attr_id.0 {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn push_reuse_expr_pairs(
    a: &[ExpressionId],
    b: &[ExpressionId],
    in_a: RelationId,
    in_b: RelationId,
    stack: &mut Vec<ReuseEquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        stack.push(ReuseEquivTask::Expr(a[i], b[i], in_a, in_b));
        i += 1;
    }
    true
}

fn push_reuse_call_arg_pairs(
    a: &[CallArgument],
    b: &[CallArgument],
    in_a: RelationId,
    in_b: RelationId,
    stack: &mut Vec<ReuseEquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        if a[i].name != b[i].name {
            return false;
        }
        stack.push(ReuseEquivTask::Expr(
            a[i].expression,
            b[i].expression,
            in_a,
            in_b,
        ));
        i += 1;
    }
    true
}

fn push_reuse_select_item_pairs(
    a: &[SelectItem],
    b: &[SelectItem],
    in_a: RelationId,
    in_b: RelationId,
    stack: &mut Vec<ReuseEquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        match (&a[i], &b[i]) {
            (
                SelectItem::Expression {
                    expression: ea,
                    metadata: ma,
                    ..
                },
                SelectItem::Expression {
                    expression: eb,
                    metadata: mb,
                    ..
                },
            ) => {
                if ma.is_some() != mb.is_some() {
                    return false;
                }
                stack.push(ReuseEquivTask::Expr(*ea, *eb, in_a, in_b));
            }
            _ => return false,
        }
        i += 1;
    }
    true
}

fn step_reuse_rel_equiv(
    graph: &PlanGraph,
    a: RelationId,
    b: RelationId,
    stack: &mut Vec<ReuseEquivTask>,
) -> bool {
    if a.0 == b.0 {
        return true;
    }
    let Some(ra) = graph.relation(a) else {
        return false;
    };
    let Some(rb) = graph.relation(b) else {
        return false;
    };
    if let Some(sa) = ra.kind.as_subquery_alias() {
        stack.push(ReuseEquivTask::Rel(sa.input, b));
        return true;
    }
    if let Some(sb) = rb.kind.as_subquery_alias() {
        stack.push(ReuseEquivTask::Rel(a, sb.input));
        return true;
    }
    match &ra.kind {
        RelationKind::Scan(sa) => {
            let Some(sb) = rb.kind.as_scan() else {
                return false;
            };
            let source_eq = match &sa.source {
                Deferred::Ready(xa) => match &sb.source {
                    Deferred::Ready(xb) => xa.0 == xb.0,
                    Deferred::Pending(_) => false,
                },
                Deferred::Pending(_) => false,
            };
            let snap_eq = match &sa.snapshot {
                Deferred::Ready(opt_a) => match &sb.snapshot {
                    Deferred::Ready(opt_b) => match opt_a {
                        Some(xa) => match opt_b {
                            Some(xb) => xa.0 == xb.0,
                            None => false,
                        },
                        None => opt_b.is_none(),
                    },
                    Deferred::Pending(_) => false,
                },
                Deferred::Pending(_) => false,
            };
            source_eq && snap_eq
        }
        RelationKind::Project(pa) => {
            let Some(pb) = rb.kind.as_project() else {
                return false;
            };
            stack.push(ReuseEquivTask::Rel(pa.input, pb.input));
            push_reuse_select_item_pairs(
                pa.items.as_slice(),
                pb.items.as_slice(),
                pa.input,
                pb.input,
                stack,
            )
        }
        RelationKind::Filter(fa) => {
            let Some(fb) = rb.kind.as_filter() else {
                return false;
            };
            stack.push(ReuseEquivTask::Rel(fa.input, fb.input));
            stack.push(ReuseEquivTask::Expr(
                fa.predicate,
                fb.predicate,
                fa.input,
                fb.input,
            ));
            true
        }
        RelationKind::Aggregate(aa) => {
            let Some(ab) = rb.kind.as_aggregate() else {
                return false;
            };
            if aa.with_grouping_expressions != ab.with_grouping_expressions
                || aa.having.is_some()
                || ab.having.is_some()
            {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(aa.input, ab.input));
            push_reuse_expr_pairs(
                aa.grouping.as_slice(),
                ab.grouping.as_slice(),
                aa.input,
                ab.input,
                stack,
            ) && push_reuse_expr_pairs(
                aa.aggregates.as_slice(),
                ab.aggregates.as_slice(),
                aa.input,
                ab.input,
                stack,
            )
        }
        RelationKind::Distinct(da) => {
            let Some(db) = rb.kind.as_distinct() else {
                return false;
            };
            stack.push(ReuseEquivTask::Rel(da.input, db.input));
            match (&da.on_expressions, &db.on_expressions) {
                (None, None) => true,
                (Some(ea), Some(eb)) => {
                    push_reuse_expr_pairs(ea.as_slice(), eb.as_slice(), da.input, db.input, stack)
                }
                _ => false,
            }
        }
        RelationKind::Limit(la) => {
            let RelationKind::Limit(lb) = &rb.kind else {
                return false;
            };
            if la.resolved_skip != lb.resolved_skip || la.resolved_fetch != lb.resolved_fetch {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(la.input, lb.input));
            true
        }
        RelationKind::Empty(ea) => {
            let Some(eb) = rb.kind.as_empty() else {
                return false;
            };
            ea.produce_one_row == eb.produce_one_row
        }
        RelationKind::SharedCteRef(ca) => {
            if let RelationKind::SharedCteRef(cb) = &rb.kind {
                ca.id == cb.id
            } else {
                false
            }
        }
        RelationKind::Range(ra) => {
            if let RelationKind::Range(rb) = &rb.kind {
                ra.start == rb.start
                    && ra.end == rb.end
                    && ra.step == rb.step
                    && ra.num_partitions == rb.num_partitions
            } else {
                false
            }
        }
        RelationKind::SeededRandom(sa) => {
            let RelationKind::SeededRandom(sb) = &rb.kind else {
                return false;
            };
            if sa.columns.len() != sb.columns.len() {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(sa.input, sb.input));
            let mut i = 0usize;
            while i < sa.columns.len() {
                stack.push(ReuseEquivTask::Expr(
                    sa.columns[i].expression,
                    sb.columns[i].expression,
                    sa.input,
                    sb.input,
                ));
                i += 1;
            }
            true
        }
        RelationKind::Sort(sa) => {
            let RelationKind::Sort(sb) = &rb.kind else {
                return false;
            };
            if sa.is_global != sb.is_global
                || sa.fetch != sb.fetch
                || sa.order.len() != sb.order.len()
            {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(sa.input, sb.input));
            push_reuse_sort_order_pairs(
                sa.order.as_slice(),
                sb.order.as_slice(),
                sa.input,
                sb.input,
                stack,
            )
        }
        RelationKind::Values(va) => {
            let RelationKind::Values(vb) = &rb.kind else {
                return false;
            };
            if va.rows.len() != vb.rows.len() {
                return false;
            }
            let mut r = 0usize;
            while r < va.rows.len() {
                if !push_reuse_expr_pairs(va.rows[r].as_slice(), vb.rows[r].as_slice(), a, b, stack)
                {
                    return false;
                }
                r += 1;
            }
            true
        }
        RelationKind::MonotonicId(ma) => {
            let RelationKind::MonotonicId(mb) = &rb.kind else {
                return false;
            };
            stack.push(ReuseEquivTask::Rel(ma.input, mb.input));
            true
        }
        RelationKind::SparkPartitionId(pa) => {
            let RelationKind::SparkPartitionId(pb) = &rb.kind else {
                return false;
            };
            stack.push(ReuseEquivTask::Rel(pa.input, pb.input));
            true
        }
        RelationKind::SetOperation(sa) => {
            let RelationKind::SetOperation(sb) = &rb.kind else {
                return false;
            };
            if !set_op_kind_eq(sa.kind, sb.kind)
                || sa.is_all != sb.is_all
                || sa.by_name != sb.by_name
                || sa.allow_missing_columns != sb.allow_missing_columns
            {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(sa.left, sb.left));
            stack.push(ReuseEquivTask::Rel(sa.right, sb.right));
            true
        }
        RelationKind::Window(wa) => {
            let RelationKind::Window(wb) = &rb.kind else {
                return false;
            };
            if wa.items.len() != wb.items.len() {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(wa.input, wb.input));
            let mut i = 0usize;
            while i < wa.items.len() {
                stack.push(ReuseEquivTask::Expr(
                    wa.items[i].expression,
                    wb.items[i].expression,
                    wa.input,
                    wb.input,
                ));
                i += 1;
            }
            true
        }
        RelationKind::Join(ja) => {
            let RelationKind::Join(jb) = &rb.kind else {
                return false;
            };
            if !join_kind_eq(ja.kind, jb.kind)
                || ja.join_data_type.is_some()
                || jb.join_data_type.is_some()
            {
                return false;
            }
            let (Deferred::Ready(ca), Deferred::Ready(cb)) = (&ja.condition, &jb.condition) else {
                return false;
            };
            if ca.null_aware != cb.null_aware || ca.equi_keys.len() != cb.equi_keys.len() {
                return false;
            }
            if ca.filter.is_some() || cb.filter.is_some() {
                return false;
            }
            stack.push(ReuseEquivTask::Rel(ja.left, jb.left));
            stack.push(ReuseEquivTask::Rel(ja.right, jb.right));
            let mut i = 0usize;
            while i < ca.equi_keys.len() {
                stack.push(ReuseEquivTask::Expr(
                    ca.equi_keys[i].left,
                    cb.equi_keys[i].left,
                    ja.left,
                    jb.left,
                ));
                stack.push(ReuseEquivTask::Expr(
                    ca.equi_keys[i].right,
                    cb.equi_keys[i].right,
                    ja.right,
                    jb.right,
                ));
                i += 1;
            }
            true
        }
        _ => false,
    }
}

fn set_op_kind_eq(a: SetOpKind, b: SetOpKind) -> bool {
    match a {
        SetOpKind::Union => matches!(b, SetOpKind::Union),
        SetOpKind::Intersect => matches!(b, SetOpKind::Intersect),
        SetOpKind::Except => matches!(b, SetOpKind::Except),
    }
}

fn join_kind_eq(a: JoinKind, b: JoinKind) -> bool {
    match a {
        JoinKind::Inner => matches!(b, JoinKind::Inner),
        JoinKind::LeftOuter => matches!(b, JoinKind::LeftOuter),
        JoinKind::RightOuter => matches!(b, JoinKind::RightOuter),
        JoinKind::FullOuter => matches!(b, JoinKind::FullOuter),
        JoinKind::LeftSemi => matches!(b, JoinKind::LeftSemi),
        JoinKind::LeftAnti => matches!(b, JoinKind::LeftAnti),
        JoinKind::RightSemi => matches!(b, JoinKind::RightSemi),
        JoinKind::RightAnti => matches!(b, JoinKind::RightAnti),
        JoinKind::LeftMark => matches!(b, JoinKind::LeftMark),
        JoinKind::RightMark => matches!(b, JoinKind::RightMark),
        JoinKind::Cross => matches!(b, JoinKind::Cross),
    }
}

fn push_reuse_sort_order_pairs(
    a: &[SortOrderExpression],
    b: &[SortOrderExpression],
    in_a: RelationId,
    in_b: RelationId,
    stack: &mut Vec<ReuseEquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        if a[i].ascending != b[i].ascending || a[i].nulls_first != b[i].nulls_first {
            return false;
        }
        stack.push(ReuseEquivTask::Expr(
            a[i].expression,
            b[i].expression,
            in_a,
            in_b,
        ));
        i += 1;
    }
    true
}

fn step_reuse_expr_equiv(
    graph: &PlanGraph,
    a_id: ExpressionId,
    b_id: ExpressionId,
    in_a: RelationId,
    in_b: RelationId,
    stack: &mut Vec<ReuseEquivTask>,
) -> bool {
    let a = strip_alias_expr(graph, a_id);
    let b = strip_alias_expr(graph, b_id);
    let Some(ea) = graph.expression(a) else {
        return false;
    };
    let Some(eb) = graph.expression(b) else {
        return false;
    };
    match &ea.kind {
        ExpressionKind::Literal(la) => {
            let Some(lb) = eb.kind.as_literal() else {
                return false;
            };
            la.data_type == lb.data_type && literal_values_equal(graph, la.value, lb.value)
        }
        ExpressionKind::Column(ColumnReference::Resolved(aa)) => {
            let Some(ColumnReference::Resolved(ab)) = eb.kind.as_column() else {
                return false;
            };
            let Some(ia) = attr_index_in_relation(graph, in_a, *aa) else {
                return false;
            };
            let Some(ib) = attr_index_in_relation(graph, in_b, *ab) else {
                return false;
            };
            if ia != ib {
                return false;
            }
            match (&ea.field, &eb.field) {
                (Deferred::Ready(fa), Deferred::Ready(fb)) => fa.data_type == fb.data_type,
                _ => false,
            }
        }
        ExpressionKind::Unary {
            operator: oa,
            expression: xa,
        } => {
            let Some((ob, xb)) = eb.kind.as_unary() else {
                return false;
            };
            if *oa == ob {
                stack.push(ReuseEquivTask::Expr(*xa, xb, in_a, in_b));
                true
            } else {
                false
            }
        }
        ExpressionKind::Binary {
            operator: oa,
            left: la,
            right: ra,
        } => {
            let Some((ob, lb, rb)) = eb.kind.as_binary() else {
                return false;
            };
            if *oa == ob {
                stack.push(ReuseEquivTask::Expr(*la, lb, in_a, in_b));
                stack.push(ReuseEquivTask::Expr(*ra, rb, in_a, in_b));
                true
            } else {
                false
            }
        }
        ExpressionKind::Cast(ca) => {
            let Some(cb) = eb.kind.as_cast() else {
                return false;
            };
            if ca.target_type == cb.target_type && ca.is_try == cb.is_try {
                stack.push(ReuseEquivTask::Expr(
                    ca.expression,
                    cb.expression,
                    in_a,
                    in_b,
                ));
                true
            } else {
                false
            }
        }
        ExpressionKind::FunctionCall(fa) => {
            let ExpressionKind::FunctionCall(fb) = &eb.kind else {
                return false;
            };
            let (Deferred::Ready(fn_a), Deferred::Ready(fn_b)) = (&fa.function, &fb.function)
            else {
                return false;
            };
            if !functions_share_equiv(graph, *fn_a, *fn_b)
                || fa.is_distinct != fb.is_distinct
                || fa.ignore_nulls != fb.ignore_nulls
                || fa.filter.is_some()
                || fb.filter.is_some()
                || !fa.order_by.is_empty()
                || !fb.order_by.is_empty()
            {
                return false;
            }
            push_reuse_call_arg_pairs(
                fa.arguments.as_slice(),
                fb.arguments.as_slice(),
                in_a,
                in_b,
                stack,
            )
        }
        _ => false,
    }
}

fn relations_scalar_reuse_equiv(graph: &PlanGraph, a: RelationId, b: RelationId) -> bool {
    let mut stack = vec![ReuseEquivTask::Rel(a, b)];
    let mut fuel = graph.relations().len() + graph.expressions().len() + 64;
    while let Some(task) = stack.pop() {
        if fuel == 0 {
            return false;
        }
        fuel -= 1;
        let ok = match task {
            ReuseEquivTask::Rel(ra, rb) => step_reuse_rel_equiv(graph, ra, rb, &mut stack),
            ReuseEquivTask::Expr(ea, eb, in_a, in_b) => {
                step_reuse_expr_equiv(graph, ea, eb, in_a, in_b, &mut stack)
            }
        };
        if !ok {
            return false;
        }
    }
    true
}

fn find_reused_uncorrelated_scalar(
    graph: &PlanGraph,
    cache: &[(RelationId, ExpressionId, bool)],
    subquery: RelationId,
    orig_nullable: bool,
) -> Option<ExpressionId> {
    let mut i = 0usize;
    while i < cache.len() {
        let (prev_sub, prev_expr, prev_nullable) = cache[i];
        if prev_nullable == orig_nullable && relations_scalar_reuse_equiv(graph, prev_sub, subquery)
        {
            return Some(prev_expr);
        }
        i += 1;
    }
    None
}

pub(crate) fn is_guaranteed_at_most_one_row(
    graph: &PlanGraph,
    id: RelationId,
    fuel: usize,
) -> bool {
    if fuel == 0 {
        return false;
    }
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Empty(_) => true,
        RelationKind::Values(v) => v.rows.len() <= 1,
        RelationKind::Limit(lim) => match lim.resolved_fetch {
            Some(f) if f <= 1 => true,
            _ => is_guaranteed_at_most_one_row(graph, lim.input, fuel - 1),
        },
        RelationKind::Sort(sort) => match sort.fetch {
            Some(f) if f <= 1 => true,
            _ => is_guaranteed_at_most_one_row(graph, sort.input, fuel - 1),
        },
        RelationKind::Aggregate(agg) => agg.grouping.is_empty(),
        RelationKind::Project(p) => is_guaranteed_at_most_one_row(graph, p.input, fuel - 1),
        RelationKind::Filter(f) => is_guaranteed_at_most_one_row(graph, f.input, fuel - 1),
        RelationKind::SubqueryAlias(s) => is_guaranteed_at_most_one_row(graph, s.input, fuel - 1),
        RelationKind::Cooperative(c) => is_guaranteed_at_most_one_row(graph, c.input, fuel - 1),
        _ => false,
    }
}

fn is_resolved_attr_expr(graph: &PlanGraph, expr_id: ExpressionId, target: AttributeId) -> bool {
    match graph.expression(expr_id) {
        Some(expr) => match &expr.kind {
            ExpressionKind::Column(ColumnReference::Resolved(a)) => a.0 == target.0,
            _ => false,
        },
        None => false,
    }
}

fn equi_keys_contain_right_attr_at(
    graph: &PlanGraph,
    equi_keys: &[JoinKeyPair],
    group_attr: AttributeId,
    idx: usize,
) -> bool {
    if idx >= equi_keys.len() {
        false
    } else if is_resolved_attr_expr(graph, equi_keys[idx].right, group_attr) {
        true
    } else {
        equi_keys_contain_right_attr_at(graph, equi_keys, group_attr, idx + 1)
    }
}

fn equi_keys_contain_right_attr(
    graph: &PlanGraph,
    equi_keys: &[JoinKeyPair],
    group_attr: AttributeId,
) -> bool {
    equi_keys_contain_right_attr_at(graph, equi_keys, group_attr, 0)
}

fn equi_keys_cover_group_attrs(
    graph: &PlanGraph,
    attrs: &[Attribute],
    group_count: usize,
    equi_keys: &[JoinKeyPair],
) -> bool {
    let mut all_covered = true;
    let mut idx = 0usize;
    while idx < group_count {
        if !equi_keys_contain_right_attr(graph, equi_keys, attrs[idx].id) {
            all_covered = false;
        }
        idx += 1;
    }
    all_covered
}

fn is_single_row_per_equi_keys(
    graph: &PlanGraph,
    id: RelationId,
    equi_keys: &[JoinKeyPair],
    fuel: usize,
) -> bool {
    if fuel == 0 {
        return false;
    }
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Aggregate(agg) => {
            if agg.grouping.is_empty() {
                return true;
            }
            if has_grouping_set_expr(graph, agg.grouping.as_slice()) {
                return false;
            }
            let Some(agg_schema) = graph.relation_schema(id) else {
                return false;
            };
            let group_count = agg.grouping.len();
            if agg_schema.attributes.len() < group_count {
                return false;
            }
            equi_keys_cover_group_attrs(
                graph,
                agg_schema.attributes.as_slice(),
                group_count,
                equi_keys,
            )
        }
        RelationKind::Project(p) => {
            is_single_row_per_equi_keys(graph, p.input, equi_keys, fuel - 1)
        }
        RelationKind::Filter(f) => is_single_row_per_equi_keys(graph, f.input, equi_keys, fuel - 1),
        RelationKind::SubqueryAlias(s) => {
            is_single_row_per_equi_keys(graph, s.input, equi_keys, fuel - 1)
        }
        RelationKind::Cooperative(c) => {
            is_single_row_per_equi_keys(graph, c.input, equi_keys, fuel - 1)
        }
        _ => false,
    }
}

fn build_raise_more_than_one_row_expr(
    graph: &mut PlanGraph,
    target_type: DataTypeId,
    target_name: SymbolId,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<ExpressionId> {
    let origin = ctx.origin;
    let utf8_dt = graph.add_data_type(DataType::Utf8)?;
    let msg_sym =
        graph.intern_symbol("more than one row returned by a subquery used as an expression")?;
    let msg_val = graph.add_value(Value::Utf8(msg_sym))?;
    let msg_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: utf8_dt,
            value: Some(msg_val),
        }),
        field: Deferred::Ready(Field::new(msg_sym, utf8_dt, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let err_name = graph.intern_symbol("raise_error")?;
    let (raise_call, _, _) = add_prepared_system_call(
        graph,
        ctx,
        SubqueryPreparedCallKind::RaiseError,
        vec![CallArgument {
            name: None,
            expression: msg_lit,
        }],
        err_name,
        &DataType::Null,
        true,
    )?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: raise_call,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field::new(target_name, target_type, true)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: false,
            fallible: true,
            constant: false,
        }),
        origin,
    })
}

fn build_uncorrelated_single_row_guard(
    graph: &mut PlanGraph,
    clean_sub: RelationId,
    sub_schema: &RelationSchema,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<RelationId> {
    let origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let limited = graph.add_relation_detached(Relation {
        kind: RelationKind::Limit(Limit {
            input: clean_sub,
            skip: None,
            fetch: None,
            resolved_skip: None,
            resolved_fetch: Some(2),
        }),
        schema: Deferred::Ready(sub_schema.clone()),
        origin,
    })?;
    let (win_rel, rn_attr) =
        build_row_number_window_relation(graph, limited, sub_schema, Vec::new(), &[], ctx)?;
    let win_schema = graph.require_relation_schema(win_rel, origin)?.clone();
    let rn_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(rn_attr.id)),
        field: Deferred::Ready(rn_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let one_sym = graph.intern_symbol("1")?;
    let one_val = graph.add_value(Value::Int32(1))?;
    let one_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: rn_attr.field.data_type,
            value: Some(one_val),
        }),
        field: Deferred::Ready(Field::new(one_sym, rn_attr.field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let gt_sym = graph.intern_symbol("gt")?;
    let gt_one = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: rn_col,
            right: one_lit,
        },
        field: Deferred::Ready(Field::new(gt_sym, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let guard_sym = graph.intern_symbol("__sail_single_row_guard")?;
    let raise_bool = build_raise_more_than_one_row_expr(graph, boolean_type, guard_sym, ctx)?;
    let true_sym = graph.intern_symbol("true")?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(true_sym, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let pred = graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(gt_one, raise_bool)],
            else_expression: Some(true_lit),
        }),
        field: Deferred::Ready(Field::new(guard_sym, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: false,
            fallible: true,
            constant: false,
        }),
        origin,
    })?;
    let filtered = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: win_rel,
            predicate: pred,
        }),
        schema: Deferred::Ready(win_schema),
        origin,
    })?;
    let mut items = Vec::with_capacity(sub_schema.attributes.len());
    let mut i = 0usize;
    while i < sub_schema.attributes.len() {
        let attr = &sub_schema.attributes[i];
        let col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col,
            alias: Some(attr.field.name),
            metadata: None,
        });
        i += 1;
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: filtered,
            items,
        }),
        schema: Deferred::Ready(sub_schema.clone()),
        origin,
    })
}

pub(crate) fn wrap_correlated_single_row_guard_expr(
    graph: &mut PlanGraph,
    col_expr: ExpressionId,
    col_field: &Field,
    rn_attr: &Attribute,
    ctx: SubqueryRewriteContext<'_>,
) -> PlanResult<ExpressionId> {
    let origin = ctx.origin;
    let boolean_type = ctx.boolean_type;
    let mut rn_field = rn_attr.field.clone();
    rn_field.nullable = true;
    let rn_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(rn_attr.id)),
        field: Deferred::Ready(rn_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let one_sym = graph.intern_symbol("1")?;
    let one_val = graph.add_value(Value::Int32(1))?;
    let one_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: rn_attr.field.data_type,
            value: Some(one_val),
        }),
        field: Deferred::Ready(Field::new(one_sym, rn_attr.field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let gt_sym = graph.intern_symbol("gt")?;
    let gt_one = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: rn_col,
            right: one_lit,
        },
        field: Deferred::Ready(Field::new(gt_sym, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let raise_val =
        build_raise_more_than_one_row_expr(graph, col_field.data_type, col_field.name, ctx)?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(gt_one, raise_val)],
            else_expression: Some(col_expr),
        }),
        field: Deferred::Ready(col_field.clone()),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: false,
            fallible: true,
            constant: false,
        }),
        origin,
    })
}
