// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_aggregate_distinct.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/single_distinct_to_groupby.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_group_by_constant.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, Attribute, CallArgument, CastExpression, CastNaming, DataType,
    DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field,
    Origin, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, SelectItem,
    expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    RelationRewriter, is_pure_total_expression, require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_is_volatile, find_function_primitive_name, make_resolved_column, remap_relation_children,
};

/// Eliminates redundant `DISTINCT` on `MIN`/`MAX` aggregates, rewrites single-expression
/// `AGG(DISTINCT x)` into two-level `GROUP BY`, removes constant expressions from `GROUP BY`,
/// and widens `Binary` grouping keys to `LargeBinary` (`RewriteBinaryGrouping`).
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct OptimizeAggregates;

impl OptimizeAggregates {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let enable_single_distinct = graph.context().planning.enable_single_distinct_to_group_by;
        let mut rewriter = OptimizeAggregatesRewriter {
            enable_single_distinct,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for OptimizeAggregates {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

/// Widens `DataType::Binary` grouping keys to `DataType::LargeBinary` to prevent i32-offset
/// buffer overflow during hash grouping, casting outputs back to `DataType::Binary`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct RewriteBinaryGrouping;

impl RewriteBinaryGrouping {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = RewriteBinaryGroupingRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for RewriteBinaryGrouping {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct OptimizeAggregatesRewriter {
    enable_single_distinct: bool,
    changed: bool,
}

impl RelationRewriter for OptimizeAggregatesRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Aggregate(mut agg) => {
                agg.input = require_mapped_relation(mapped, agg.input, origin)?;
                let Deferred::Ready(out_schema) = relation.schema else {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(agg),
                        schema: Deferred::pending(),
                        origin,
                    });
                };

                // 1. EliminateAggregateDistinct: MIN/MAX(DISTINCT x) == MIN/MAX(x).
                let (new_aggs, distinct_changed) =
                    eliminate_extrema_distinct(graph, agg.aggregates.as_slice())?;
                if distinct_changed {
                    agg.aggregates = new_aggs;
                    self.changed = true;
                }

                // 2. EliminateGroupByConstant: drop pure constant grouping keys when safe.
                let has_grouping_set = agg_has_grouping_sets(graph, agg.grouping.as_slice());
                if !has_grouping_set
                    && !agg.grouping.is_empty()
                    && let Some(rewritten) =
                        try_eliminate_group_by_constants(graph, &agg, &out_schema, origin)?
                {
                    self.changed = true;
                    return Ok(rewritten);
                }

                // 3. SingleDistinctToGroupBy: rewrite single distinct arg into 2-level group by.
                if self.enable_single_distinct
                    && !has_grouping_set
                    && let Some(rewritten) =
                        try_single_distinct_to_group_by(graph, &agg, &out_schema, origin)?
                {
                    self.changed = true;
                    return Ok(rewritten);
                }

                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(agg),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn agg_has_grouping_sets(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < grouping.len() {
        if let Some(expr) = graph.expression(grouping[i])
            && matches!(expr.kind, ExpressionKind::GroupingSet(_))
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn is_extrema_primitive(prim: &str) -> bool {
    matches!(prim, "min" | "max" | "spark.agg.min" | "spark.agg.max")
}

fn is_single_distinct_agg_primitive(prim: &str) -> bool {
    matches!(
        prim,
        "count"
            | "sum"
            | "avg"
            | "mean"
            | "min"
            | "max"
            | "spark.agg.count"
            | "spark.agg.sum"
            | "spark.agg.avg"
            | "spark.agg.mean"
            | "spark.agg.min"
            | "spark.agg.max"
    )
}

fn eliminate_extrema_distinct(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
) -> PlanResult<(Vec<ExpressionId>, bool)> {
    let mut out = Vec::with_capacity(aggregates.len());
    let mut changed = false;
    let mut i = 0usize;
    while i < aggregates.len() {
        let expr_id = aggregates[i];
        let mut replaced = expr_id;
        if let Some(expr) = graph.expression(expr_id).cloned()
            && let ExpressionKind::FunctionCall(mut call) = expr.kind
            && call.is_distinct
            && let Some(prim) = find_function_primitive_name(graph, expr_id)
            && is_extrema_primitive(prim)
        {
            call.is_distinct = false;
            replaced = graph.add_expression(Expression {
                kind: ExpressionKind::FunctionCall(call),
                field: expr.field,
                properties: expr.properties,
                origin: expr.origin,
            })?;
            changed = true;
        }
        out.push(replaced);
        i += 1;
    }
    Ok((out, changed))
}

fn is_constant_group_key(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    match expr.properties {
        Deferred::Ready(props) => props.constant && !props.volatile && !props.fallible,
        Deferred::Pending(_) => false,
    }
}

fn constant_group_keys_match_schema(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    out_schema: &RelationSchema,
) -> bool {
    let mut ok = true;
    let mut idx = 0usize;
    while ok && idx < grouping.len() {
        let g = grouping[idx];
        if is_constant_group_key(graph, g) {
            let out_attr = &out_schema.attributes[idx];
            match graph.expression_field(g) {
                Some(g_field)
                    if g_field.data_type == out_attr.field.data_type
                        && g_field.nullable == out_attr.field.nullable => {}
                _ => ok = false,
            }
        }
        idx += 1;
    }
    ok
}

fn build_const_group_key_items(
    graph: &mut PlanGraph,
    grouping: &[ExpressionId],
    inner_schema: &RelationSchema,
    out_len: usize,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, usize)> {
    let mut proj_items = Vec::with_capacity(out_len);
    let mut kept_cursor = 0usize;
    let mut idx = 0usize;
    while idx < grouping.len() {
        let g = grouping[idx];
        if is_constant_group_key(graph, g) {
            proj_items.push(SelectItem::Expression {
                expression: g,
                alias: None,
                metadata: None,
            });
        } else {
            let col = make_resolved_column(graph, &inner_schema.attributes[kept_cursor], origin)?;
            proj_items.push(SelectItem::Expression {
                expression: col,
                alias: None,
                metadata: None,
            });
            kept_cursor += 1;
        }
        idx += 1;
    }
    Ok((proj_items, kept_cursor))
}

fn append_const_group_agg_items(
    graph: &mut PlanGraph,
    agg_count: usize,
    inner_schema: &RelationSchema,
    kept_cursor: usize,
    proj_items: &mut Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<()> {
    let mut agg_i = 0usize;
    while agg_i < agg_count {
        let col =
            make_resolved_column(graph, &inner_schema.attributes[kept_cursor + agg_i], origin)?;
        proj_items.push(SelectItem::Expression {
            expression: col,
            alias: None,
            metadata: None,
        });
        agg_i += 1;
    }
    Ok(())
}

fn build_const_group_projection_items(
    graph: &mut PlanGraph,
    agg: &Aggregate,
    inner_schema: &RelationSchema,
    out_len: usize,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let (mut proj_items, kept_cursor) = build_const_group_key_items(
        graph,
        agg.grouping.as_slice(),
        inner_schema,
        out_len,
        origin,
    )?;
    append_const_group_agg_items(
        graph,
        agg.aggregates.len(),
        inner_schema,
        kept_cursor,
        &mut proj_items,
        origin,
    )?;
    Ok(proj_items)
}

fn try_eliminate_group_by_constants(
    graph: &mut PlanGraph,
    agg: &Aggregate,
    out_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    // Only eliminate constants when at least one non-constant grouping key remains.
    // Dropping ALL grouping keys would change empty-input behavior (0 rows vs 1 row for global agg).
    let mut kept_grouping: Vec<ExpressionId> = Vec::new();
    let mut const_count = 0usize;
    let mut i = 0usize;
    while i < agg.grouping.len() {
        let g = agg.grouping[i];
        if is_constant_group_key(graph, g) {
            const_count += 1;
        } else {
            kept_grouping.push(g);
        }
        i += 1;
    }
    if const_count == 0 || kept_grouping.is_empty() {
        return Ok(None);
    }

    if !agg.with_grouping_expressions {
        let rebuilt = graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input: agg.input,
                grouping: kept_grouping,
                aggregates: agg.aggregates.clone(),
                aggregate_aliases: agg.aggregate_aliases.clone(),
                having: agg.having,
                with_grouping_expressions: false,
                mode: agg.mode,
                limit: agg.limit,
                slot_mapping: None,
            }),
            schema: Deferred::Ready(out_schema.clone()),
            origin,
        })?;
        return Ok(Some(rebuilt));
    }

    if out_schema.attributes.len() != agg.grouping.len() + agg.aggregates.len()
        || !constant_group_keys_match_schema(graph, agg.grouping.as_slice(), out_schema)
    {
        return Ok(None);
    }

    let mut inner_attrs: Vec<Attribute> = Vec::new();
    let mut g_idx = 0usize;
    while g_idx < agg.grouping.len() {
        if !is_constant_group_key(graph, agg.grouping[g_idx]) {
            inner_attrs.push(out_schema.attributes[g_idx].clone());
        }
        g_idx += 1;
    }
    let mut a_idx = 0usize;
    while a_idx < agg.aggregates.len() {
        inner_attrs.push(out_schema.attributes[agg.grouping.len() + a_idx].clone());
        a_idx += 1;
    }
    let inner_schema = RelationSchema::new(inner_attrs);
    let inner_agg = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: agg.input,
            grouping: kept_grouping,
            aggregates: agg.aggregates.clone(),
            aggregate_aliases: agg.aggregate_aliases.clone(),
            having: agg.having,
            with_grouping_expressions: true,
            mode: agg.mode,
            limit: agg.limit,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(inner_schema.clone()),
        origin,
    })?;

    let proj_items = build_const_group_projection_items(
        graph,
        agg,
        &inner_schema,
        out_schema.attributes.len(),
        origin,
    )?;

    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: inner_agg,
            items: proj_items,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    Ok(Some(proj))
}

fn data_type_contains_float(graph: &PlanGraph, type_id: DataTypeId) -> bool {
    let mut stack = vec![type_id];
    let mut steps = 0usize;
    let limit = graph
        .data_types()
        .len()
        .saturating_mul(2)
        .saturating_add(16);
    let mut found = false;
    while !found && !stack.is_empty() && steps < limit {
        steps += 1;
        if let Some(id) = stack.pop()
            && let Some(dt) = graph.data_type(id)
        {
            match dt {
                DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                    found = true;
                }
                DataType::List { item }
                | DataType::LargeList { item }
                | DataType::FixedSizeList { item, .. } => {
                    stack.push(item.data_type);
                }
                DataType::Map { key, value, .. } => {
                    stack.push(key.data_type);
                    stack.push(value.data_type);
                }
                DataType::Struct { fields } => {
                    let mut i = 0usize;
                    while i < fields.len() {
                        stack.push(fields[i].data_type);
                        i += 1;
                    }
                }
                _ => {}
            }
        }
    }
    found
}

fn check_single_distinct_call(graph: &PlanGraph, expr_id: ExpressionId) -> Option<ExpressionId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    if !call.is_distinct
        || call.filter.is_some()
        || !call.order_by.is_empty()
        || call.ignore_nulls.is_some()
        || call.arguments.len() != 1
    {
        return None;
    }
    let arg = call.arguments[0].expression;
    if !is_pure_total_expression(graph, arg) || expr_is_volatile(graph, arg) {
        return None;
    }
    if let Some(arg_field) = graph.expression_field(arg)
        && data_type_contains_float(graph, arg_field.data_type)
    {
        return None;
    }
    let prim = find_function_primitive_name(graph, expr_id)?;
    if !is_single_distinct_agg_primitive(prim) {
        return None;
    }
    Some(arg)
}

fn find_common_distinct_arg(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
) -> Option<ExpressionId> {
    let mut distinct_arg: Option<ExpressionId> = None;
    let mut ok = !aggregates.is_empty();
    let mut i = 0usize;
    while ok && i < aggregates.len() {
        if let Some(arg) = check_single_distinct_call(graph, aggregates[i]) {
            match distinct_arg {
                None => distinct_arg = Some(arg),
                Some(prev) => {
                    if !expressions_equal_bound(graph, prev, arg) {
                        ok = false;
                    }
                }
            }
        } else {
            ok = false;
        }
        i += 1;
    }
    if ok { distinct_arg } else { None }
}

fn collect_grouping_fields(graph: &PlanGraph, grouping: &[ExpressionId]) -> Option<Vec<Field>> {
    let mut fields: Vec<Field> = Vec::with_capacity(grouping.len());
    let mut ok = true;
    let mut g = 0usize;
    while ok && g < grouping.len() {
        match graph.expression_field(grouping[g]).cloned() {
            Some(gf) => fields.push(gf),
            None => ok = false,
        }
        g += 1;
    }
    if ok { Some(fields) } else { None }
}

fn build_outer_distinct_aggs(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
    distinct_col_attr: &Attribute,
) -> PlanResult<Vec<ExpressionId>> {
    let mut outer_aggs = Vec::with_capacity(aggregates.len());
    let mut a = 0usize;
    while a < aggregates.len() {
        let expr_id = aggregates[a];
        if let Some(expr) = graph.expression(expr_id).cloned()
            && let ExpressionKind::FunctionCall(mut call) = expr.kind
            && !call.arguments.is_empty()
        {
            let col_expr = make_resolved_column(graph, distinct_col_attr, expr.origin)?;
            call.is_distinct = false;
            call.arguments = vec![CallArgument {
                name: call.arguments[0].name,
                expression: col_expr,
            }];
            let new_call = graph.add_expression(Expression {
                kind: ExpressionKind::FunctionCall(call),
                field: expr.field,
                properties: expr.properties,
                origin: expr.origin,
            })?;
            outer_aggs.push(new_call);
        }
        a += 1;
    }
    Ok(outer_aggs)
}

fn build_outer_grouping_cols(
    graph: &mut PlanGraph,
    inner_attrs: &[Attribute],
    count: usize,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut outer_grouping = Vec::with_capacity(count);
    let mut k = 0usize;
    while k < count {
        outer_grouping.push(make_resolved_column(graph, &inner_attrs[k], origin)?);
        k += 1;
    }
    Ok(outer_grouping)
}

fn try_single_distinct_to_group_by(
    graph: &mut PlanGraph,
    agg: &Aggregate,
    out_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    if agg.aggregates.is_empty() || agg.limit.is_some() {
        return Ok(None);
    }
    let Some(distinct_expr) = find_common_distinct_arg(graph, agg.aggregates.as_slice()) else {
        return Ok(None);
    };
    let Some(distinct_field) = graph.expression_field(distinct_expr).cloned() else {
        return Ok(None);
    };
    let Some(mut inner_fields) = collect_grouping_fields(graph, agg.grouping.as_slice()) else {
        return Ok(None);
    };
    let mut inner_grouping = agg.grouping.clone();
    inner_grouping.push(distinct_expr);
    inner_fields.push(distinct_field);

    let inner_attrs = graph.allocate_attributes(inner_fields.as_slice())?;
    let inner_schema = RelationSchema::new(inner_attrs.clone());
    let inner_agg_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: agg.input,
            grouping: inner_grouping,
            aggregates: Vec::new(),
            aggregate_aliases: Vec::new(),
            having: None,
            with_grouping_expressions: true,
            mode: AggregateMode::Single,
            limit: None,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(inner_schema),
        origin,
    })?;

    let outer_grouping =
        build_outer_grouping_cols(graph, inner_attrs.as_slice(), agg.grouping.len(), origin)?;
    let distinct_col_attr = &inner_attrs[agg.grouping.len()];
    let outer_aggs =
        build_outer_distinct_aggs(graph, agg.aggregates.as_slice(), distinct_col_attr)?;
    if outer_aggs.len() != agg.aggregates.len() {
        return Ok(None);
    }

    let outer_agg_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: inner_agg_id,
            grouping: outer_grouping,
            aggregates: outer_aggs,
            aggregate_aliases: agg.aggregate_aliases.clone(),
            having: None,
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: agg.mode,
            limit: agg.limit,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    Ok(Some(outer_agg_id))
}

struct RewriteBinaryGroupingRewriter {
    changed: bool,
}

impl RelationRewriter for RewriteBinaryGroupingRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Aggregate(agg) => {
                let input = require_mapped_relation(mapped, agg.input, origin)?;
                self.rewrite_binary_aggregate(graph, input, agg, relation.schema, origin)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

impl RewriteBinaryGroupingRewriter {
    fn rewrite_binary_aggregate(
        &mut self,
        graph: &mut PlanGraph,
        input: RelationId,
        agg: Aggregate,
        schema: Deferred<RelationSchema>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let Deferred::Ready(out_schema) = schema.clone() else {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(Aggregate {
                    input,
                    grouping: agg.grouping,
                    aggregates: agg.aggregates,
                    aggregate_aliases: agg.aggregate_aliases,
                    having: agg.having,
                    with_grouping_expressions: agg.with_grouping_expressions,
                    mode: agg.mode,
                    limit: agg.limit,
                    slot_mapping: None,
                }),
                schema,
                origin,
            });
        };

        if agg_has_grouping_sets(graph, agg.grouping.as_slice())
            || !grouping_has_binary(graph, agg.grouping.as_slice())
        {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(Aggregate {
                    input,
                    grouping: agg.grouping,
                    aggregates: agg.aggregates,
                    aggregate_aliases: agg.aggregate_aliases,
                    having: agg.having,
                    with_grouping_expressions: agg.with_grouping_expressions,
                    mode: agg.mode,
                    limit: agg.limit,
                    slot_mapping: None,
                }),
                schema: Deferred::Ready(out_schema),
                origin,
            });
        }

        let large_binary_type = graph.add_data_type(DataType::LargeBinary)?;
        let new_grouping =
            cast_binary_grouping(graph, agg.grouping.as_slice(), large_binary_type, origin)?;

        if !agg.with_grouping_expressions {
            self.changed = true;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(Aggregate {
                    input,
                    grouping: new_grouping,
                    aggregates: agg.aggregates,
                    aggregate_aliases: agg.aggregate_aliases,
                    having: agg.having,
                    with_grouping_expressions: false,
                    mode: agg.mode,
                    limit: agg.limit,
                    slot_mapping: None,
                }),
                schema: Deferred::Ready(out_schema),
                origin,
            });
        }

        let group_out_count = out_schema
            .attributes
            .len()
            .saturating_sub(agg.aggregates.len());
        let inner_fields =
            widen_binary_group_fields(graph, &out_schema, group_out_count, large_binary_type);
        let inner_attrs = graph.allocate_attributes(inner_fields.as_slice())?;
        let inner_schema = RelationSchema::new(inner_attrs.clone());
        let inner_agg = graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input,
                grouping: new_grouping,
                aggregates: agg.aggregates,
                aggregate_aliases: agg.aggregate_aliases,
                having: agg.having,
                with_grouping_expressions: true,
                mode: agg.mode,
                limit: agg.limit,
                slot_mapping: None,
            }),
            schema: Deferred::Ready(inner_schema),
            origin,
        })?;

        let proj_items = build_binary_cast_back_items(
            graph,
            &out_schema,
            inner_attrs.as_slice(),
            group_out_count,
            origin,
        )?;
        self.changed = true;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: inner_agg,
                items: proj_items,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
    }
}

fn grouping_has_binary(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while !found && i < grouping.len() {
        if is_binary_expr(graph, grouping[i]) {
            found = true;
        }
        i += 1;
    }
    found
}

fn expr_properties_or_pure(graph: &PlanGraph, id: ExpressionId) -> Deferred<ExpressionProperties> {
    let Some(e) = graph.expression(id) else {
        return Deferred::Ready(ExpressionProperties::pure_total());
    };
    e.properties
}

fn cast_binary_grouping(
    graph: &mut PlanGraph,
    grouping: &[ExpressionId],
    large_binary_type: sail_plan_core::graph::DataTypeId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut new_grouping = Vec::with_capacity(grouping.len());
    let mut g = 0usize;
    while g < grouping.len() {
        let ge = grouping[g];
        let mut pushed = ge;
        if is_binary_expr(graph, ge)
            && let Some(field) = graph.expression_field(ge).cloned()
        {
            let props = expr_properties_or_pure(graph, ge);
            pushed = graph.add_expression(Expression {
                kind: ExpressionKind::Cast(CastExpression {
                    expression: ge,
                    target_type: large_binary_type,
                    naming: CastNaming::Cast,
                    is_try: false,
                }),
                field: Deferred::Ready(Field {
                    name: field.name,
                    data_type: large_binary_type,
                    nullable: field.nullable,
                    metadata: field.metadata,
                }),
                properties: props,
                origin,
            })?;
        }
        new_grouping.push(pushed);
        g += 1;
    }
    Ok(new_grouping)
}

fn is_binary_data_type(graph: &PlanGraph, dt_id: sail_plan_core::graph::DataTypeId) -> bool {
    matches!(graph.data_type(dt_id), Some(DataType::Binary))
}

fn widen_binary_group_fields(
    graph: &PlanGraph,
    out_schema: &RelationSchema,
    group_out_count: usize,
    large_binary_type: sail_plan_core::graph::DataTypeId,
) -> Vec<Field> {
    let mut inner_fields: Vec<Field> = Vec::with_capacity(out_schema.attributes.len());
    let mut k = 0usize;
    while k < out_schema.attributes.len() {
        let mut f = out_schema.attributes[k].field.clone();
        let is_bin = is_binary_data_type(graph, f.data_type);
        if k < group_out_count && is_bin {
            f.data_type = large_binary_type;
        }
        inner_fields.push(f);
        k += 1;
    }
    inner_fields
}

fn build_binary_cast_back_items(
    graph: &mut PlanGraph,
    out_schema: &RelationSchema,
    inner_attrs: &[Attribute],
    group_out_count: usize,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut proj_items = Vec::with_capacity(out_schema.attributes.len());
    let mut m = 0usize;
    while m < out_schema.attributes.len() {
        let out_attr = &out_schema.attributes[m];
        let in_attr = &inner_attrs[m];
        let col = make_resolved_column(graph, in_attr, origin)?;
        let item_expr =
            if m < group_out_count && in_attr.field.data_type != out_attr.field.data_type {
                graph.add_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: col,
                        target_type: out_attr.field.data_type,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    field: Deferred::Ready(out_attr.field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?
            } else {
                col
            };
        proj_items.push(SelectItem::Expression {
            expression: item_expr,
            alias: None,
            metadata: None,
        });
        m += 1;
    }
    Ok(proj_items)
}

fn is_binary_expr(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(id) else {
        return false;
    };
    matches!(graph.data_type(field.data_type), Some(DataType::Binary))
}
