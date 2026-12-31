// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/replace_distinct_aggregate.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, AttributeId, ColumnReference, Deferred, Distinct, ExpressionId,
    ExpressionKind, Join, JoinKind, Limit, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, RelationSchema, SelectItem,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, is_pure_total_expression,
    push_unique_attributes, require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    all_attrs_in_schema, attr_set_covers_unique_key, data_type_contains_float, expr_is_volatile,
    find_function_primitive_name, make_resolved_column, relation_unique_key_sets,
    remap_relation_children,
};

/// Replaces `Distinct` with group-by `Aggregate` (or `Limit(1)` for zero-column relations),
/// simplifies `DISTINCT ON` when all outputs are keys, and removes duplicate-only grouping
/// beneath `MIN`/`MAX` extrema aggregates (`SimplifyDeduplicate`).
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct ReplaceDistinctWithAggregate;

impl ReplaceDistinctWithAggregate {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = ReplaceDistinctRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for ReplaceDistinctWithAggregate {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct ReplaceDistinctRewriter {
    changed: bool,
}

impl RelationRewriter for ReplaceDistinctRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Distinct(distinct) => {
                let input = require_mapped_relation(mapped, distinct.input, origin)?;
                let Deferred::Ready(out_schema) = relation.schema.clone() else {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Distinct(Distinct {
                            input,
                            on_expressions: distinct.on_expressions,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                };
                match distinct.on_expressions {
                    None => {
                        if out_schema.attributes.is_empty() {
                            self.changed = true;
                            return graph.add_relation_detached(Relation {
                                kind: RelationKind::Limit(Limit {
                                    input,
                                    skip: None,
                                    fetch: None,
                                    resolved_skip: None,
                                    resolved_fetch: Some(1),
                                }),
                                schema: Deferred::Ready(out_schema),
                                origin,
                            });
                        }
                        let input_schema = graph.require_relation_schema(input, origin)?.clone();
                        if input_schema.attributes.len() != out_schema.attributes.len() {
                            return graph.add_relation_detached(Relation {
                                kind: RelationKind::Distinct(Distinct {
                                    input,
                                    on_expressions: None,
                                }),
                                schema: Deferred::Ready(out_schema),
                                origin,
                            });
                        }
                        // Eliminate redundant DISTINCT directly over a duplicate-free relation
                        // when no float columns require `-0.0` -> `+0.0` normalization.
                        if is_already_distinct_relation(graph, input, &input_schema)
                            && !schema_contains_float(graph, &input_schema)
                        {
                            self.changed = true;
                            if input_schema == out_schema {
                                return Ok(input);
                            }
                            return build_passthrough_project(
                                graph,
                                input,
                                &input_schema,
                                out_schema,
                                origin,
                            );
                        }
                        let effective_input = match try_turn_inner_join_into_semi(
                            graph,
                            input,
                            &input_schema,
                            origin,
                        )? {
                            Some(semi) => {
                                self.changed = true;
                                semi
                            }
                            None => input,
                        };
                        let mut grouping = Vec::with_capacity(input_schema.attributes.len());
                        let mut i = 0usize;
                        while i < input_schema.attributes.len() {
                            grouping.push(make_resolved_column(
                                graph,
                                &input_schema.attributes[i],
                                origin,
                            )?);
                            i += 1;
                        }
                        self.changed = true;
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Aggregate(Aggregate {
                                input: effective_input,
                                grouping,
                                aggregates: Vec::new(),
                                aggregate_aliases: Vec::new(),
                                having: None,
                                with_grouping_expressions: true,
                                mode: AggregateMode::Single,
                                limit: None,
                                slot_mapping: None,
                            }),
                            schema: Deferred::Ready(out_schema),
                            origin,
                        })
                    }
                    Some(on_expressions) => {
                        // When DISTINCT ON covers all output columns in order, lower to group-by.
                        let input_schema = graph.require_relation_schema(input, origin)?.clone();
                        if on_expressions.len() == input_schema.attributes.len()
                            && all_columns_covered_in_order(
                                graph,
                                on_expressions.as_slice(),
                                &input_schema,
                            )
                        {
                            self.changed = true;
                            return graph.add_relation_detached(Relation {
                                kind: RelationKind::Aggregate(Aggregate {
                                    input,
                                    grouping: on_expressions,
                                    aggregates: Vec::new(),
                                    aggregate_aliases: Vec::new(),
                                    having: None,
                                    with_grouping_expressions: true,
                                    mode: AggregateMode::Single,
                                    limit: None,
                                    slot_mapping: None,
                                }),
                                schema: Deferred::Ready(out_schema),
                                origin,
                            });
                        }
                        graph.add_relation_detached(Relation {
                            kind: RelationKind::Distinct(Distinct {
                                input,
                                on_expressions: Some(on_expressions),
                            }),
                            schema: Deferred::Ready(out_schema),
                            origin,
                        })
                    }
                }
            }
            RelationKind::Aggregate(agg) => {
                let mut input = require_mapped_relation(mapped, agg.input, origin)?;
                if let Deferred::Ready(ref out_schema) = relation.schema
                    && agg.aggregates.is_empty()
                    && agg.having.is_none()
                    && agg.limit.is_none()
                    && agg.with_grouping_expressions
                    && !agg.grouping.is_empty()
                    && agg.grouping.len() == out_schema.attributes.len()
                    && grouping_has_no_grouping_sets(graph, agg.grouping.as_slice())
                {
                    if !schema_contains_float(graph, out_schema)
                        && duplicate_only_agg_covers_unique_key(
                            graph,
                            input,
                            agg.grouping.as_slice(),
                        )
                    {
                        self.changed = true;
                        return build_grouping_project(
                            graph,
                            input,
                            agg.grouping.as_slice(),
                            out_schema.clone(),
                            origin,
                        );
                    }
                    if let Some(semi) = try_turn_inner_join_into_semi_for_exprs(
                        graph,
                        input,
                        agg.grouping.as_slice(),
                        origin,
                    )? {
                        self.changed = true;
                        input = semi;
                    }
                }
                if is_extrema_only_aggregate(graph, &agg)
                    && let Some(simplified_input) =
                        try_remove_duplicate_grouping_below(graph, input, origin)?
                {
                    self.changed = true;
                    input = simplified_input;
                }
                graph.add_relation_detached(Relation {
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
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn schema_contains_float(graph: &PlanGraph, schema: &RelationSchema) -> bool {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if data_type_contains_float(graph, schema.attributes[i].field.data_type) {
            return true;
        }
        i += 1;
    }
    false
}

fn is_grouping_set_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    matches!(expr.kind, ExpressionKind::GroupingSet(_))
}

fn expr_is_resolved_attr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    expected: sail_plan_core::graph::AttributeId,
) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => attr_id == expected,
        _ => false,
    }
}

fn grouping_has_no_grouping_sets(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < grouping.len() {
        ok = !is_grouping_set_expr(graph, grouping[i]);
        i += 1;
    }
    ok
}

fn build_passthrough_project(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    out_schema: RelationSchema,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(input_schema.attributes.len());
    let mut i = 0usize;
    while i < input_schema.attributes.len() {
        let expr = make_resolved_column(graph, &input_schema.attributes[i], origin)?;
        items.push(SelectItem::Expression {
            expression: expr,
            alias: None,
            metadata: None,
        });
        i += 1;
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(out_schema),
        origin,
    })
}

fn build_grouping_project(
    graph: &mut PlanGraph,
    input: RelationId,
    grouping: &[ExpressionId],
    out_schema: RelationSchema,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        items.push(SelectItem::Expression {
            expression: grouping[i],
            alias: None,
            metadata: None,
        });
        i += 1;
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(out_schema),
        origin,
    })
}

fn expr_resolved_attr_id(graph: &PlanGraph, expr_id: ExpressionId) -> Option<AttributeId> {
    let expr = graph.expression(expr_id)?;
    match expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => Some(attr_id),
        _ => None,
    }
}

fn duplicate_only_agg_covers_unique_key(
    graph: &PlanGraph,
    input: RelationId,
    grouping: &[ExpressionId],
) -> bool {
    let unique_sets = relation_unique_key_sets(graph, input);
    if unique_sets.is_empty() {
        return false;
    }
    let mut attrs = Vec::with_capacity(grouping.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < grouping.len() {
        match expr_resolved_attr_id(graph, grouping[i]) {
            Some(attr_id) => {
                attrs.push(attr_id);
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    ok && attr_set_covers_unique_key(attrs.as_slice(), unique_sets.as_slice())
}

fn join_condition_is_volatile(
    graph: &PlanGraph,
    cond: &sail_plan_core::graph::JoinCondition,
) -> bool {
    let mut volatile = false;
    let mut i = 0usize;
    while !volatile && i < cond.equi_keys.len() {
        if expr_is_volatile(graph, cond.equi_keys[i].left)
            || expr_is_volatile(graph, cond.equi_keys[i].right)
        {
            volatile = true;
        }
        i += 1;
    }
    if volatile {
        return true;
    }
    match cond.filter {
        Some(f) => expr_is_volatile(graph, f),
        None => false,
    }
}

fn collect_expr_list_refs(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
) -> PlanResult<Vec<AttributeId>> {
    let mut out: Vec<AttributeId> = Vec::new();
    let mut i = 0usize;
    while i < exprs.len() {
        let refs = collect_referenced_attributes(graph, exprs[i])?;
        push_unique_attributes(&mut out, refs.as_slice());
        i += 1;
    }
    Ok(out)
}

fn collect_non_volatile_project_refs(
    graph: &PlanGraph,
    items: &[SelectItem],
) -> PlanResult<Option<Vec<AttributeId>>> {
    let mut proj_refs: Vec<AttributeId> = Vec::new();
    let mut ok = true;
    let mut j = 0usize;
    while ok && j < items.len() {
        if let SelectItem::Expression { expression, .. } = &items[j] {
            if expr_is_volatile(graph, *expression) {
                ok = false;
            } else {
                let refs = collect_referenced_attributes(graph, *expression)?;
                push_unique_attributes(&mut proj_refs, refs.as_slice());
            }
        } else {
            ok = false;
        }
        j += 1;
    }
    if ok { Ok(Some(proj_refs)) } else { Ok(None) }
}

fn try_turn_inner_join_into_semi(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let mut exprs = Vec::with_capacity(input_schema.attributes.len());
    let mut i = 0usize;
    while i < input_schema.attributes.len() {
        exprs.push(make_resolved_column(
            graph,
            &input_schema.attributes[i],
            origin,
        )?);
        i += 1;
    }
    try_turn_inner_join_into_semi_for_exprs(graph, input, exprs.as_slice(), origin)
}

fn try_turn_inner_join_into_semi_for_exprs(
    graph: &mut PlanGraph,
    input: RelationId,
    needed_exprs: &[ExpressionId],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Some(rel) = graph.relation(input).cloned() else {
        return Ok(None);
    };
    let needed_attrs = collect_expr_list_refs(graph, needed_exprs)?;
    match rel.kind {
        RelationKind::Project(proj) => {
            let Some(proj_refs) = collect_non_volatile_project_refs(graph, proj.items.as_slice())?
            else {
                return Ok(None);
            };
            let Some(semi_join) =
                try_convert_direct_inner_join(graph, proj.input, proj_refs.as_slice(), origin)?
            else {
                return Ok(None);
            };
            let new_proj = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: semi_join,
                    items: proj.items,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })?;
            Ok(Some(new_proj))
        }
        RelationKind::Join(_) => {
            try_convert_direct_inner_join(graph, input, needed_attrs.as_slice(), origin)
        }
        _ => Ok(None),
    }
}

fn try_convert_direct_inner_join(
    graph: &mut PlanGraph,
    join_rel_id: RelationId,
    needed_attrs: &[AttributeId],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    if needed_attrs.is_empty() {
        return Ok(None);
    }
    let Some(join_rel) = graph.relation(join_rel_id).cloned() else {
        return Ok(None);
    };
    let RelationKind::Join(join) = join_rel.kind else {
        return Ok(None);
    };
    if join.kind != JoinKind::Inner || join.join_data_type.is_some() {
        return Ok(None);
    }
    let Deferred::Ready(ref cond) = join.condition else {
        return Ok(None);
    };
    if cond.null_aware || join_condition_is_volatile(graph, cond) {
        return Ok(None);
    }
    let Some(left_schema) = graph.relation_schema(join.left).cloned() else {
        return Ok(None);
    };
    let Some(right_schema) = graph.relation_schema(join.right).cloned() else {
        return Ok(None);
    };
    let all_left = all_attrs_in_schema(needed_attrs, &left_schema);
    let all_right = all_attrs_in_schema(needed_attrs, &right_schema);
    if all_left && !all_right {
        let semi = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: join.left,
                right: join.right,
                kind: JoinKind::LeftSemi,
                condition: join.condition,
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(left_schema),
            origin,
        })?;
        return Ok(Some(semi));
    }
    if all_right && !all_left {
        let semi = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: join.left,
                right: join.right,
                kind: JoinKind::RightSemi,
                condition: join.condition,
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(right_schema),
            origin,
        })?;
        return Ok(Some(semi));
    }
    Ok(None)
}

fn is_already_distinct_relation(
    graph: &PlanGraph,
    id: RelationId,
    _schema: &RelationSchema,
) -> bool {
    if !relation_unique_key_sets(graph, id).is_empty() {
        return true;
    }
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Aggregate(agg) => {
            if !agg.aggregates.is_empty() || agg.grouping.is_empty() {
                return false;
            }
            grouping_has_no_grouping_sets(graph, agg.grouping.as_slice())
        }
        _ => false,
    }
}

fn all_columns_covered_in_order(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    schema: &RelationSchema,
) -> bool {
    if exprs.len() != schema.attributes.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < exprs.len() {
        if !expr_is_resolved_attr(graph, exprs[i], schema.attributes[i].id) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn is_extrema_aggregate_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.arguments.len() != 1 || !call.order_by.is_empty() || call.ignore_nulls.is_some() {
        return false;
    }
    if let Some(f) = call.filter
        && !is_pure_total_expression(graph, f)
    {
        return false;
    }
    let arg = call.arguments[0].expression;
    if !is_pure_total_expression(graph, arg) {
        return false;
    }
    let Some(arg_field) = graph.expression_field(arg) else {
        return false;
    };
    if data_type_contains_float(graph, arg_field.data_type) {
        return false;
    }
    let Some(prim) = find_function_primitive_name(graph, expr_id) else {
        return false;
    };
    matches!(prim, "min" | "max" | "spark.agg.min" | "spark.agg.max")
}

fn is_extrema_only_aggregate(graph: &PlanGraph, agg: &Aggregate) -> bool {
    if agg.aggregates.is_empty() {
        return false;
    }
    let mut ok = true;
    let mut g_idx = 0usize;
    while ok && g_idx < agg.grouping.len() {
        let g = agg.grouping[g_idx];
        let pure = is_pure_total_expression(graph, g);
        let gset = is_grouping_set_expr(graph, g);
        if !pure || gset {
            ok = false;
        }
        g_idx += 1;
    }
    let mut a_idx = 0usize;
    while ok && a_idx < agg.aggregates.len() {
        if !is_extrema_aggregate_call(graph, agg.aggregates[a_idx]) {
            ok = false;
        }
        a_idx += 1;
    }
    ok
}

fn grouping_expr_matches_attr(
    graph: &PlanGraph,
    g: ExpressionId,
    expected: &sail_plan_core::graph::Field,
) -> bool {
    let pure = is_pure_total_expression(graph, g);
    let volatile = expr_is_volatile(graph, g);
    let gset = is_grouping_set_expr(graph, g);
    if !pure || volatile || gset {
        return false;
    }
    let Some(field) = graph.expression_field(g) else {
        return false;
    };
    if data_type_contains_float(graph, field.data_type) {
        return false;
    }
    field.data_type == expected.data_type && field.nullable == expected.nullable
}

fn all_project_items_pure_total(graph: &PlanGraph, items: &[SelectItem]) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &items[i]
            && (!is_pure_total_expression(graph, *expression)
                || expr_is_volatile(graph, *expression))
        {
            return false;
        }
        i += 1;
    }
    true
}

fn input_project_exprs_for_grouping_are_pure_total(
    graph: &PlanGraph,
    mut rel_id: RelationId,
) -> bool {
    let mut steps = 0usize;
    let limit = graph.relations().len();
    while steps < limit {
        steps += 1;
        let Some(rel) = graph.relation(rel_id) else {
            return true;
        };
        match &rel.kind {
            RelationKind::SubqueryAlias(a) => rel_id = a.input,
            RelationKind::Project(project) => {
                if !all_project_items_pure_total(graph, project.items.as_slice()) {
                    return false;
                }
                rel_id = project.input;
            }
            _ => return true,
        }
    }
    false
}

fn can_remove_duplicate_grouping_below(
    graph: &PlanGraph,
    lower: &Aggregate,
    lower_schema: &RelationSchema,
) -> bool {
    if lower.grouping.len() != lower_schema.attributes.len() {
        return false;
    }
    if !input_project_exprs_for_grouping_are_pure_total(graph, lower.input) {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < lower.grouping.len() {
        if !grouping_expr_matches_attr(graph, lower.grouping[i], &lower_schema.attributes[i].field)
        {
            ok = false;
        }
        i += 1;
    }
    ok
}

/// Removes a pure duplicate-eliminating `Aggregate(group_by, aggs=[])` beneath `MIN`/`MAX`
/// when all grouping keys are repeatable pure total non-float expressions.
fn try_remove_duplicate_grouping_below(
    graph: &mut PlanGraph,
    input_id: RelationId,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let Some(rel) = graph.relation(input_id).cloned() else {
        return Ok(None);
    };
    let RelationKind::Aggregate(lower) = rel.kind else {
        return Ok(None);
    };
    if lower.grouping.is_empty() || !lower.aggregates.is_empty() || !lower.with_grouping_expressions
    {
        return Ok(None);
    }
    let Deferred::Ready(lower_schema) = rel.schema else {
        return Ok(None);
    };
    if !can_remove_duplicate_grouping_below(graph, &lower, &lower_schema) {
        return Ok(None);
    }
    let mut items = Vec::with_capacity(lower.grouping.len());
    let mut i = 0usize;
    while i < lower.grouping.len() {
        items.push(SelectItem::Expression {
            expression: lower.grouping[i],
            alias: None,
            metadata: None,
        });
        i += 1;
    }
    let proj_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: lower.input,
            items,
        }),
        schema: Deferred::Ready(lower_schema),
        origin,
    })?;
    Ok(Some(proj_id))
}
