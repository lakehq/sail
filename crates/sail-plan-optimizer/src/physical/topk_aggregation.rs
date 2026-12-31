// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/topk_aggregation.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, ColumnReference, Deferred, ExpressionKind, PlanGraph, Relation, RelationId,
    RelationKind, Sort,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{find_function_primitive_name, remap_relation_children};
use crate::physical::helpers::aggregate_has_grouping_sets;

/// Annotates `Aggregate.limit = Some(k)` when a TopK `Sort(fetch = Some(k))` orders by a
/// single `MIN`/`MAX` aggregate output over a single grouping expression (matching DataFusion
/// `TopKAggregation`).
#[rule(
    method = run,
    requires(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
    ),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
        PhysicalStrategiesSelected,
        PhysicalRequirementsMet,
    ),
    preserves(),
)]
pub struct TopKAggregation;

impl TopKAggregation {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_topk_aggregation {
            return Ok(graph);
        }
        let mut rewriter = TopKAggregationRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct TopKAggregationRewriter;

impl RelationRewriter for TopKAggregationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Sort(sort) = &relation.kind
            && let Some(fetch) = sort.fetch
            && fetch > 0
            && !sort.order.is_empty()
        {
            let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
            if let Some(child_rel) = graph.relation(mapped_input).cloned()
                && let RelationKind::Aggregate(agg) = &child_rel.kind
                && agg.grouping.len() == 1
                && !agg.aggregates.is_empty()
                && !aggregate_has_grouping_sets(graph, agg)
                && agg.limit.is_none()
                && let Deferred::Ready(agg_schema) = &child_rel.schema
                && is_topk_min_max_order(graph, sort, agg, agg_schema)
            {
                let mut new_agg = agg.clone();
                new_agg.limit = Some(fetch);
                let new_child = graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        limit: new_agg.limit,
                        ..new_agg
                    }),
                    schema: child_rel.schema,
                    origin: child_rel.origin,
                })?;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input: new_child,
                        order: sort.order.clone(),
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn matches_topk_min_max_agg(
    graph: &PlanGraph,
    expr_id: sail_plan_core::graph::ExpressionId,
    ascending: bool,
) -> bool {
    let Some(prim) = find_function_primitive_name(graph, expr_id) else {
        return false;
    };
    let is_max_desc = (prim == "spark.agg.max") & !ascending;
    let is_min_asc = (prim == "spark.agg.min") & ascending;
    is_max_desc | is_min_asc
}

fn is_topk_min_max_order(
    graph: &PlanGraph,
    sort: &Sort,
    agg: &Aggregate,
    agg_schema: &sail_plan_core::graph::RelationSchema,
) -> bool {
    let first_expr = sort.order[0].expression;
    let ascending = sort.order[0].ascending;
    let Some(expr) = graph.expression(first_expr) else {
        return false;
    };
    let ExpressionKind::Column(ColumnReference::Resolved(order_attr)) = expr.kind else {
        return false;
    };
    let group_offset = if agg.with_grouping_expressions {
        agg.grouping.len()
    } else {
        0
    };
    let mut found = false;
    let mut matched = false;
    let mut i = 0usize;
    while !found && i < agg.aggregates.len() && group_offset + i < agg_schema.attributes.len() {
        if agg_schema.attributes[group_offset + i].id == order_attr {
            found = true;
            matched = matches_topk_min_max_agg(graph, agg.aggregates[i], ascending);
        }
        i += 1;
    }
    matched
}
