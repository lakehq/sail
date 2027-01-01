// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/limited_distinct_aggregation.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{Aggregate, Limit, PlanGraph, Relation, RelationId, RelationKind};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{aggregate_has_grouping_sets, min_u64};

/// Annotates group-only (distinct) `Aggregate` nodes directly below a `Limit` (with `offset = 0`)
/// with `Aggregate.limit = Some(fetch)` so the hash table can stop accepting new groups early.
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
    ),
    preserves(),
)]
pub struct LimitedDistinctAggregation;

impl LimitedDistinctAggregation {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph
            .context()
            .planning
            .enable_distinct_aggregation_soft_limit
        {
            return Ok(graph);
        }
        let mut rewriter = LimitedDistinctAggregationRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct LimitedDistinctAggregationRewriter;

impl RelationRewriter for LimitedDistinctAggregationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Limit(limit) = &relation.kind
            && let Some(fetch) = limit.resolved_fetch
            && limit.resolved_skip.unwrap_or(0) == 0
        {
            let mapped_input = require_mapped_relation(mapped, limit.input, origin)?;
            if let Some(child_rel) = graph.relation(mapped_input).cloned()
                && let RelationKind::Aggregate(agg) = &child_rel.kind
                && agg.aggregates.is_empty()
                && !agg.grouping.is_empty()
                && !aggregate_has_grouping_sets(graph, agg)
            {
                let effective_limit = match agg.limit {
                    Some(existing) => min_u64(existing, fetch),
                    None => fetch,
                };
                if agg.limit != Some(effective_limit) {
                    let mut new_agg = agg.clone();
                    new_agg.limit = Some(effective_limit);
                    let new_child = graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate {
                            limit: new_agg.limit,
                            ..new_agg
                        }),
                        schema: child_rel.schema,
                        origin: child_rel.origin,
                    })?;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input: new_child,
                            skip: limit.skip,
                            fetch: limit.fetch,
                            resolved_skip: limit.resolved_skip,
                            resolved_fetch: limit.resolved_fetch,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
