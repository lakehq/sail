// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/combine_partial_final_agg.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, PlanGraph, Relation, RelationId, RelationKind,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::min_u64;

/// Collapses directly adjacent `Aggregate(Final | FinalPartitioned)` over `Aggregate(Partial)`
/// (with no intervening exchange) into a single-stage `Aggregate(Single | SinglePartitioned)`.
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
pub struct CombinePartialFinalAggregate;

impl CombinePartialFinalAggregate {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = CombinePartialFinalAggregateRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct CombinePartialFinalAggregateRewriter;

impl RelationRewriter for CombinePartialFinalAggregateRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Aggregate(final_agg) = &relation.kind
            && matches!(
                final_agg.mode,
                AggregateMode::Final | AggregateMode::FinalPartitioned
            )
        {
            let mapped_input = require_mapped_relation(mapped, final_agg.input, origin)?;
            if let Some(child_rel) = graph.relation(mapped_input).cloned()
                && let RelationKind::Aggregate(partial_agg) = child_rel.kind
                && partial_agg.mode == AggregateMode::Partial
            {
                let combined_mode = match final_agg.mode {
                    AggregateMode::FinalPartitioned => AggregateMode::SinglePartitioned,
                    _ => AggregateMode::Single,
                };
                let combined_limit = match (final_agg.limit, partial_agg.limit) {
                    (Some(a), Some(b)) => Some(min_u64(a, b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: partial_agg.input,
                        grouping: partial_agg.grouping,
                        aggregates: partial_agg.aggregates,
                        aggregate_aliases: final_agg.aggregate_aliases.clone(),
                        having: None,
                        with_grouping_expressions: final_agg.with_grouping_expressions,
                        mode: combined_mode,
                        limit: combined_limit,
                        slot_mapping: None,
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
