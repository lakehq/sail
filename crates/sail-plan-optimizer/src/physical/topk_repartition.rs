// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/topk_repartition.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    PlanGraph, Relation, RelationId, RelationKind, Repartition, RepartitionKind, Sort,
    expressions_equal_bound,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::make_local_sort;

/// Pushes a local TopK `Sort(fetch = Some(k))` below an `OptimizerHash` repartition when the
/// hash keys are a prefix of the sort keys, reducing shuffle volume before partitioning
/// (matching DataFusion `TopKRepartition`).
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
pub struct TopKRepartition;

impl TopKRepartition {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_topk_repartition {
            return Ok(graph);
        }
        let mut rewriter = TopKRepartitionRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct TopKRepartitionRewriter;

fn is_sort_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(r) => matches!(r.kind, RelationKind::Sort(_)),
        None => false,
    }
}

impl RelationRewriter for TopKRepartitionRewriter {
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
                && let RelationKind::Repartition(rep) = &child_rel.kind
                && let RepartitionKind::OptimizerHash { keys, .. } = &rep.kind
                && !keys.is_empty()
                && keys.len() <= sort.order.len()
                && !is_sort_relation(graph, rep.input)
            {
                let mut is_prefix = true;
                let mut i = 0usize;
                while i < keys.len() {
                    if !expressions_equal_bound(graph, keys[i], sort.order[i].expression) {
                        is_prefix = false;
                        break;
                    }
                    i += 1;
                }
                if is_prefix {
                    let pre_sorted =
                        make_local_sort(graph, rep.input, sort.order.clone(), Some(fetch), origin)?;
                    let new_rep = graph.add_relation_detached(Relation {
                        kind: RelationKind::Repartition(Repartition {
                            input: pre_sorted,
                            kind: rep.kind.clone(),
                            num_partitions: rep.num_partitions,
                        }),
                        schema: child_rel.schema,
                        origin: child_rel.origin,
                    })?;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Sort(Sort {
                            input: new_rep,
                            order: sort.order.clone(),
                            is_global: sort.is_global,
                            fetch: sort.fetch,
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
