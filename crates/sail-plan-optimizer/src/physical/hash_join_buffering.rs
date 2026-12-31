// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/hash_join_buffering.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Buffer, Deferred, Join, JoinStrategy, PlanGraph, Relation, RelationId, RelationKind,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;

/// Inserts a `Buffer` operator on the probe (right) side of `HashJoin` nodes when
/// `hash_join_buffering_capacity > 0` so the probe side can be eagerly polled while the build
/// side populates the hash table (matching DataFusion `HashJoinBuffering`).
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
pub struct HashJoinBuffering;

impl HashJoinBuffering {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let capacity = graph.context().planning.hash_join_buffering_capacity;
        if capacity == 0 {
            return Ok(graph);
        }
        let mut rewriter = HashJoinBufferingRewriter { capacity };
        rewrite_relations(graph, &mut rewriter)
    }
}

struct HashJoinBufferingRewriter {
    capacity: u64,
}

fn is_buffered_or_leaf_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(r) => matches!(
            r.kind,
            RelationKind::Buffer(_)
                | RelationKind::Empty(_)
                | RelationKind::Values(_)
                | RelationKind::LocalRelation(_)
        ),
        None => false,
    }
}

impl RelationRewriter for HashJoinBufferingRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Join(join) = &relation.kind
            && matches!(join.strategy, Deferred::Ready(JoinStrategy::Hash { .. }))
        {
            let left = require_mapped_relation(mapped, join.left, origin)?;
            let right = require_mapped_relation(mapped, join.right, origin)?;
            let already_buffered_or_leaf = is_buffered_or_leaf_relation(graph, right);
            if !already_buffered_or_leaf {
                let right_schema = graph.require_relation_schema(right, origin)?.clone();
                let buffered_right = graph.add_relation_detached(Relation {
                    kind: RelationKind::Buffer(Buffer {
                        input: right,
                        capacity: self.capacity,
                    }),
                    schema: Deferred::Ready(right_schema),
                    origin,
                })?;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right: buffered_right,
                        kind: join.kind,
                        condition: join.condition.clone(),
                        join_data_type: join.join_data_type,
                        strategy: join.strategy.clone(),
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
