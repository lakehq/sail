// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Join, JoinPartitionMode, JoinStrategy, PlanGraph, Relation, RelationId, RelationKind,
    RepartitionKind,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{is_single_partition, make_repartition};

/// Safety-net rule ensuring the build side (left child) of every `HashJoin` in `CollectLeft`
/// mode has exactly one output partition (matching Sail `RewriteCollectLeftHashJoin`).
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
pub struct RewriteCollectLeftHashJoin;

impl RewriteCollectLeftHashJoin {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = RewriteCollectLeftHashJoinRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct RewriteCollectLeftHashJoinRewriter;

impl RelationRewriter for RewriteCollectLeftHashJoinRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Join(join) = &relation.kind
            && matches!(
                join.strategy,
                Deferred::Ready(JoinStrategy::Hash {
                    mode: JoinPartitionMode::CollectLeft,
                    ..
                })
            )
        {
            let left = require_mapped_relation(mapped, join.left, origin)?;
            let right = require_mapped_relation(mapped, join.right, origin)?;
            if !is_single_partition(graph, left) {
                let coalesced = make_repartition(
                    graph,
                    left,
                    RepartitionKind::Single { fetch: None },
                    Some(1),
                    origin,
                )?;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left: coalesced,
                        right,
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
