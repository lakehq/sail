// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::constraint::PhysicalStrategiesSelected;
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Deferred, Join, JoinKind, JoinStrategy, Origin, PlanGraph, Relation, RelationId, RelationKind,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::Constraint;
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;

/// Selects and validates locally legal physical operator strategies.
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
pub struct SelectPhysicalStrategies;

impl SelectPhysicalStrategies {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = SelectStrategiesRelationRewriter;
        let graph = rewrite_relations(graph, &mut rewriter)?;
        if !PhysicalStrategiesSelected::holds(&graph) {
            return Err(PlanError::ConstraintViolation {
                origin: Origin::none(),
            });
        }
        Ok(graph)
    }
}

struct SelectStrategiesRelationRewriter;

impl RelationRewriter for SelectStrategiesRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind.into_join() {
            Ok(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let strategy = match join.strategy {
                    Deferred::Ready(s) => s,
                    Deferred::Pending(_) => match &join.condition {
                        Deferred::Ready(cond) => {
                            if cond.equi_keys.is_empty()
                                && cond.filter.is_none()
                                && join.kind == JoinKind::Cross
                            {
                                JoinStrategy::Cross
                            } else if !cond.equi_keys.is_empty() && !cond.null_aware {
                                JoinStrategy::Hash
                            } else {
                                JoinStrategy::NestedLoop
                            }
                        }
                        Deferred::Pending(_) => {
                            return Err(PlanError::ConstraintViolation { origin });
                        }
                    },
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: join.condition,
                        join_data_type: join.join_data_type,
                        strategy: Deferred::Ready(strategy),
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            Err(kind) => remap_relation_children(
                graph,
                id,
                Relation {
                    kind,
                    schema: relation.schema,
                    origin,
                },
                mapped,
            ),
        }
    }
}
