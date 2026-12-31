// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/ensure_coop.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{Cooperative, PlanGraph, Relation, RelationId, RelationKind};
use sail_plan_core::rewrite::{RelationRewriter, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;

/// Wraps leaf data sources (`Scan`, `Range`, `Values`, `LocalRelation`) in `Cooperative` nodes
/// so execution yields cooperatively to the async runtime (matching DataFusion `EnsureCooperative`).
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
pub struct EnsureCooperative;

impl EnsureCooperative {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut rewriter = EnsureCooperativeRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct EnsureCooperativeRewriter;

fn is_cooperative_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(r) => matches!(r.kind, RelationKind::Cooperative(_)),
        None => false,
    }
}

impl RelationRewriter for EnsureCooperativeRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        // Avoid double-wrapping Cooperative nodes.
        if let RelationKind::Cooperative(coop) = &relation.kind {
            let child =
                sail_plan_core::rewrite::require_mapped_relation(mapped, coop.input, origin)?;
            if is_cooperative_relation(graph, child) {
                return Ok(child);
            }
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Cooperative(Cooperative { input: child }),
                schema: relation.schema,
                origin,
            });
        }
        let is_leaf_source = matches!(
            relation.kind,
            RelationKind::Scan(_) | RelationKind::Range(_)
        );
        let schema = relation.schema.clone();
        let remapped = remap_relation_children(graph, id, relation, mapped)?;
        if is_leaf_source {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Cooperative(Cooperative { input: remapped }),
                schema,
                origin,
            });
        }
        Ok(remapped)
    }
}
