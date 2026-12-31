// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/pushdown_sort.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{PlanGraph, Relation, RelationId, RelationKind};
use sail_plan_core::properties::{Ordering, ordering_satisfies};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::helpers::{is_single_partition, provided_ordering};

/// Eliminates redundant `Sort` operators whose required ordering is already satisfied by the
/// underlying scan or operator output ordering (matching DataFusion `PushdownSort`).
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
pub struct PushdownSort;

impl PushdownSort {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_sort_pushdown {
            return Ok(graph);
        }
        let mut rewriter = PushdownSortRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct PushdownSortRewriter;

impl RelationRewriter for PushdownSortRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Sort(sort) = &relation.kind
            && sort.fetch.is_none()
        {
            let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
            let prov = provided_ordering(graph, mapped_input);
            if ordering_satisfies(graph, &prov, &Ordering::Lex(sort.order.clone()))
                && (!sort.is_global || is_single_partition(graph, mapped_input))
            {
                return Ok(mapped_input);
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}
