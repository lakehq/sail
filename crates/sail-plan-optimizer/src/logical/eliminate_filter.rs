// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_filter.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{Deferred, Filter, PlanGraph, Relation, RelationId, RelationKind};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    boolean_literal_value, is_null_literal, make_empty_relation, remap_relation_children,
    subtree_has_side_effects,
};

/// Eliminates trivial `Filter(true)` and replaces `Filter(false)` / `Filter(null)` with `Empty`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateFilter;

impl EliminateFilter {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateFilterRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateFilter {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateFilterRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateFilterRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Filter(filter) => {
                let input = require_mapped_relation(mapped, filter.input, origin)?;
                let lit_bool = boolean_literal_value(graph, filter.predicate);
                if lit_bool == Some(true) {
                    self.changed = true;
                    return Ok(input);
                }
                if (lit_bool == Some(false) || is_null_literal(graph, filter.predicate))
                    && !subtree_has_side_effects(graph, input)
                    && let Deferred::Ready(schema) = relation.schema
                {
                    self.changed = true;
                    return make_empty_relation(graph, schema, false, origin);
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input,
                        predicate: filter.predicate,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}
