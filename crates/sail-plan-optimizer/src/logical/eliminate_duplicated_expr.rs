// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/eliminate_duplicated_expr.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    PlanGraph, Relation, RelationId, RelationKind, Sort, SortOrderExpression,
    expressions_equal_bound,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{expr_is_volatile, remap_relation_children};

/// Removes duplicate sort keys in `Sort` (keeping the first occurrence of each expression).
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct EliminateDuplicatedExpr;

impl EliminateDuplicatedExpr {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = EliminateDuplicatedExprRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for EliminateDuplicatedExpr {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct EliminateDuplicatedExprRewriter {
    changed: bool,
}

impl RelationRewriter for EliminateDuplicatedExprRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Sort(sort) => {
                let input = require_mapped_relation(mapped, sort.input, origin)?;
                let mut deduped: Vec<SortOrderExpression> = Vec::with_capacity(sort.order.len());
                let mut i = 0usize;
                while i < sort.order.len() {
                    let candidate = sort.order[i];
                    let is_dup = !expr_is_volatile(graph, candidate.expression)
                        && contains_sort_expr(graph, deduped.as_slice(), candidate.expression);
                    if is_dup {
                        self.changed = true;
                    } else {
                        deduped.push(candidate);
                    }
                    i += 1;
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input,
                        order: deduped,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn contains_sort_expr(
    graph: &PlanGraph,
    existing: &[SortOrderExpression],
    candidate: sail_plan_core::graph::ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < existing.len() {
        if expressions_equal_bound(graph, existing[i].expression, candidate) {
            return true;
        }
        i += 1;
    }
    false
}
