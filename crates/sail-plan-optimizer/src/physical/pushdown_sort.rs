// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/pushdown_sort.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, Filter, PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem,
};
use sail_plan_core::properties::{Ordering, ordering_satisfies};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{expr_is_volatile, remap_relation_children};
use crate::physical::helpers::{
    is_order_sensitive_aggregate, is_single_partition, provided_ordering,
};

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
        match relation.kind {
            RelationKind::Sort(ref sort) if sort.fetch.is_none() => {
                let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
                let prov = provided_ordering(graph, mapped_input);
                if ordering_satisfies(graph, &prov, &Ordering::Lex(sort.order.clone()))
                    && (!sort.is_global || is_single_partition(graph, mapped_input))
                {
                    return Ok(mapped_input);
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            RelationKind::Aggregate(agg) if !is_order_sensitive_aggregate(graph, &agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                let stripped_input = strip_redundant_sorts_below(graph, mapped_input)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: stripped_input,
                        ..agg
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn project_is_non_volatile(graph: &PlanGraph, project: &Project) -> bool {
    let mut i = 0usize;
    while i < project.items.len() {
        match &project.items[i] {
            SelectItem::Expression { expression, .. } => {
                if expr_is_volatile(graph, *expression) {
                    return false;
                }
            }
            _ => return false,
        }
        i += 1;
    }
    true
}

/// Removes fetch-less `Sort` nodes below an order-insensitive physical operator when removing the
/// sort preserves partitioning.
fn strip_redundant_sorts_below(graph: &mut PlanGraph, id: RelationId) -> PlanResult<RelationId> {
    let mut chain: Vec<RelationId> = Vec::new();
    let mut current = id;
    let mut found_sort = false;
    while let Some(relation) = graph.relation(current) {
        match &relation.kind {
            RelationKind::Sort(sort)
                if sort.fetch.is_none()
                    && (!sort.is_global || is_single_partition(graph, sort.input)) =>
            {
                found_sort = true;
                current = sort.input;
            }
            RelationKind::Project(project) if project_is_non_volatile(graph, project) => {
                chain.push(current);
                current = project.input;
            }
            RelationKind::Filter(filter) if !expr_is_volatile(graph, filter.predicate) => {
                chain.push(current);
                current = filter.input;
            }
            _ => break,
        }
    }
    if !found_sort {
        return Ok(id);
    }
    let mut rebuilt = current;
    let mut i = chain.len();
    while i > 0 {
        i -= 1;
        let Some(node) = graph.relation(chain[i]).cloned() else {
            break;
        };
        let new_kind = match node.kind {
            RelationKind::Project(project) => RelationKind::Project(Project {
                input: rebuilt,
                items: project.items,
            }),
            RelationKind::Filter(filter) => RelationKind::Filter(Filter {
                input: rebuilt,
                predicate: filter.predicate,
            }),
            _ => break,
        };
        rebuilt = graph.add_relation_detached(Relation {
            kind: new_kind,
            schema: node.schema,
            origin: node.origin,
        })?;
    }
    Ok(rebuilt)
}
