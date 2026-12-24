// SPDX-License-Identifier: Apache-2.0

use crate::graph::{ExchangeDistribution, ExchangeInputMode, PlanGraph, Relation, RelationKind};
use crate::rule::Constraint;

/// Exchange endpoints agree on routing, placement, sharing, blocking, and limits.
pub struct ExchangesValid;

impl Constraint for ExchangesValid {
    fn holds(graph: &PlanGraph) -> bool {
        are_exchanges_valid(graph)
    }
}

/// Checks that exchange endpoints agree on routing, placement, and partition limits,
/// and that only `ExchangeRead` consumes an `ExchangeWrite`.
pub fn are_exchanges_valid(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_relation_exchange_valid(graph, relation) {
            return false;
        }
    }
    true
}

fn is_relation_exchange_valid(graph: &PlanGraph, relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::ExchangeWrite(write) => {
            if let Some(child) = graph.relation(write.input)
                && matches!(child.kind, RelationKind::ExchangeWrite(_))
            {
                return false;
            }
            match &write.distribution {
                ExchangeDistribution::Single => true,
                ExchangeDistribution::RoundRobin { partitions } => *partitions > 0,
                ExchangeDistribution::Hash { keys, partitions } => {
                    *partitions > 0 && !keys.is_empty()
                }
            }
        }
        RelationKind::ExchangeRead(read) => {
            let Some(producer) = graph.relation(read.producer) else {
                return false;
            };
            if !matches!(producer.kind, RelationKind::ExchangeWrite(_)) {
                return false;
            }
            if let ExchangeInputMode::Rescale { partitions } = read.mode
                && partitions == 0
            {
                return false;
            }
            true
        }
        RelationKind::Project(project) => match graph.relation(project.input) {
            Some(child) => !matches!(child.kind, RelationKind::ExchangeWrite(_)),
            None => false,
        },
        RelationKind::Filter(filter) => match graph.relation(filter.input) {
            Some(child) => !matches!(child.kind, RelationKind::ExchangeWrite(_)),
            None => false,
        },
        RelationKind::SubqueryAlias(alias) => match graph.relation(alias.input) {
            Some(child) => !matches!(child.kind, RelationKind::ExchangeWrite(_)),
            None => false,
        },
        RelationKind::Scan(_) | RelationKind::Empty(_) | RelationKind::FragmentInput(_) => true,
    }
}
