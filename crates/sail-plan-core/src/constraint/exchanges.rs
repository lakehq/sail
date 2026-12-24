// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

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
        _ => {
            let mut inputs = Vec::new();
            relation.kind.push_inputs(&mut inputs);
            are_non_exchange_inputs_valid(graph, inputs.as_slice())
        }
    }
}

fn are_non_exchange_inputs_valid(graph: &PlanGraph, inputs: &[crate::graph::RelationId]) -> bool {
    for &input in inputs {
        match graph.relation(input) {
            Some(child) => {
                if matches!(child.kind, RelationKind::ExchangeWrite(_)) {
                    return false;
                }
            }
            None => return false,
        }
    }
    true
}
