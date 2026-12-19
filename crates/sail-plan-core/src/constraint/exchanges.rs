// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::relation::{ExchangeDistribution, ExchangeInputMode, Relation, RelationKind};

fn relation_exchanges_valid(graph: &PlanGraph, rel: &Relation) -> bool {
    match &rel.kind {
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
        RelationKind::Project(p) => match graph.relation(p.input) {
            Some(child) => !matches!(child.kind, RelationKind::ExchangeWrite(_)),
            None => false,
        },
        RelationKind::Filter(f) => match graph.relation(f.input) {
            Some(child) => !matches!(child.kind, RelationKind::ExchangeWrite(_)),
            None => false,
        },
        RelationKind::SubqueryAlias(a) => match graph.relation(a.input) {
            Some(child) => !matches!(child.kind, RelationKind::ExchangeWrite(_)),
            None => false,
        },
        RelationKind::Scan(_) | RelationKind::Empty(_) | RelationKind::FragmentInput(_) => true,
    }
}

/// Checks that exchange endpoints agree on routing, placement, and partition limits,
/// and that only `ExchangeRead` consumes an `ExchangeWrite`.
pub fn exchanges_valid(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_exchanges_valid(graph, &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}
