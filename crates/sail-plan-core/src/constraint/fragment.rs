// SPDX-License-Identifier: Apache-2.0

use crate::graph::deferred::Deferred;
use crate::graph::fragment::PlanFragment;
use crate::graph::relation::{Relation, RelationKind};

fn relation_fragment_closed(fragment: &PlanFragment, relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::ExchangeWrite(_) | RelationKind::ExchangeRead(_) => false,
        RelationKind::FragmentInput(input_id) => {
            let Some(declared) = fragment.inputs.get(input_id.0 as usize) else {
                return false;
            };
            if declared.id != *input_id {
                return false;
            }
            match &relation.schema {
                Deferred::Ready(schema) => schema == &declared.schema,
                Deferred::Pending(_) => false,
            }
        }
        RelationKind::Scan(scan) => {
            scan.source.is_ready() && scan.snapshot.is_ready() && scan.read.is_ready()
        }
        _ => true,
    }
}

/// Checks `FragmentClosed`: an execution fragment has valid storage, no exchange nodes,
/// no pending choices, and every `FragmentInput` leaf matches a declared fragment input.
pub fn fragment_closed(fragment: &PlanFragment) -> bool {
    if !fragment.graph.validate_storage() {
        return false;
    }
    let reachable = fragment.graph.reachable_relations();
    for (i, relation) in fragment.graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_fragment_closed(fragment, relation) {
            return false;
        }
    }
    true
}

/// Checks `ParametersBound` for a fragment.
pub fn parameters_bound(fragment: &PlanFragment) -> bool {
    fragment.graph.validate_storage()
}
