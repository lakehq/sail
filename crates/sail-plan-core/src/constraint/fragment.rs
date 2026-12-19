// SPDX-License-Identifier: Apache-2.0

use crate::graph::deferred::Deferred;
use crate::graph::fragment::PlanFragment;
use crate::graph::relation::{Relation, RelationKind};

fn relation_fragment_closed(fragment: &PlanFragment, rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::ExchangeWrite(_) | RelationKind::ExchangeRead(_) => false,
        RelationKind::FragmentInput(fid) => {
            let idx = fid.0 as usize;
            if idx >= fragment.inputs.len() {
                return false;
            }
            let declared = &fragment.inputs[idx];
            if declared.id != *fid {
                return false;
            }
            match &rel.schema {
                Deferred::Ready(rel_schema) => rel_schema == &declared.schema,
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
    let rel_reach = fragment.graph.reachable_relations();
    let rels = fragment.graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_fragment_closed(fragment, &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

/// Checks `ParametersBound` for a fragment.
pub fn parameters_bound(fragment: &PlanFragment) -> bool {
    fragment.graph.validate_storage()
}
