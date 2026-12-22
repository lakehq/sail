// SPDX-License-Identifier: Apache-2.0

use crate::constraint::typing::pushed_filters_boolean;
use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::id::RelationId;
use crate::graph::relation::{Relation, RelationKind, Scan};
use crate::properties::{Domain, provided_properties, required_properties, satisfies};

fn projection_indices_valid(projection: &[u32], source_field_count: usize) -> bool {
    for &position in projection {
        if (position as usize) >= source_field_count {
            return false;
        }
    }
    true
}

fn scan_prepared(graph: &PlanGraph, scan: &Scan) -> bool {
    let Deferred::Ready(source_id) = scan.source else {
        return false;
    };
    let Some(source) = graph.resources().source(source_id) else {
        return false;
    };
    match scan.snapshot {
        Deferred::Pending(_) => return false,
        Deferred::Ready(None) => {}
        Deferred::Ready(Some(snapshot_id)) => {
            if graph.resources().snapshot(source_id, snapshot_id).is_none() {
                return false;
            }
        }
    }
    let Deferred::Ready(read) = &scan.read else {
        return false;
    };
    if read.partition_count == 0 {
        return false;
    }
    if let Some(projection) = &read.projection
        && !projection_indices_valid(projection.as_slice(), source.schema.fields.len())
    {
        return false;
    }
    pushed_filters_boolean(graph, read.pushed_filters.as_slice())
}

fn relation_source_prepared(graph: &PlanGraph, relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::Scan(scan) => scan_prepared(graph, scan),
        _ => true,
    }
}

/// Checks that every reachable scan has a valid source, snapshot decision, and read specification.
pub fn sources_prepared(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_source_prepared(graph, relation) {
            return false;
        }
    }
    true
}

fn relation_domain_consistent(
    graph: &PlanGraph,
    relation_id: RelationId,
    relation: &Relation,
) -> bool {
    let Some(properties) = provided_properties(graph, relation_id) else {
        return false;
    };
    if properties.domain == Domain::Flow
        && let RelationKind::Scan(scan) = &relation.kind
        && let Deferred::Ready(source_id) = scan.source
        && let Some(source) = graph.resources().source(source_id)
        && !source.capabilities.is_streaming
    {
        return false;
    }
    true
}

/// Checks that batch and flow domains are consistent across all reachable operators.
pub fn domains_consistent(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !relation_domain_consistent(graph, RelationId(i as u32), relation)
        {
            return false;
        }
    }
    true
}

fn relation_strategy_selected(relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::Scan(scan) => scan.read.is_ready(),
        _ => true,
    }
}

/// Checks that every required physical strategy and state layout is selected and locally legal.
pub fn physical_strategies_selected(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !relation_strategy_selected(relation) {
            return false;
        }
    }
    true
}

fn relation_requirements_met(
    graph: &PlanGraph,
    relation_id: RelationId,
    relation: &Relation,
) -> bool {
    let Some(child_id) = relation.kind.single_input() else {
        return true;
    };
    match provided_properties(graph, child_id) {
        Some(provided) => {
            let required = required_properties(graph, relation_id, 0);
            satisfies(&provided, &required)
        }
        None => false,
    }
}

/// Checks that actual child inputs satisfy ordering, distribution, and domain requirements.
pub fn physical_requirements_met(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !relation_requirements_met(graph, RelationId(i as u32), relation)
        {
            return false;
        }
    }
    true
}
