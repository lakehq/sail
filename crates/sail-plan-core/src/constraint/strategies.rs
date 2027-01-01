// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::constraint::typing::are_pushed_filters_boolean;
use crate::graph::{Deferred, PlanGraph, Relation, RelationId, RelationKind, Scan};
use crate::properties::{
    Domain, is_requirement_satisfied, provided_properties, required_properties,
};
use crate::rule::Constraint;

/// Scans have valid sources, snapshot decisions, and read specifications.
pub struct SourcesPrepared;

impl Constraint for SourcesPrepared {
    fn holds(graph: &PlanGraph) -> bool {
        are_sources_prepared(graph)
    }
}

/// Batch and flow inputs match their consumers with explicit conversions.
pub struct DomainsConsistent;

impl Constraint for DomainsConsistent {
    fn holds(graph: &PlanGraph) -> bool {
        are_domains_consistent(graph)
    }
}

/// Every required strategy and state layout is locally legal.
pub struct PhysicalStrategiesSelected;

impl Constraint for PhysicalStrategiesSelected {
    fn holds(graph: &PlanGraph) -> bool {
        are_physical_strategies_selected(graph)
    }
}

/// Inputs meet ordering, distribution, and alignment requirements.
pub struct PhysicalRequirementsMet;

impl Constraint for PhysicalRequirementsMet {
    fn holds(graph: &PlanGraph) -> bool {
        are_physical_requirements_met(graph)
    }
}

/// Checks that every reachable scan has a valid source, snapshot decision, and read specification.
pub fn are_sources_prepared(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_relation_source_prepared(graph, relation) {
            return false;
        }
    }
    true
}

/// Checks that batch and flow domains are consistent across all reachable operators.
pub fn are_domains_consistent(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !is_relation_domain_consistent(graph, RelationId(i as u32), relation)
        {
            return false;
        }
    }
    true
}

/// Checks that every required physical strategy and state layout is selected and locally legal.
pub fn are_physical_strategies_selected(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] && !is_relation_strategy_selected(relation) {
            return false;
        }
    }
    true
}

/// Checks that actual child inputs satisfy ordering, distribution, and domain requirements.
pub fn are_physical_requirements_met(graph: &PlanGraph) -> bool {
    if !graph.is_valid_storage() {
        return false;
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && !are_relation_requirements_met(graph, RelationId(i as u32), relation)
        {
            return false;
        }
    }
    true
}

fn is_relation_source_prepared(graph: &PlanGraph, relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::Scan(scan) => is_scan_prepared(graph, scan),
        _ => true,
    }
}

fn is_scan_prepared(graph: &PlanGraph, scan: &Scan) -> bool {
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
        && !are_projection_indices_valid(projection.as_slice(), source.schema.fields.len())
    {
        return false;
    }
    are_pushed_filters_boolean(graph, read.pushed_filters.as_slice())
}

fn are_projection_indices_valid(projection: &[u32], source_field_count: usize) -> bool {
    for &position in projection {
        if (position as usize) >= source_field_count {
            return false;
        }
    }
    true
}

fn is_relation_domain_consistent(graph: &PlanGraph, id: RelationId, relation: &Relation) -> bool {
    let Some(properties) = provided_properties(graph, id) else {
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

fn is_relation_strategy_selected(relation: &Relation) -> bool {
    match &relation.kind {
        RelationKind::Scan(scan) => scan.read.is_ready(),
        RelationKind::Join(join) => join.strategy.is_ready(),
        _ => true,
    }
}

fn are_relation_requirements_met(graph: &PlanGraph, id: RelationId, relation: &Relation) -> bool {
    let mut inputs = Vec::new();
    relation.kind.push_inputs(&mut inputs);
    for (idx, child_id) in inputs.into_iter().enumerate() {
        match provided_properties(graph, child_id) {
            Some(provided) => {
                let required = required_properties(graph, id, idx as u32);
                if !is_requirement_satisfied(&provided, &required) {
                    return false;
                }
            }
            None => return false,
        }
    }
    true
}
