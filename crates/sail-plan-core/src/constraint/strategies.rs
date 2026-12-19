// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::data_type::{DataType, Field};
use crate::graph::deferred::Deferred;
use crate::graph::id::{ExpressionId, RelationId};
use crate::graph::relation::{PushedFilter, Relation, RelationKind, Scan};
use crate::properties::{Domain, provided_properties, required_properties, satisfies};

fn expr_ready_field(graph: &PlanGraph, id: ExpressionId) -> Option<&Field> {
    let expr = graph.expression(id)?;
    expr.field.as_ready()
}

fn projection_indices_valid(proj: &[u32], source_field_count: usize) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < proj.len() && ok {
        if (proj[i] as usize) >= source_field_count {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn pushed_filter_is_boolean(graph: &PlanGraph, pf: &PushedFilter) -> bool {
    match expr_ready_field(graph, pf.expr) {
        Some(field) => graph.data_type(field.data_type) == Some(&DataType::Boolean),
        None => false,
    }
}

fn scan_pushed_filters_boolean(graph: &PlanGraph, filters: &[PushedFilter]) -> bool {
    let mut i: usize = 0;
    let mut ok = true;
    while i < filters.len() && ok {
        if !pushed_filter_is_boolean(graph, &filters[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn scan_prepared(graph: &PlanGraph, scan: &Scan) -> bool {
    let Deferred::Ready(sid) = scan.source else {
        return false;
    };
    let Some(source_def) = graph.resources().source(sid) else {
        return false;
    };
    match scan.snapshot {
        Deferred::Pending(_) => return false,
        Deferred::Ready(None) => {}
        Deferred::Ready(Some(snap_id)) => {
            if graph.resources().snapshot(sid, snap_id).is_none() {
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
    if let Some(proj) = &read.projection
        && !projection_indices_valid(proj.as_slice(), source_def.schema.fields.len())
    {
        return false;
    }
    scan_pushed_filters_boolean(graph, read.pushed_filters.as_slice())
}

fn relation_source_prepared(graph: &PlanGraph, rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::Scan(scan) => scan_prepared(graph, scan),
        _ => true,
    }
}

/// Checks that every reachable scan has a valid source, snapshot decision, and read specification.
pub fn sources_prepared(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_source_prepared(graph, &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn relation_domain_consistent(graph: &PlanGraph, rid: RelationId, rel: &Relation) -> bool {
    let Some(props) = provided_properties(graph, rid) else {
        return false;
    };
    if props.domain == Domain::Flow
        && let RelationKind::Scan(scan) = &rel.kind
        && let Deferred::Ready(sid) = scan.source
        && let Some(src) = graph.resources().source(sid)
        && !src.capabilities.is_streaming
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
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_domain_consistent(graph, RelationId(ridx as u32), &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn relation_strategy_selected(rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::Scan(scan) => scan.read.is_ready(),
        _ => true,
    }
}

/// Checks that every required physical strategy and state layout is selected and locally legal.
pub fn physical_strategies_selected(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_strategy_selected(&rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}

fn relation_requirements_met(graph: &PlanGraph, rid: RelationId, rel: &Relation) -> bool {
    let child_id = match &rel.kind {
        RelationKind::Project(p) => Some(p.input),
        RelationKind::Filter(f) => Some(f.input),
        RelationKind::SubqueryAlias(a) => Some(a.input),
        RelationKind::ExchangeWrite(w) => Some(w.input),
        RelationKind::ExchangeRead(r) => Some(r.producer),
        RelationKind::Scan(_) | RelationKind::Empty(_) | RelationKind::FragmentInput(_) => None,
    };
    match child_id {
        None => true,
        Some(cid) => match provided_properties(graph, cid) {
            Some(provided) => {
                let required = required_properties(graph, rid, 0);
                satisfies(&provided, &required)
            }
            None => false,
        },
    }
}

/// Checks that actual child inputs satisfy ordering, distribution, and domain requirements.
pub fn physical_requirements_met(graph: &PlanGraph) -> bool {
    if !graph.validate_storage() {
        return false;
    }
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut ridx: usize = 0;
    let mut ok = true;
    while ridx < rels.len() && ok {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach && !relation_requirements_met(graph, RelationId(ridx as u32), &rels[ridx]) {
            ok = false;
        }
        ridx += 1;
    }
    ok
}
