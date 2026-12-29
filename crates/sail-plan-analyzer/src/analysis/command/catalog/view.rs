// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{
    CatalogCommand, CommandId, CommandKind, PlanGraph, PlanRoot, RelationId, RelationKind, SiteId,
};

fn unwrap_explain_command(graph: &PlanGraph, start: CommandId) -> Option<CommandId> {
    let mut current = start;
    let mut steps = 0usize;
    let limit = graph.commands().len();
    while steps <= limit {
        let cmd = graph.command(current)?;
        match &cmd.kind {
            CommandKind::Explain(explain) => match explain.target {
                PlanRoot::Command(inner) => {
                    current = inner;
                    steps += 1;
                }
                PlanRoot::Relation(_) => return None,
            },
            _ => return Some(current),
        }
    }
    None
}

fn is_temp_view_owner(graph: &PlanGraph) -> bool {
    let PlanRoot::Command(root_cmd) = graph.root() else {
        return false;
    };
    let Some(owner_id) = unwrap_explain_command(graph, root_cmd) else {
        return false;
    };
    match graph.command(owner_id) {
        Some(cmd) => matches!(
            cmd.kind,
            CommandKind::Catalog(CatalogCommand::CreateTemporaryView(_))
        ),
        None => false,
    }
}

fn sample_input_of_relation(graph: &PlanGraph, id: RelationId) -> Option<RelationId> {
    let relation = graph.relation(id)?;
    match &relation.kind {
        RelationKind::Sample(sample) => Some(sample.input),
        _ => None,
    }
}

fn is_scan_site_relation(graph: &PlanGraph, id: RelationId, site: SiteId) -> bool {
    let Some(relation) = graph.relation(id) else {
        return false;
    };
    match &relation.kind {
        RelationKind::Scan(scan) => scan.site == site,
        _ => false,
    }
}

fn is_scan_site_sampled(graph: &PlanGraph, site: SiteId) -> bool {
    let len = graph.relations().len();
    let mut i = 0usize;
    while i < len {
        if let Some(child_id) = sample_input_of_relation(graph, RelationId(i as u32))
            && is_scan_site_relation(graph, child_id, site)
        {
            return true;
        }
        i += 1;
    }
    false
}

/// Determines whether a scan at `site` may use the O(1) schema-only lookup path for nested
/// unified temporary views when validating a `CreateTemporaryView` body (including under
/// `EXPLAIN`).
pub fn is_temp_view_schema_stub_allowed(graph: &PlanGraph, site: SiteId) -> bool {
    is_temp_view_owner(graph) && !is_scan_site_sampled(graph, site)
}
