// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CommandId, Deferred, Expression, ExpressionKind, Origin, PlanGraph, Relation, RelationId,
    RelationKind, SiteId, SnapshotSelector, SurfaceRelationOp,
};

use crate::analysis::command::{
    has_command_requiring_target_before_scans, is_temp_view_schema_stub_allowed,
};
use crate::analysis::source::types::PendingSourceItem;

/// Counts the exact number of `SiteId` values allocated when importing `fragment` via
/// `import_plan_graph_fragment` (used to map each expanded view to its child scan sites).
pub fn count_fragment_sites(fragment: &PlanGraph) -> u32 {
    let expr_sites = count_expr_sites(fragment.expressions());
    let relation_sites = count_relation_sites(fragment.relations());
    expr_sites.saturating_add(relation_sites)
}

/// Collects all reachable pending scan site IDs in the graph (used to assign per-path view
/// ancestry after importing view fragments).
pub fn collect_reachable_scan_sites(graph: &PlanGraph) -> Vec<SiteId> {
    let reachable = graph.reachable_relations();
    let relations = graph.relations();
    let mut sites = Vec::new();
    let mut i = 0usize;
    while i < relations.len() {
        if i < reachable.len()
            && reachable[i]
            && let Some(site) = pending_scan_site(&relations[i])
        {
            sites.push(site);
        }
        i += 1;
    }
    sites
}

/// Collects all reachable scans, local relations, extensions, and command actions whose external
/// schema or source binding is still pending.
pub fn collect_pending_sources(graph: &PlanGraph) -> PlanResult<Vec<PendingSourceItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let defer_scans = has_command_requiring_target_before_scans(graph);
    let mut pending = Vec::new();
    let reachable_commands = graph.reachable_commands();
    for (i, command) in graph.commands().iter().enumerate() {
        if i < reachable_commands.len()
            && reachable_commands[i]
            && !command.schema.is_ready()
            && let Some(site) = command.site()
        {
            pending.push(PendingSourceItem::Command {
                command: CommandId(i as u32),
                site,
            });
        }
    }
    if defer_scans && !pending.is_empty() {
        return Ok(pending);
    }
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && let Some(item) = pending_source_from_relation(graph, RelationId(i as u32), relation)
        {
            pending.push(item);
        }
    }
    Ok(pending)
}

fn count_expr_sites(expressions: &[Expression]) -> u32 {
    let mut count = 0u32;
    let mut i = 0usize;
    while i < expressions.len() {
        if matches!(expressions[i].kind, ExpressionKind::FunctionCall(_)) {
            count = count.saturating_add(1);
        }
        i += 1;
    }
    count
}

fn count_relation_sites(relations: &[Relation]) -> u32 {
    let mut count = 0u32;
    let mut i = 0usize;
    while i < relations.len() {
        let delta = if is_site_relation(&relations[i]) {
            1
        } else {
            0
        };
        count = count.saturating_add(delta);
        i += 1;
    }
    count
}

fn is_site_relation(relation: &Relation) -> bool {
    matches!(
        relation.kind,
        RelationKind::Scan(_)
            | RelationKind::LocalRelation(_)
            | RelationKind::Extension(_)
            | RelationKind::SurfaceOp(
                SurfaceRelationOp::Pivot(_)
                    | SurfaceRelationOp::StatSummary { .. }
                    | SurfaceRelationOp::StatDescribe { .. }
                    | SurfaceRelationOp::StatCrosstab { .. }
            )
    )
}

fn pending_scan_site(relation: &Relation) -> Option<SiteId> {
    match &relation.kind {
        RelationKind::Scan(scan) => {
            if scan.source.is_pending() {
                Some(scan.site)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn pending_source_from_relation(
    graph: &PlanGraph,
    id: RelationId,
    relation: &Relation,
) -> Option<PendingSourceItem> {
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Pending(syntax) = &scan.source else {
                return None;
            };
            let selector = match &scan.snapshot {
                Deferred::Pending(selector) => selector.clone(),
                Deferred::Ready(_) => SnapshotSelector::Latest,
            };
            let use_temp_view_schema_stub = is_temp_view_schema_stub_allowed(graph, scan.site);
            Some(PendingSourceItem::Scan {
                relation: id,
                site: scan.site,
                syntax: syntax.clone(),
                selector,
                use_temp_view_schema_stub,
            })
        }
        RelationKind::LocalRelation(local) => {
            if relation.schema.is_ready() {
                None
            } else {
                Some(PendingSourceItem::LocalRelation {
                    relation: id,
                    site: local.site,
                    binding_id: local.binding_id,
                })
            }
        }
        RelationKind::Extension(ext) => {
            if relation.schema.is_ready() {
                None
            } else {
                Some(PendingSourceItem::Extension {
                    relation: id,
                    site: ext.site,
                    kind: ext.kind,
                    payload_id: ext.payload_id,
                })
            }
        }
        _ => None,
    }
}
