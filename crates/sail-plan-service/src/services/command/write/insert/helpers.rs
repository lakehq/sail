// SPDX-License-Identifier: Apache-2.0

use sail_common::table::SaveMode;
use sail_plan_core::graph::{
    ColumnMapping, Deferred, Insert, InsertMode, PlanGraph, RelationId, RelationKind, SourceSyntax,
    WriteSaveMode,
};

use crate::error::PlanServiceResult;
use crate::services::command::symbol_strings;
use crate::services::command::write::insert::sink::PlannedInsertMode;

pub(crate) fn write_save_mode_to_save_mode(mode: WriteSaveMode) -> SaveMode {
    match mode {
        WriteSaveMode::Append => SaveMode::Append,
        WriteSaveMode::Overwrite => SaveMode::Overwrite,
        WriteSaveMode::ErrorIfExists => SaveMode::ErrorIfExists,
        WriteSaveMode::IgnoreIfExists => SaveMode::IgnoreIfExists,
    }
}

pub(crate) fn build_sql_planned_insert_mode(
    graph: &PlanGraph,
    cmd: &Insert,
) -> PlanServiceResult<PlannedInsertMode> {
    Ok(match &cmd.mode {
        InsertMode::Append => match &cmd.input.mapping {
            ColumnMapping::ByPosition => PlannedInsertMode::InsertByPosition { overwrite: false },
            ColumnMapping::ByName => PlannedInsertMode::InsertByName { overwrite: false },
            ColumnMapping::ByColumns(cols) => PlannedInsertMode::InsertByColumns {
                columns: symbol_strings(graph, cols)?,
                overwrite: false,
            },
        },
        InsertMode::Overwrite | InsertMode::OverwritePartitions => match &cmd.input.mapping {
            ColumnMapping::ByPosition => PlannedInsertMode::InsertByPosition { overwrite: true },
            ColumnMapping::ByName => PlannedInsertMode::InsertByName { overwrite: true },
            ColumnMapping::ByColumns(cols) => PlannedInsertMode::InsertByColumns {
                columns: symbol_strings(graph, cols)?,
                overwrite: true,
            },
        },
        InsertMode::ReplaceWhere(_) => PlannedInsertMode::Replace,
        InsertMode::ReplaceOn(_) => PlannedInsertMode::ReplaceOn {
            by_name: matches!(cmd.input.mapping, ColumnMapping::ByName),
        },
        InsertMode::ReplaceUsing(replace) => PlannedInsertMode::ReplaceUsing {
            columns: symbol_strings(graph, &replace.columns)?,
            by_name: matches!(cmd.input.mapping, ColumnMapping::ByName),
        },
    })
}

pub(crate) fn extract_source_qualifier_in_graph(
    graph: &PlanGraph,
    start: RelationId,
) -> Option<String> {
    let mut cur = start;
    let mut visited = vec![false; graph.relations().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return None;
        }
        visited[idx] = true;
        let relation = graph.relation(cur)?;
        match &relation.kind {
            RelationKind::WithRelations(w) => cur = w.root,
            RelationKind::SubqueryAlias(s) => {
                return graph.symbols().get(s.alias).map(ToString::to_string);
            }
            RelationKind::Scan(scan) => {
                return match &scan.source {
                    Deferred::Pending(SourceSyntax::NamedTable { name, .. }) => name
                        .last()
                        .and_then(|s| graph.symbols().get(*s).map(ToString::to_string)),
                    Deferred::Ready(src_id) => graph.resources().source(*src_id).and_then(|s| {
                        let ident = graph.symbols().get(s.key.identifier)?;
                        ident.rsplit('.').next().map(ToString::to_string)
                    }),
                    _ => None,
                };
            }
            RelationKind::Project(p) => cur = p.input,
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::Sort(s) => cur = s.input,
            RelationKind::Limit(l) => cur = l.input,
            RelationKind::Tail(t) => cur = t.input,
            RelationKind::Distinct(d) => cur = d.input,
            RelationKind::Sample(s) => cur = s.input,
            RelationKind::Hint(h) => cur = h.input,
            RelationKind::Repartition(r) => cur = r.input,
            RelationKind::PlanIdScope(p) => cur = p.input,
            RelationKind::WithCtes(w) => cur = w.input,
            RelationKind::WithParameters(w) => cur = w.input,
            RelationKind::NamedWindows(w) => cur = w.input,
            _ => return None,
        }
    }
}
