// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{ExpressionId, Origin, PlanGraph, RelationId, SymbolId, WindowSpec};

use crate::analysis::bind_scopes::worklist::LexicalScope;
use crate::analysis::source::import_plan_graph_fragment;

/// Clones a relation subgraph within `graph`, assigning fresh `SiteId` values to scans and calls so
/// repeated CTE / `WithRelations` references remain independent.
pub(crate) fn clone_relation_with_fresh_sites(
    graph: &mut PlanGraph,
    root: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut snapshot = graph.clone();
    snapshot.set_relation_root(root)?;
    let compacted = snapshot.compact()?;
    import_plan_graph_fragment(graph, &compacted, origin)
}

pub(crate) fn find_mapped_relation(
    map: &[(RelationId, RelationId)],
    target: RelationId,
) -> RelationId {
    for &(from, to) in map {
        if from == target {
            return to;
        }
    }
    target
}

pub(crate) fn find_mapped_relations(
    map: &[(RelationId, RelationId)],
    targets: &[RelationId],
) -> Vec<RelationId> {
    let mut out = Vec::with_capacity(targets.len());
    for &target in targets {
        out.push(find_mapped_relation(map, target));
    }
    out
}

pub(crate) fn has_duplicate_window_name(
    graph: &PlanGraph,
    windows: &[(SymbolId, WindowSpec)],
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0;
    while i < windows.len() && !found {
        if window_name_repeats_after(graph, windows, i, case_sensitive) {
            found = true;
        }
        i += 1;
    }
    found
}

#[expect(clippy::needless_as_bytes)]
pub(crate) fn resolve_placeholder_param(
    graph: &PlanGraph,
    scope: &LexicalScope,
    next_positional: &mut usize,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let text = graph.require_symbol(name, origin)?;
    if text == "?" || text.as_bytes().is_empty() {
        let idx = *next_positional;
        *next_positional += 1;
        if idx >= scope.positional_params.len() {
            return Err(PlanError::UnsupportedSyntax { origin });
        }
        return Ok(scope.positional_params[idx]);
    }
    let stripped = strip_param_prefix_bytes(text.as_bytes());
    if let Some(pos) = parse_positive_index_bytes(stripped) {
        let idx = pos - 1;
        if idx < scope.positional_params.len() {
            return Ok(scope.positional_params[idx]);
        }
    }
    match scope.find_named_param_by_bytes(graph, stripped) {
        Some(expr) => Ok(expr),
        None => Err(PlanError::UnsupportedSyntax { origin }),
    }
}

pub(crate) fn strip_param_prefix_bytes(bytes: &[u8]) -> &[u8] {
    if bytes.is_empty() {
        return bytes;
    }
    if bytes[0] == b'$' || bytes[0] == b':' {
        &bytes[1..]
    } else {
        bytes
    }
}

pub(crate) fn bytes_match(a: &[u8], b: &[u8], case_sensitive: bool) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if case_sensitive {
            if a[i] != b[i] {
                return false;
            }
        } else if ascii_lower_byte(a[i]) != ascii_lower_byte(b[i]) {
            return false;
        }
        i += 1;
    }
    true
}

fn window_name_repeats_after(
    graph: &PlanGraph,
    windows: &[(SymbolId, WindowSpec)],
    index: usize,
    case_sensitive: bool,
) -> bool {
    let target = windows[index].0;
    let mut found = false;
    let mut j = index + 1;
    while j < windows.len() && !found {
        if graph
            .symbols()
            .matches(target, windows[j].0, case_sensitive)
        {
            found = true;
        }
        j += 1;
    }
    found
}

#[expect(clippy::manual_range_contains)]
fn parse_positive_index_bytes(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() {
        return None;
    }
    let mut acc = 0usize;
    let mut valid = true;
    let mut i = 0;
    while i < bytes.len() && valid {
        let b = bytes[i];
        if b < b'0' || b > b'9' {
            valid = false;
        } else {
            let digit = (b - b'0') as usize;
            match acc.checked_mul(10).and_then(|v| v.checked_add(digit)) {
                Some(next) => acc = next,
                None => valid = false,
            }
        }
        i += 1;
    }
    if !valid || acc == 0 { None } else { Some(acc) }
}

#[expect(clippy::manual_range_contains)]
fn ascii_lower_byte(b: u8) -> u8 {
    if b >= b'A' && b <= b'Z' { b + 32 } else { b }
}
