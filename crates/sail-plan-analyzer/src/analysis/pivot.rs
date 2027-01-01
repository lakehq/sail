// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, Origin, PivotSyntax, PlanGraph, RelationId, RelationKind,
    ResolvedPivotData, ResolvedPivotValue, SiteId, SurfaceRelationOp, SymbolId, SymbolTable,
    TypedValue, ValueId, ValueStore,
};
use sail_plan_macro::rule;

use crate::analysis::source::{
    remap_data_type_table, remap_symbol_table, remap_typed_value, remap_value_store,
    require_mapped_data_type, require_mapped_symbol,
};

/// Pending `Pivot` relation awaiting schema, type, and value discovery before desugaring.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PendingPivotItem {
    pub relation: RelationId,
    pub site: SiteId,
    pub origin: Origin,
}

/// Self-contained portable pivot resolution payload returned by the service.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExternalPivotResolution {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub values: ValueStore,
    pub pivot_col_types: Vec<DataTypeId>,
    pub aggregate_names: Vec<SymbolId>,
    pub uses_pivot_first: bool,
    pub pivot_values: Vec<ResolvedPivotValue>,
}

/// One resolved pivot answer paired with its target relation and site.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct ResolvedPivotEntry {
    pub relation: RelationId,
    pub site: SiteId,
    pub resolution: ExternalPivotResolution,
}

/// Collects reachable pending `Pivot` relations whose input subgraphs contain no unresolved inner
/// `Pivot` relations, proceeding bottom-up by dependency order.
pub fn collect_pending_pivots(graph: &PlanGraph) -> PlanResult<Vec<PendingPivotItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let reachable = graph.reachable_relations();
    let relations = graph.relations();
    let mut has_pending_pivot = vec![false; relations.len()];
    let mut ready = Vec::new();
    let mut i = 0usize;
    while i < relations.len() {
        if i < reachable.len() && reachable[i] {
            step_collect_pending_pivot(
                graph,
                RelationId(i as u32),
                &relations[i].kind,
                relations[i].origin,
                has_pending_pivot.as_mut_slice(),
                &mut ready,
            );
        }
        i += 1;
    }
    Ok(ready)
}

/// Imports validated external pivot resolutions into pending `PivotSyntax` nodes.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct ImportResolvedPivots {
    pub resolved: Vec<ResolvedPivotEntry>,
}

impl ImportResolvedPivots {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut i = 0usize;
        while i < self.resolved.len() {
            import_resolved_pivot(&mut graph, &self.resolved[i])?;
            i += 1;
        }
        Ok(graph)
    }
}

fn step_collect_pending_pivot(
    graph: &PlanGraph,
    id: RelationId,
    kind: &RelationKind,
    origin: Origin,
    has_pending_pivot: &mut [bool],
    ready: &mut Vec<PendingPivotItem>,
) {
    let idx = id.0 as usize;
    let child_pending = any_input_has_pending_pivot(graph, kind, has_pending_pivot);
    let self_pending = match kind {
        RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(pivot)) => {
            if pivot.resolved.is_pending() {
                Some(pivot.site)
            } else {
                None
            }
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatSummary { site, resolved, .. }) => {
            if resolved.is_pending() {
                Some(*site)
            } else {
                None
            }
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatDescribe { site, resolved, .. }) => {
            if resolved.is_pending() {
                Some(*site)
            } else {
                None
            }
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatCrosstab { site, resolved, .. }) => {
            if resolved.is_pending() {
                Some(*site)
            } else {
                None
            }
        }
        _ => None,
    };
    has_pending_pivot[idx] = child_pending || self_pending.is_some();
    if let Some(site) = self_pending
        && !child_pending
    {
        ready.push(PendingPivotItem {
            relation: id,
            site,
            origin,
        });
    }
}

fn any_input_has_pending_pivot(
    graph: &PlanGraph,
    kind: &RelationKind,
    has_pending_pivot: &[bool],
) -> bool {
    let mut inputs = Vec::new();
    kind.push_inputs(&mut inputs);
    for input in inputs {
        let idx = input.0 as usize;
        if idx < has_pending_pivot.len() && has_pending_pivot[idx] {
            return true;
        }
    }
    any_subquery_has_pending_pivot(graph, kind, has_pending_pivot)
}

fn any_subquery_has_pending_pivot(
    graph: &PlanGraph,
    kind: &RelationKind,
    has_pending_pivot: &[bool],
) -> bool {
    let mut stack = Vec::new();
    kind.push_root_expressions(&mut stack);
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(expr_id) = stack.pop() {
        let e_idx = expr_id.0 as usize;
        if e_idx >= visited.len() || visited[e_idx] {
            continue;
        }
        visited[e_idx] = true;
        let Some(expr) = graph.expression(expr_id) else {
            continue;
        };
        let mut subqueries = Vec::new();
        expr.push_subquery_relations(&mut subqueries);
        if any_subquery_in_list_pending(subqueries.as_slice(), has_pending_pivot) {
            return true;
        }
        expr.push_children(&mut stack);
    }
    false
}

fn any_subquery_in_list_pending(subqueries: &[RelationId], has_pending_pivot: &[bool]) -> bool {
    let mut i = 0usize;
    while i < subqueries.len() {
        let s_idx = subqueries[i].0 as usize;
        if s_idx < has_pending_pivot.len() && has_pending_pivot[s_idx] {
            return true;
        }
        i += 1;
    }
    false
}

fn is_valid_pending_pivot(pivot: &PivotSyntax, site: SiteId) -> bool {
    if pivot.site != site {
        return false;
    }
    pivot.resolved.is_pending()
}

fn import_resolved_pivot(graph: &mut PlanGraph, entry: &ResolvedPivotEntry) -> PlanResult<()> {
    let res = &entry.resolution;
    let symbol_map = remap_symbol_table(graph, &res.symbols)?;
    let type_map = remap_data_type_table(graph, res.data_types.as_slice(), symbol_map.as_slice())?;
    let value_map = remap_value_store(graph, &res.values, symbol_map.as_slice())?;

    let pivot_col_types =
        remap_pivot_col_types(res.pivot_col_types.as_slice(), type_map.as_slice())?;
    let aggregate_names =
        remap_pivot_agg_names(res.aggregate_names.as_slice(), symbol_map.as_slice())?;
    let values = remap_resolved_pivot_values(
        res.pivot_values.as_slice(),
        symbol_map.as_slice(),
        type_map.as_slice(),
        value_map.as_slice(),
    )?;

    let Some(relation) = graph.relation_mut(entry.relation) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let origin = relation.origin;
    match &mut relation.kind {
        RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(pivot)) => {
            if !is_valid_pending_pivot(pivot, entry.site) {
                return Err(PlanError::InvalidResponse { origin });
            }
            pivot.resolved = Deferred::Ready(ResolvedPivotData {
                pivot_col_types,
                aggregate_names,
                uses_pivot_first: res.uses_pivot_first,
                values,
            });
            Ok(())
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatSummary { site, resolved, .. })
        | RelationKind::SurfaceOp(SurfaceRelationOp::StatDescribe { site, resolved, .. }) => {
            if *site != entry.site
                || !resolved.is_pending()
                || aggregate_names.len() != pivot_col_types.len()
            {
                return Err(PlanError::InvalidResponse { origin });
            }
            let mut cols = Vec::with_capacity(aggregate_names.len());
            let mut i = 0usize;
            while i < aggregate_names.len() {
                cols.push((aggregate_names[i], pivot_col_types[i]));
                i += 1;
            }
            *resolved = Deferred::Ready(cols);
            Ok(())
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatCrosstab { site, resolved, .. }) => {
            if *site != entry.site || !resolved.is_pending() {
                return Err(PlanError::InvalidResponse { origin });
            }
            *resolved = Deferred::Ready(aggregate_names);
            Ok(())
        }
        _ => Err(PlanError::InvalidResponse { origin }),
    }
}

fn remap_pivot_col_types(
    types: &[DataTypeId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut out = Vec::with_capacity(types.len());
    let mut i = 0usize;
    while i < types.len() {
        out.push(require_mapped_data_type(types[i], type_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_pivot_agg_names(names: &[SymbolId], symbol_map: &[SymbolId]) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(names.len());
    let mut i = 0usize;
    while i < names.len() {
        out.push(require_mapped_symbol(names[i], symbol_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_resolved_pivot_values(
    values: &[ResolvedPivotValue],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<ResolvedPivotValue>> {
    let mut out = Vec::with_capacity(values.len());
    for pivot_value in values {
        let alias = require_mapped_symbol(pivot_value.alias, symbol_map)?;
        let mapped_values =
            remap_pivot_typed_values(pivot_value.values.as_slice(), type_map, value_map)?;
        out.push(ResolvedPivotValue {
            values: mapped_values,
            alias,
        });
    }
    Ok(out)
}

fn remap_pivot_typed_values(
    values: &[TypedValue],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<TypedValue>> {
    let mut out = Vec::with_capacity(values.len());
    for &typed_value in values {
        out.push(remap_typed_value(typed_value, type_map, value_map)?);
    }
    Ok(out)
}
