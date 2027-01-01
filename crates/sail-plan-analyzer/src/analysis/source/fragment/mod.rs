// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::remap::{
    GraphIdMaps, RemapErrorKind, allocate_fresh_relation_site, clear_aggregate_slot_mapping,
    import_function_definitions, remap_expression_kind, remap_relation_kind, reset_pivot_resolved,
};
use sail_plan_core::graph::{
    CteId, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind, FunctionId, Origin,
    PlanGraph, PlanRoot, Relation, RelationId, RelationKind, SnapshotDefinition, SnapshotId,
    SnapshotKey, SourceDefinition, SourceId, SourceKey, SurfaceRelationOp, SymbolId, ValueId,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::source::helpers::{
    remap_data_type_table, remap_schema, remap_symbol_table, remap_value_store,
    require_mapped_symbol,
};

#[derive(Clone, Copy)]
struct FragmentImportContext<'a> {
    symbol_map: &'a [SymbolId],
    type_map: &'a [DataTypeId],
    value_map: &'a [ValueId],
    source_map: &'a [SourceId],
    snapshot_map: &'a [SnapshotId],
    function_map: &'a [FunctionId],
    cte_id_offset: u32,
    origin: Origin,
}

impl<'a> FragmentImportContext<'a> {
    fn id_maps(
        self,
        expr_map: &'a [Option<ExpressionId>],
        relation_map: &'a [Option<RelationId>],
    ) -> GraphIdMaps<'a> {
        GraphIdMaps {
            symbols: Some(self.symbol_map),
            data_types: Some(self.type_map),
            values: Some(self.value_map),
            functions: Some(self.function_map),
            sources: Some(self.source_map),
            snapshots: Some(self.snapshot_map),
            expressions: Some(expr_map),
            relations: Some(relation_map),
            error_kind: RemapErrorKind::Response,
        }
    }
}

/// Imports an entire self-contained `PlanGraph` fragment (for example, an expanded view) into
/// `graph`, remapping symbols, data types, values, resources, expressions, and relations with
/// fresh sites.
pub(crate) fn import_plan_graph_fragment(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    origin: Origin,
) -> PlanResult<RelationId> {
    if !fragment.is_valid_storage() {
        return Err(PlanError::InvalidResponse { origin });
    }
    let PlanRoot::Relation(fragment_root) = fragment.root() else {
        return Err(PlanError::InvalidResponse { origin });
    };
    let symbol_map = remap_symbol_table(graph, fragment.symbols())?;
    let type_map = remap_data_type_table(graph, fragment.data_types(), symbol_map.as_slice())?;
    let value_map = remap_value_store(graph, fragment.values(), symbol_map.as_slice())?;
    let source_map = import_fragment_sources(
        graph,
        fragment.resources().sources.as_slice(),
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;
    let snapshot_map = import_fragment_snapshots(
        graph,
        fragment.resources().snapshots.as_slice(),
        symbol_map.as_slice(),
        source_map.as_slice(),
    )?;
    let function_map = import_function_definitions(
        graph,
        fragment.resources().functions.as_slice(),
        symbol_map.as_slice(),
        RemapErrorKind::Response,
    )?;

    let cte_id_offset = next_cte_id_offset(graph);
    let ctx = FragmentImportContext {
        symbol_map: symbol_map.as_slice(),
        type_map: type_map.as_slice(),
        value_map: value_map.as_slice(),
        source_map: source_map.as_slice(),
        snapshot_map: snapshot_map.as_slice(),
        function_map: function_map.as_slice(),
        cte_id_offset,
        origin,
    };

    // Import relations and expressions in dependency order (interleaved pass for subqueries).
    let mut relation_map = vec![None; fragment.relations().len()];
    let mut expression_map = vec![None; fragment.expressions().len()];
    import_fragment_nodes(
        graph,
        fragment,
        ctx,
        relation_map.as_mut_slice(),
        expression_map.as_mut_slice(),
    )?;
    require_mapped_relation(relation_map.as_slice(), fragment_root, origin)
}

fn next_cte_id_offset(graph: &PlanGraph) -> u32 {
    let mut next_id = 0u32;
    let relations = graph.relations();
    let mut i = 0usize;
    while i < relations.len() {
        let cte_id = match &relations[i].kind {
            RelationKind::SharedCteRef(cte) => Some(cte.id.0),
            _ => None,
        };
        if let Some(id) = cte_id {
            let candidate = id.saturating_add(1);
            if candidate > next_id {
                next_id = candidate;
            }
        }
        i += 1;
    }
    next_id
}

fn import_expression(
    graph: &mut PlanGraph,
    expr: &Expression,
    ctx: FragmentImportContext<'_>,
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Expression> {
    let origin = if expr.origin.id.is_some() {
        expr.origin
    } else {
        ctx.origin
    };
    let maps = ctx.id_maps(expr_map, relation_map);
    let mut kind = remap_expression_kind(&expr.kind, maps, origin)?;
    if let ExpressionKind::FunctionCall(call) = &mut kind {
        call.site = graph.allocate_site_id()?;
    }
    Ok(Expression::new(kind, origin))
}

fn import_relation(
    graph: &mut PlanGraph,
    relation: &Relation,
    ctx: FragmentImportContext<'_>,
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Relation> {
    let origin = if relation.origin.id.is_some() {
        relation.origin
    } else {
        ctx.origin
    };
    if matches!(
        relation.kind,
        RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_)
            | RelationKind::PartitionedTopK(_)
            | RelationKind::LocalLimit(_)
            | RelationKind::Buffer(_)
            | RelationKind::Cooperative(_)
            | RelationKind::OutputRequirement(_)
    ) {
        return Err(PlanError::InvalidResponse { origin });
    }
    let maps = ctx.id_maps(expr_map, relation_map);
    let mut kind = remap_relation_kind(&relation.kind, maps, origin)?;
    allocate_fresh_relation_site(graph, &mut kind)?;
    clear_aggregate_slot_mapping(&mut kind);
    reset_pivot_resolved(&mut kind);
    match &mut kind {
        RelationKind::SharedCteRef(cte) => {
            cte.id = CteId(cte.id.0.saturating_add(ctx.cte_id_offset));
            cte.from_view = true;
        }
        RelationKind::WithCtes(with_ctes) => {
            with_ctes.from_view = true;
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatSummary { resolved, .. })
        | RelationKind::SurfaceOp(SurfaceRelationOp::StatDescribe { resolved, .. }) => {
            *resolved = Deferred::pending();
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::StatCrosstab { resolved, .. }) => {
            *resolved = Deferred::pending();
        }
        _ => {}
    }
    Ok(Relation::new(kind, origin))
}

fn import_fragment_nodes(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    ctx: FragmentImportContext<'_>,
    relation_map: &mut [Option<RelationId>],
    expression_map: &mut [Option<ExpressionId>],
) -> PlanResult<()> {
    let max_rounds = fragment.relations().len() + fragment.expressions().len() + 2;
    for _ in 0..max_rounds {
        let mut progressed = false;
        if import_ready_expressions(graph, fragment, ctx, relation_map, expression_map)? {
            progressed = true;
        }
        if import_ready_relations(graph, fragment, ctx, relation_map, expression_map)? {
            progressed = true;
        }
        if !progressed {
            break;
        }
    }
    Ok(())
}

fn import_ready_expressions(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    ctx: FragmentImportContext<'_>,
    relation_map: &[Option<RelationId>],
    expression_map: &mut [Option<ExpressionId>],
) -> PlanResult<bool> {
    let mut progressed = false;
    for (i, expr) in fragment.expressions().iter().enumerate() {
        if expression_map[i].is_some() {
            continue;
        }
        if expression_deps_ready(expr, expression_map, relation_map) {
            let imported = import_expression(graph, expr, ctx, relation_map, expression_map)?;
            let id = graph.add_expression(imported)?;
            expression_map[i] = Some(id);
            progressed = true;
        }
    }
    Ok(progressed)
}

fn import_ready_relations(
    graph: &mut PlanGraph,
    fragment: &PlanGraph,
    ctx: FragmentImportContext<'_>,
    relation_map: &mut [Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<bool> {
    let mut progressed = false;
    for (i, relation) in fragment.relations().iter().enumerate() {
        if relation_map[i].is_some() {
            continue;
        }
        if relation_deps_ready(relation, relation_map, expression_map) {
            let imported = import_relation(graph, relation, ctx, relation_map, expression_map)?;
            let id = graph.add_relation_detached(imported)?;
            relation_map[i] = Some(id);
            progressed = true;
        }
    }
    Ok(progressed)
}

fn expression_deps_ready(
    expr: &Expression,
    expression_map: &[Option<ExpressionId>],
    relation_map: &[Option<RelationId>],
) -> bool {
    let mut child_exprs = Vec::new();
    expr.push_children(&mut child_exprs);
    if !all_expressions_mapped(child_exprs.as_slice(), expression_map) {
        return false;
    }
    let mut subqueries = Vec::new();
    expr.push_subquery_relations(&mut subqueries);
    all_relations_mapped(subqueries.as_slice(), relation_map)
}

fn relation_deps_ready(
    relation: &Relation,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> bool {
    let mut inputs = Vec::new();
    relation.kind.push_inputs(&mut inputs);
    if !all_relations_mapped(inputs.as_slice(), relation_map) {
        return false;
    }
    let mut exprs = Vec::new();
    relation.kind.push_root_expressions(&mut exprs);
    all_expressions_mapped(exprs.as_slice(), expression_map)
}

fn all_expressions_mapped(ids: &[ExpressionId], map: &[Option<ExpressionId>]) -> bool {
    for &id in ids {
        let Some(&Some(_)) = map.get(id.0 as usize) else {
            return false;
        };
    }
    true
}

fn all_relations_mapped(ids: &[RelationId], map: &[Option<RelationId>]) -> bool {
    for &id in ids {
        let Some(&Some(_)) = map.get(id.0 as usize) else {
            return false;
        };
    }
    true
}

fn import_fragment_sources(
    graph: &mut PlanGraph,
    sources: &[SourceDefinition],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<SourceId>> {
    let mut map = Vec::with_capacity(sources.len());
    for source in sources {
        let def = SourceDefinition {
            key: SourceKey {
                format: require_mapped_symbol(source.key.format, symbol_map)?,
                identifier: require_mapped_symbol(source.key.identifier, symbol_map)?,
            },
            schema: remap_schema(&source.schema, symbol_map, type_map)?,
            capabilities: source.capabilities,
            primary_key: source.primary_key.clone(),
        };
        map.push(graph.add_source(def)?);
    }
    Ok(map)
}

fn import_fragment_snapshots(
    graph: &mut PlanGraph,
    snapshots: &[SnapshotDefinition],
    symbol_map: &[SymbolId],
    source_map: &[SourceId],
) -> PlanResult<Vec<SnapshotId>> {
    let mut map = Vec::with_capacity(snapshots.len());
    for snapshot in snapshots {
        let Some(&source) = source_map.get(snapshot.source.0 as usize) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let def = SnapshotDefinition {
            source,
            key: SnapshotKey {
                version: require_mapped_symbol(snapshot.key.version, symbol_map)?,
            },
            metadata: snapshot.metadata,
        };
        map.push(graph.add_snapshot(def)?);
    }
    Ok(map)
}
