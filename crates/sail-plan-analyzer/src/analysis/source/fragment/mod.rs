// SPDX-License-Identifier: Apache-2.0

mod expression;
mod relation;

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, DataTypeId, Expression, ExpressionId, FunctionDefinition, FunctionId,
    FunctionKey, FunctionPrimitiveKey, Origin, PlanGraph, PlanRoot, Relation, RelationId,
    SnapshotDefinition, SnapshotId, SnapshotKey, SortOrderExpression, SourceDefinition, SourceId,
    SourceKey, SymbolId, ValueId, WindowFrame, WindowFrameBoundary, WindowSpec,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::source::fragment::expression::import_expression;
use crate::analysis::source::fragment::relation::import_relation;
use crate::analysis::source::helpers::{
    remap_data_type_table, remap_schema, remap_symbol_table, remap_value_store,
    require_mapped_symbol,
};

#[derive(Clone, Copy)]
pub(crate) struct FragmentImportContext<'a> {
    pub(crate) symbol_map: &'a [SymbolId],
    pub(crate) type_map: &'a [DataTypeId],
    pub(crate) value_map: &'a [ValueId],
    pub(crate) source_map: &'a [SourceId],
    pub(crate) snapshot_map: &'a [SnapshotId],
    pub(crate) function_map: &'a [FunctionId],
    pub(crate) origin: Origin,
}

/// Imports an entire self-contained `PlanGraph` fragment (e.g., an expanded view) into `graph`,
/// remapping symbols, data types, values, resources, expressions, and relations with fresh sites.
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
    let function_map = import_fragment_functions(
        graph,
        fragment.resources().functions.as_slice(),
        symbol_map.as_slice(),
    )?;

    let ctx = FragmentImportContext {
        symbol_map: symbol_map.as_slice(),
        type_map: type_map.as_slice(),
        value_map: value_map.as_slice(),
        source_map: source_map.as_slice(),
        snapshot_map: snapshot_map.as_slice(),
        function_map: function_map.as_slice(),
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

pub(crate) fn remap_relation_ids(
    ids: &[RelationId],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

pub(crate) fn remap_with_relation_ids(
    refs: &[(Option<i64>, RelationId)],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<(Option<i64>, RelationId)>> {
    let mut out = Vec::with_capacity(refs.len());
    for &(plan_id, relation) in refs {
        out.push((plan_id, require_mapped_relation(mapped, relation, origin)?));
    }
    Ok(out)
}

pub(crate) fn require_mapped_expr(
    map: &[Option<ExpressionId>],
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(&Some(mapped)) = map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse { origin });
    };
    Ok(mapped)
}

pub(crate) fn remap_expr_list(
    ids: &[ExpressionId],
    map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(require_mapped_expr(map, id, origin)?);
    }
    Ok(out)
}

pub(crate) fn remap_opt_expr(
    id: Option<ExpressionId>,
    map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match id {
        Some(id) => Ok(Some(require_mapped_expr(map, id, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_call_args_full(
    args: &[CallArgument],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    for arg in args {
        let name = match arg.name {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(CallArgument {
            name,
            expression: require_mapped_expr(expr_map, arg.expression, origin)?,
        });
    }
    Ok(out)
}

pub(crate) fn remap_sort_orders_full(
    orders: &[SortOrderExpression],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpression {
            expression: require_mapped_expr(expr_map, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

pub(crate) fn remap_window_spec_full(
    spec: &WindowSpec,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowSpec> {
    match spec {
        WindowSpec::Named(sym) => Ok(WindowSpec::Named(require_mapped_symbol(*sym, symbol_map)?)),
        WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            let frame = match frame {
                Some(f) => Some(WindowFrame {
                    kind: f.kind,
                    lower: remap_window_boundary_full(f.lower, expr_map, origin)?,
                    upper: remap_window_boundary_full(f.upper, expr_map, origin)?,
                }),
                None => None,
            };
            Ok(WindowSpec::Inline {
                cluster_by: remap_expr_list(cluster_by.as_slice(), expr_map, origin)?,
                partition_by: remap_expr_list(partition_by.as_slice(), expr_map, origin)?,
                order_by: remap_sort_orders_full(order_by.as_slice(), expr_map, origin)?,
                frame,
            })
        }
    }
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

fn import_fragment_functions(
    graph: &mut PlanGraph,
    functions: &[FunctionDefinition],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<FunctionId>> {
    let mut map = Vec::with_capacity(functions.len());
    for func in functions {
        let def = FunctionDefinition {
            key: FunctionKey {
                name: require_mapped_symbol(func.key.name, symbol_map)?,
                version: func.key.version,
            },
            primitive: FunctionPrimitiveKey {
                name: require_mapped_symbol(func.primitive.name, symbol_map)?,
                version: func.primitive.version,
            },
            kind: func.kind,
            options: func.options,
        };
        map.push(graph.resources_mut().add_function(def)?);
    }
    Ok(map)
}

fn remap_window_boundary_full(
    boundary: WindowFrameBoundary,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBoundary::UnboundedPreceding),
        WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
        WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBoundary::UnboundedFollowing),
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
            require_mapped_expr(expr_map, id, origin)?,
        )),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
            require_mapped_expr(expr_map, id, origin)?,
        )),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(require_mapped_expr(
            expr_map, id, origin,
        )?)),
    }
}
