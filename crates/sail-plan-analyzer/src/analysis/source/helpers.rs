// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::remap::{
    GraphIdMaps, RemapErrorKind, import_data_type_table, import_symbol_table, import_value_store,
};
use sail_plan_core::graph::{
    DataType, DataTypeId, Field, Origin, PlanGraph, Schema, SymbolId, SymbolTable, TypedValue,
    ValueId, ValueStore,
};

pub(crate) fn remap_symbol_table(
    graph: &mut PlanGraph,
    symbols: &SymbolTable,
) -> PlanResult<Vec<SymbolId>> {
    import_symbol_table(graph, symbols, RemapErrorKind::Response)
}

pub(crate) fn remap_data_type_table(
    graph: &mut PlanGraph,
    data_types: &[DataType],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    import_data_type_table(graph, data_types, symbol_map, RemapErrorKind::Response)
}

pub(crate) fn remap_value_store(
    graph: &mut PlanGraph,
    values: &ValueStore,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<ValueId>> {
    import_value_store(graph, values, symbol_map, RemapErrorKind::Response)
}

pub(crate) fn require_mapped_symbol(id: SymbolId, symbol_map: &[SymbolId]) -> PlanResult<SymbolId> {
    let maps = GraphIdMaps {
        symbols: Some(symbol_map),
        ..GraphIdMaps::identity(RemapErrorKind::Response)
    };
    maps.symbol(id, Origin::none())
}

pub(crate) fn require_mapped_data_type(
    id: DataTypeId,
    type_map: &[DataTypeId],
) -> PlanResult<DataTypeId> {
    let maps = GraphIdMaps {
        data_types: Some(type_map),
        ..GraphIdMaps::identity(RemapErrorKind::Response)
    };
    maps.data_type(id, Origin::none())
}

pub(crate) fn remap_typed_value(
    tv: TypedValue,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<TypedValue> {
    let maps = GraphIdMaps {
        data_types: Some(type_map),
        values: Some(value_map),
        ..GraphIdMaps::identity(RemapErrorKind::Response)
    };
    maps.typed_value(tv, Origin::none())
}

pub(crate) fn remap_schema(
    schema: &Schema,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Schema> {
    let maps = GraphIdMaps {
        symbols: Some(symbol_map),
        data_types: Some(type_map),
        ..GraphIdMaps::identity(RemapErrorKind::Response)
    };
    maps.schema(schema, Origin::none())
}

pub(crate) fn remap_field(
    field: &Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Field> {
    let maps = GraphIdMaps {
        symbols: Some(symbol_map),
        data_types: Some(type_map),
        ..GraphIdMaps::identity(RemapErrorKind::Response)
    };
    maps.field(field, Origin::none())
}

pub(crate) fn remap_symbol_list(
    symbols: &[SymbolId],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<SymbolId>> {
    let maps = GraphIdMaps {
        symbols: Some(symbol_map),
        ..GraphIdMaps::identity(RemapErrorKind::Response)
    };
    maps.symbol_list(symbols, Origin::none())
}
