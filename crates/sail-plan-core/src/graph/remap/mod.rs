// SPDX-License-Identifier: Apache-2.0

mod expression;
mod relation;

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::data_type::{DataType, Field, Schema, TimestampZone, UnionField};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, GroupingSetExpression, SortOrderExpression, WindowFrame, WindowFrameBoundary,
    WindowSpec,
};
use crate::graph::id::{
    DataTypeId, ExpressionId, FunctionId, RelationId, SnapshotId, SourceId, SymbolId, ValueId,
};
use crate::graph::metadata::{Metadata, MetadataEntry};
use crate::graph::origin::Origin;
use crate::graph::relation::SourceOption;
pub use crate::graph::remap::expression::{
    is_analyzed_expression_kind, is_fragment_expression_kind, remap_expression_kind,
    remap_function_call, remap_lambda_parameters,
};
pub use crate::graph::remap::relation::{
    allocate_fresh_relation_site, clear_aggregate_slot_mapping, is_analyzed_logical_relation_kind,
    is_leaf_relation_kind, remap_relation_kind, remap_select_items, remap_surface_op,
    reset_pivot_resolved,
};
use crate::graph::resources::{FunctionDefinition, FunctionKey, FunctionPrimitiveKey};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{TypedValue, Value, ValueStore};

/// Appends clones of all elements from `src` to `dst`.
pub fn append_cloned<T: Clone>(dst: &mut Vec<T>, src: &[T]) {
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i].clone());
        i += 1;
    }
}

/// Returns `true` when `slice` contains an element equal to `target`.
pub fn slice_contains<T: PartialEq>(slice: &[T], target: &T) -> bool {
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i] == *target {
            return true;
        }
        i += 1;
    }
    false
}

/// Error kind reported when an ID lookup fails during graph remapping.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum RemapErrorKind {
    Index,
    Response,
    Fragment,
}

impl RemapErrorKind {
    pub fn into_error(self, origin: Origin) -> PlanError {
        match self {
            Self::Index => PlanError::InvalidIndex { origin },
            Self::Response => PlanError::InvalidResponse { origin },
            Self::Fragment => PlanError::InvalidFragment { origin },
        }
    }
}

/// Concrete optional lookup tables used to remap arena IDs across `PlanGraph` nodes.
///
/// Any `None` table acts as an identity mapping for that ID space.
#[derive(Clone, Copy)]
pub struct GraphIdMaps<'a> {
    pub symbols: Option<&'a [SymbolId]>,
    pub data_types: Option<&'a [DataTypeId]>,
    pub values: Option<&'a [ValueId]>,
    pub functions: Option<&'a [FunctionId]>,
    pub sources: Option<&'a [SourceId]>,
    pub snapshots: Option<&'a [SnapshotId]>,
    pub expressions: Option<&'a [Option<ExpressionId>]>,
    pub relations: Option<&'a [Option<RelationId>]>,
    pub error_kind: RemapErrorKind,
}

impl<'a> GraphIdMaps<'a> {
    pub const fn identity(error_kind: RemapErrorKind) -> Self {
        Self {
            symbols: None,
            data_types: None,
            values: None,
            functions: None,
            sources: None,
            snapshots: None,
            expressions: None,
            relations: None,
            error_kind,
        }
    }

    pub const fn expressions_only(expressions: &'a [Option<ExpressionId>]) -> Self {
        Self {
            expressions: Some(expressions),
            ..Self::identity(RemapErrorKind::Index)
        }
    }

    pub const fn relations_only(relations: &'a [Option<RelationId>]) -> Self {
        Self {
            relations: Some(relations),
            ..Self::identity(RemapErrorKind::Index)
        }
    }

    pub const fn expressions_and_relations(
        expressions: &'a [Option<ExpressionId>],
        relations: &'a [Option<RelationId>],
    ) -> Self {
        Self {
            expressions: Some(expressions),
            relations: Some(relations),
            ..Self::identity(RemapErrorKind::Index)
        }
    }

    pub fn symbol(self, id: SymbolId, origin: Origin) -> PlanResult<SymbolId> {
        let Some(map) = self.symbols else {
            return Ok(id);
        };
        let Some(&mapped) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn opt_symbol(self, id: Option<SymbolId>, origin: Origin) -> PlanResult<Option<SymbolId>> {
        match id {
            Some(id) => Ok(Some(self.symbol(id, origin)?)),
            None => Ok(None),
        }
    }

    pub fn data_type(self, id: DataTypeId, origin: Origin) -> PlanResult<DataTypeId> {
        let Some(map) = self.data_types else {
            return Ok(id);
        };
        let Some(&mapped) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn opt_data_type(
        self,
        id: Option<DataTypeId>,
        origin: Origin,
    ) -> PlanResult<Option<DataTypeId>> {
        match id {
            Some(id) => Ok(Some(self.data_type(id, origin)?)),
            None => Ok(None),
        }
    }

    pub fn value(self, id: ValueId, origin: Origin) -> PlanResult<ValueId> {
        let Some(map) = self.values else {
            return Ok(id);
        };
        let Some(&mapped) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn opt_value(self, id: Option<ValueId>, origin: Origin) -> PlanResult<Option<ValueId>> {
        match id {
            Some(id) => Ok(Some(self.value(id, origin)?)),
            None => Ok(None),
        }
    }

    pub fn function(self, id: FunctionId, origin: Origin) -> PlanResult<FunctionId> {
        let Some(map) = self.functions else {
            return Ok(id);
        };
        let Some(&mapped) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn source(self, id: SourceId, origin: Origin) -> PlanResult<SourceId> {
        let Some(map) = self.sources else {
            return Ok(id);
        };
        let Some(&mapped) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn snapshot(self, id: SnapshotId, origin: Origin) -> PlanResult<SnapshotId> {
        let Some(map) = self.snapshots else {
            return Ok(id);
        };
        let Some(&mapped) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn expression(self, id: ExpressionId, origin: Origin) -> PlanResult<ExpressionId> {
        let Some(map) = self.expressions else {
            return Ok(id);
        };
        let Some(&Some(mapped)) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn opt_expression(
        self,
        id: Option<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        match id {
            Some(id) => Ok(Some(self.expression(id, origin)?)),
            None => Ok(None),
        }
    }

    pub fn relation(self, id: RelationId, origin: Origin) -> PlanResult<RelationId> {
        let Some(map) = self.relations else {
            return Ok(id);
        };
        let Some(&Some(mapped)) = map.get(id.0 as usize) else {
            return Err(self.error_kind.into_error(origin));
        };
        Ok(mapped)
    }

    pub fn opt_relation(
        self,
        id: Option<RelationId>,
        origin: Origin,
    ) -> PlanResult<Option<RelationId>> {
        match id {
            Some(id) => Ok(Some(self.relation(id, origin)?)),
            None => Ok(None),
        }
    }

    pub fn symbol_list(self, ids: &[SymbolId], origin: Origin) -> PlanResult<Vec<SymbolId>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.symbol(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_symbol_list(
        self,
        ids: &[Option<SymbolId>],
        origin: Origin,
    ) -> PlanResult<Vec<Option<SymbolId>>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.opt_symbol(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_symbol_vec(
        self,
        ids: &Option<Vec<SymbolId>>,
        origin: Origin,
    ) -> PlanResult<Option<Vec<SymbolId>>> {
        match ids {
            Some(list) => Ok(Some(self.symbol_list(list.as_slice(), origin)?)),
            None => Ok(None),
        }
    }

    pub fn symbol_pairs(
        self,
        pairs: &[(SymbolId, SymbolId)],
        origin: Origin,
    ) -> PlanResult<Vec<(SymbolId, SymbolId)>> {
        let mut out = Vec::with_capacity(pairs.len());
        let mut i = 0usize;
        while i < pairs.len() {
            let (left, right) = pairs[i];
            out.push((self.symbol(left, origin)?, self.symbol(right, origin)?));
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_symbol_pairs(
        self,
        pairs: &Option<Vec<(SymbolId, SymbolId)>>,
        origin: Origin,
    ) -> PlanResult<Option<Vec<(SymbolId, SymbolId)>>> {
        match pairs {
            Some(list) => Ok(Some(self.symbol_pairs(list.as_slice(), origin)?)),
            None => Ok(None),
        }
    }

    pub fn expression_list(
        self,
        ids: &[ExpressionId],
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.expression(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_expression_list(
        self,
        ids: &Option<Vec<ExpressionId>>,
        origin: Origin,
    ) -> PlanResult<Option<Vec<ExpressionId>>> {
        match ids {
            Some(list) => Ok(Some(self.expression_list(list.as_slice(), origin)?)),
            None => Ok(None),
        }
    }

    pub fn relation_list(self, ids: &[RelationId], origin: Origin) -> PlanResult<Vec<RelationId>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.relation(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn case_branches(
        self,
        branches: &[(ExpressionId, ExpressionId)],
        origin: Origin,
    ) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
        let mut out = Vec::with_capacity(branches.len());
        let mut i = 0usize;
        while i < branches.len() {
            let (when_expr, then_expr) = branches[i];
            out.push((
                self.expression(when_expr, origin)?,
                self.expression(then_expr, origin)?,
            ));
            i += 1;
        }
        Ok(out)
    }

    pub fn expression_lists(
        self,
        lists: &[Vec<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut out = Vec::with_capacity(lists.len());
        let mut i = 0usize;
        while i < lists.len() {
            out.push(self.expression_list(lists[i].as_slice(), origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn data_type_list(self, ids: &[DataTypeId], origin: Origin) -> PlanResult<Vec<DataTypeId>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.data_type(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_data_type_list(
        self,
        ids: &[Option<DataTypeId>],
        origin: Origin,
    ) -> PlanResult<Vec<Option<DataTypeId>>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.opt_data_type(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_value_list(
        self,
        ids: &[Option<ValueId>],
        origin: Origin,
    ) -> PlanResult<Vec<Option<ValueId>>> {
        let mut out = Vec::with_capacity(ids.len());
        let mut i = 0usize;
        while i < ids.len() {
            out.push(self.opt_value(ids[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn grouping_set_expression(
        self,
        grouping: &GroupingSetExpression,
        origin: Origin,
    ) -> PlanResult<GroupingSetExpression> {
        match grouping {
            GroupingSetExpression::Rollup(items) => Ok(GroupingSetExpression::Rollup(
                self.expression_list(items.as_slice(), origin)?,
            )),
            GroupingSetExpression::Cube(items) => Ok(GroupingSetExpression::Cube(
                self.expression_list(items.as_slice(), origin)?,
            )),
            GroupingSetExpression::GroupingSets(sets) => Ok(GroupingSetExpression::GroupingSets(
                self.expression_lists(sets.as_slice(), origin)?,
            )),
        }
    }

    pub fn sort_orders(
        self,
        orders: &[SortOrderExpression],
        origin: Origin,
    ) -> PlanResult<Vec<SortOrderExpression>> {
        let mut out = Vec::with_capacity(orders.len());
        let mut i = 0usize;
        while i < orders.len() {
            let order = &orders[i];
            out.push(SortOrderExpression {
                expression: self.expression(order.expression, origin)?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
            i += 1;
        }
        Ok(out)
    }

    pub fn call_arguments(
        self,
        arguments: &[CallArgument],
        origin: Origin,
    ) -> PlanResult<Vec<CallArgument>> {
        let mut out = Vec::with_capacity(arguments.len());
        let mut i = 0usize;
        while i < arguments.len() {
            let arg = &arguments[i];
            out.push(CallArgument {
                name: self.opt_symbol(arg.name, origin)?,
                expression: self.expression(arg.expression, origin)?,
            });
            i += 1;
        }
        Ok(out)
    }

    pub fn window_boundary(
        self,
        boundary: WindowFrameBoundary,
        origin: Origin,
    ) -> PlanResult<WindowFrameBoundary> {
        match boundary {
            WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBoundary::UnboundedPreceding),
            WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
            WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBoundary::UnboundedFollowing),
            WindowFrameBoundary::Preceding(id) => {
                Ok(WindowFrameBoundary::Preceding(self.expression(id, origin)?))
            }
            WindowFrameBoundary::Following(id) => {
                Ok(WindowFrameBoundary::Following(self.expression(id, origin)?))
            }
            WindowFrameBoundary::Value(id) => {
                Ok(WindowFrameBoundary::Value(self.expression(id, origin)?))
            }
        }
    }

    pub fn window_frame(
        self,
        frame: Option<WindowFrame>,
        origin: Origin,
    ) -> PlanResult<Option<WindowFrame>> {
        match frame {
            Some(frame) => Ok(Some(WindowFrame {
                kind: frame.kind,
                lower: self.window_boundary(frame.lower, origin)?,
                upper: self.window_boundary(frame.upper, origin)?,
            })),
            None => Ok(None),
        }
    }

    pub fn window_spec(self, spec: &WindowSpec, origin: Origin) -> PlanResult<WindowSpec> {
        match spec {
            WindowSpec::Named(symbol) => Ok(WindowSpec::Named(self.symbol(*symbol, origin)?)),
            WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => Ok(WindowSpec::Inline {
                cluster_by: self.expression_list(cluster_by.as_slice(), origin)?,
                partition_by: self.expression_list(partition_by.as_slice(), origin)?,
                order_by: self.sort_orders(order_by.as_slice(), origin)?,
                frame: self.window_frame(*frame, origin)?,
            }),
        }
    }

    pub fn metadata(self, metadata: &Metadata, origin: Origin) -> PlanResult<Metadata> {
        if self.symbols.is_none() {
            return Ok(metadata.clone());
        }
        let mut entries = Vec::with_capacity(metadata.entries.len());
        let mut i = 0usize;
        while i < metadata.entries.len() {
            let entry = &metadata.entries[i];
            entries.push(MetadataEntry {
                key: self.symbol(entry.key, origin)?,
                value: self.symbol(entry.value, origin)?,
            });
            i += 1;
        }
        Ok(Metadata { entries })
    }

    pub fn opt_metadata(
        self,
        metadata: &Option<Metadata>,
        origin: Origin,
    ) -> PlanResult<Option<Metadata>> {
        match metadata {
            Some(metadata) => Ok(Some(self.metadata(metadata, origin)?)),
            None => Ok(None),
        }
    }

    pub fn opt_metadata_list(
        self,
        items: &[Option<Metadata>],
        origin: Origin,
    ) -> PlanResult<Vec<Option<Metadata>>> {
        let mut out = Vec::with_capacity(items.len());
        let mut i = 0usize;
        while i < items.len() {
            out.push(self.opt_metadata(&items[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn field(self, field: &Field, origin: Origin) -> PlanResult<Field> {
        Ok(Field {
            name: self.symbol(field.name, origin)?,
            data_type: self.data_type(field.data_type, origin)?,
            nullable: field.nullable,
            metadata: self.metadata(&field.metadata, origin)?,
        })
    }

    pub fn deferred_field(
        self,
        field: &Deferred<Field>,
        origin: Origin,
    ) -> PlanResult<Deferred<Field>> {
        match field {
            Deferred::Pending(()) => Ok(Deferred::pending()),
            Deferred::Ready(field) => Ok(Deferred::Ready(self.field(field, origin)?)),
        }
    }

    pub fn field_list(self, fields: &[Field], origin: Origin) -> PlanResult<Vec<Field>> {
        let mut out = Vec::with_capacity(fields.len());
        let mut i = 0usize;
        while i < fields.len() {
            out.push(self.field(&fields[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn schema(self, schema: &Schema, origin: Origin) -> PlanResult<Schema> {
        Ok(Schema {
            fields: self.field_list(schema.fields.as_slice(), origin)?,
            metadata: self.metadata(&schema.metadata, origin)?,
        })
    }

    pub fn opt_schema(self, schema: &Option<Schema>, origin: Origin) -> PlanResult<Option<Schema>> {
        match schema {
            Some(schema) => Ok(Some(self.schema(schema, origin)?)),
            None => Ok(None),
        }
    }

    pub fn typed_value(self, tv: TypedValue, origin: Origin) -> PlanResult<TypedValue> {
        let data_type = self.data_type(tv.data_type, origin)?;
        let value = self.opt_value(tv.value, origin)?;
        Ok(TypedValue { data_type, value })
    }

    pub fn opt_typed_value(
        self,
        tv: Option<TypedValue>,
        origin: Origin,
    ) -> PlanResult<Option<TypedValue>> {
        match tv {
            Some(tv) => Ok(Some(self.typed_value(tv, origin)?)),
            None => Ok(None),
        }
    }

    pub fn typed_value_list(
        self,
        values: &[TypedValue],
        origin: Origin,
    ) -> PlanResult<Vec<TypedValue>> {
        let mut out = Vec::with_capacity(values.len());
        let mut i = 0usize;
        while i < values.len() {
            out.push(self.typed_value(values[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn opt_typed_values(
        self,
        values: &[Option<TypedValue>],
        origin: Origin,
    ) -> PlanResult<Vec<Option<TypedValue>>> {
        let mut out = Vec::with_capacity(values.len());
        let mut i = 0usize;
        while i < values.len() {
            out.push(self.opt_typed_value(values[i], origin)?);
            i += 1;
        }
        Ok(out)
    }

    pub fn source_options(
        self,
        options: &[SourceOption],
        origin: Origin,
    ) -> PlanResult<Vec<SourceOption>> {
        if self.symbols.is_none() {
            return Ok(options.to_vec());
        }
        let mut out = Vec::with_capacity(options.len());
        let mut i = 0usize;
        while i < options.len() {
            let opt = &options[i];
            out.push(SourceOption {
                key: self.symbol(opt.key, origin)?,
                value: self.symbol(opt.value, origin)?,
            });
            i += 1;
        }
        Ok(out)
    }
}

fn remap_union_fields(
    fields: &[UnionField],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<UnionField>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        let uf = &fields[i];
        out.push(UnionField {
            tag: uf.tag,
            field: maps.field(&uf.field, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

/// Remaps all symbol and data-type IDs inside a `DataType` using `maps`.
pub fn remap_data_type(
    data_type: &DataType,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<DataType> {
    match data_type {
        DataType::Timestamp { unit, zone } => {
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(symbol) => TimestampZone::Named(maps.symbol(*symbol, origin)?),
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::List { item } => Ok(DataType::List {
            item: maps.field(item, origin)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: maps.field(item, origin)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: maps.field(item, origin)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: maps.field_list(fields.as_slice(), origin)?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: maps.symbol(*entry_name, origin)?,
            key: maps.field(key, origin)?,
            value: maps.field(value, origin)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields(fields.as_slice(), maps, origin)?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: maps.data_type(*key, origin)?,
            value: maps.data_type(*value, origin)?,
        }),
        DataType::RunEndEncoded { run_ends, values } => Ok(DataType::RunEndEncoded {
            run_ends: maps.field(run_ends, origin)?,
            values: maps.field(values, origin)?,
        }),
        other => Ok(other.clone()),
    }
}

/// Remaps all symbol and value IDs inside a `Value` using `maps`.
pub fn remap_value(value: &Value, maps: GraphIdMaps<'_>, origin: Origin) -> PlanResult<Value> {
    match value {
        Value::Utf8(symbol) => Ok(Value::Utf8(maps.symbol(*symbol, origin)?)),
        Value::Timestamp { value, display } => Ok(Value::Timestamp {
            value: *value,
            display: maps.opt_symbol(*display, origin)?,
        }),
        Value::List(items) => Ok(Value::List(maps.opt_value_list(items.as_slice(), origin)?)),
        Value::Struct(items) => Ok(Value::Struct(
            maps.opt_value_list(items.as_slice(), origin)?,
        )),
        Value::Map { keys, values } => Ok(Value::Map {
            keys: maps.opt_value_list(keys.as_slice(), origin)?,
            values: maps.opt_value_list(values.as_slice(), origin)?,
        }),
        other => Ok(other.clone()),
    }
}

/// Interns every symbol from `symbols` into `graph`, returning the old-to-new `SymbolId` map.
pub fn import_symbol_table(
    graph: &mut PlanGraph,
    symbols: &SymbolTable,
    error_kind: RemapErrorKind,
) -> PlanResult<Vec<SymbolId>> {
    let mut symbol_map = Vec::with_capacity(symbols.len());
    let mut i = 0usize;
    while i < symbols.len() {
        let Some(text) = symbols.get(SymbolId(i as u32)) else {
            return Err(error_kind.into_error(Origin::none()));
        };
        let mapped = graph.intern_symbol(text)?;
        symbol_map.push(mapped);
        i += 1;
    }
    Ok(symbol_map)
}

/// Imports every `DataType` from `data_types` into `graph`, remapping nested symbol and type IDs.
pub fn import_data_type_table(
    graph: &mut PlanGraph,
    data_types: &[DataType],
    symbol_map: &[SymbolId],
    error_kind: RemapErrorKind,
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map = Vec::with_capacity(data_types.len());
    let mut i = 0usize;
    while i < data_types.len() {
        let maps = GraphIdMaps {
            symbols: Some(symbol_map),
            data_types: Some(type_map.as_slice()),
            ..GraphIdMaps::identity(error_kind)
        };
        let remapped = remap_data_type(&data_types[i], maps, Origin::none())?;
        let id = graph.add_data_type(remapped)?;
        type_map.push(id);
        i += 1;
    }
    Ok(type_map)
}

/// Imports every `Value` from `values` into `graph`, remapping nested symbol and value IDs.
pub fn import_value_store(
    graph: &mut PlanGraph,
    values: &ValueStore,
    symbol_map: &[SymbolId],
    error_kind: RemapErrorKind,
) -> PlanResult<Vec<ValueId>> {
    let count = values.len();
    let mut value_map = Vec::with_capacity(count);
    let mut i = 0usize;
    while i < count {
        let Some(value) = values.get(ValueId(i as u32)) else {
            return Err(error_kind.into_error(Origin::none()));
        };
        let maps = GraphIdMaps {
            symbols: Some(symbol_map),
            values: Some(value_map.as_slice()),
            ..GraphIdMaps::identity(error_kind)
        };
        let remapped = remap_value(value, maps, Origin::none())?;
        let id = graph.add_value(remapped)?;
        value_map.push(id);
        i += 1;
    }
    Ok(value_map)
}

fn remap_function_definition(
    function: &FunctionDefinition,
    maps: GraphIdMaps<'_>,
) -> PlanResult<FunctionDefinition> {
    Ok(FunctionDefinition {
        key: FunctionKey {
            name: maps.symbol(function.key.name, Origin::none())?,
            version: function.key.version,
        },
        primitive: FunctionPrimitiveKey {
            name: maps.symbol(function.primitive.name, Origin::none())?,
            version: function.primitive.version,
        },
        kind: function.kind,
        options: function.options,
    })
}

/// Imports every `FunctionDefinition` from `functions` into `graph`, remapping symbol IDs.
pub fn import_function_definitions(
    graph: &mut PlanGraph,
    functions: &[FunctionDefinition],
    symbol_map: &[SymbolId],
    error_kind: RemapErrorKind,
) -> PlanResult<Vec<FunctionId>> {
    let mut map = Vec::with_capacity(functions.len());
    let mut i = 0usize;
    while i < functions.len() {
        let maps = GraphIdMaps {
            symbols: Some(symbol_map),
            ..GraphIdMaps::identity(error_kind)
        };
        let definition = remap_function_definition(&functions[i], maps)?;
        map.push(graph.resources_mut().add_function(definition)?);
        i += 1;
    }
    Ok(map)
}
