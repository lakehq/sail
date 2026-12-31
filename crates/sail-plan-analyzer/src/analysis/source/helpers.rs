// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    DataType, DataTypeId, Field, Metadata, MetadataEntry, Origin, PlanGraph, Schema, SourceOption,
    SymbolId, SymbolTable, TimestampZone, TypedValue, UnionField, Value, ValueId, ValueStore,
};

pub(crate) fn remap_symbol_table(
    graph: &mut PlanGraph,
    symbols: &SymbolTable,
) -> PlanResult<Vec<SymbolId>> {
    let mut symbol_map = Vec::with_capacity(symbols.len());
    for i in 0..symbols.len() {
        let Some(text) = symbols.get(SymbolId(i as u32)) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let mapped = graph.intern_symbol(text)?;
        symbol_map.push(mapped);
    }
    Ok(symbol_map)
}

pub(crate) fn remap_data_type_table(
    graph: &mut PlanGraph,
    data_types: &[DataType],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map = Vec::with_capacity(data_types.len());
    for data_type in data_types {
        let remapped = remap_data_type(data_type, symbol_map, type_map.as_slice())?;
        let id = graph.add_data_type(remapped)?;
        type_map.push(id);
    }
    Ok(type_map)
}

pub(crate) fn remap_value_store(
    graph: &mut PlanGraph,
    values: &ValueStore,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<ValueId>> {
    let count = values.len();
    let mut value_map = Vec::with_capacity(count);
    for i in 0..count {
        let Some(value) = values.get(ValueId(i as u32)) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let remapped = remap_value(value, symbol_map, value_map.as_slice())?;
        let id = graph.add_value(remapped)?;
        value_map.push(id);
    }
    Ok(value_map)
}

pub(crate) fn require_mapped_symbol(id: SymbolId, symbol_map: &[SymbolId]) -> PlanResult<SymbolId> {
    let Some(&mapped) = symbol_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    Ok(mapped)
}

pub(crate) fn require_mapped_data_type(
    id: DataTypeId,
    type_map: &[DataTypeId],
) -> PlanResult<DataTypeId> {
    let Some(&mapped) = type_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    Ok(mapped)
}

pub(crate) fn remap_typed_value(
    tv: TypedValue,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<TypedValue> {
    let data_type = require_mapped_data_type(tv.data_type, type_map)?;
    let value = match tv.value {
        Some(id) => {
            let Some(&mapped) = value_map.get(id.0 as usize) else {
                return Err(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            };
            Some(mapped)
        }
        None => None,
    };
    Ok(TypedValue { data_type, value })
}

pub(crate) fn remap_schema(
    schema: &Schema,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Schema> {
    let fields = remap_fields(schema.fields.as_slice(), symbol_map, type_map)?;
    let metadata = remap_metadata(&schema.metadata, symbol_map)?;
    Ok(Schema { fields, metadata })
}

pub(crate) fn remap_field(
    field: &Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Field> {
    Ok(Field {
        name: require_mapped_symbol(field.name, symbol_map)?,
        data_type: require_mapped_data_type(field.data_type, type_map)?,
        nullable: field.nullable,
        metadata: remap_metadata(&field.metadata, symbol_map)?,
    })
}

pub(crate) fn remap_metadata(metadata: &Metadata, symbol_map: &[SymbolId]) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    for entry in &metadata.entries {
        entries.push(MetadataEntry {
            key: require_mapped_symbol(entry.key, symbol_map)?,
            value: require_mapped_symbol(entry.value, symbol_map)?,
        });
    }
    Ok(Metadata { entries })
}

pub(crate) fn remap_opt_metadata(
    metadata: &Option<Metadata>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Metadata>> {
    match metadata {
        Some(m) => Ok(Some(remap_metadata(m, symbol_map)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_symbol_list(
    symbols: &[SymbolId],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(symbols.len());
    for &sym in symbols {
        out.push(require_mapped_symbol(sym, symbol_map)?);
    }
    Ok(out)
}

pub(crate) fn remap_opt_symbol(
    sym: Option<SymbolId>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<SymbolId>> {
    match sym {
        Some(sym) => Ok(Some(require_mapped_symbol(sym, symbol_map)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_optional_symbol_vec(
    cols: &Option<Vec<SymbolId>>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Vec<SymbolId>>> {
    match cols {
        Some(cols) => Ok(Some(remap_symbol_list(cols.as_slice(), symbol_map)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_opt_symbol_list(
    symbols: &[Option<SymbolId>],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<Option<SymbolId>>> {
    let mut out = Vec::with_capacity(symbols.len());
    for &opt in symbols {
        let mapped = match opt {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(mapped);
    }
    Ok(out)
}

pub(crate) fn remap_symbol_pairs(
    pairs: &[(SymbolId, SymbolId)],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<(SymbolId, SymbolId)>> {
    let mut out = Vec::with_capacity(pairs.len());
    for &(a, b) in pairs {
        out.push((
            require_mapped_symbol(a, symbol_map)?,
            require_mapped_symbol(b, symbol_map)?,
        ));
    }
    Ok(out)
}

pub(crate) fn remap_opt_symbol_pairs(
    renames: &Option<Vec<(SymbolId, SymbolId)>>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Vec<(SymbolId, SymbolId)>>> {
    match renames {
        Some(renames) => Ok(Some(remap_symbol_pairs(renames.as_slice(), symbol_map)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_source_options(
    options: &[SourceOption],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<SourceOption>> {
    let mut out = Vec::with_capacity(options.len());
    for opt in options {
        out.push(SourceOption {
            key: require_mapped_symbol(opt.key, symbol_map)?,
            value: require_mapped_symbol(opt.value, symbol_map)?,
        });
    }
    Ok(out)
}

fn remap_fields(
    fields: &[Field],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Field>> {
    let mut remapped = Vec::with_capacity(fields.len());
    for field in fields {
        remapped.push(remap_field(field, symbol_map, type_map)?);
    }
    Ok(remapped)
}

fn remap_union_fields(
    fields: &[UnionField],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<UnionField>> {
    let mut remapped = Vec::with_capacity(fields.len());
    for union_field in fields {
        let field = remap_field(&union_field.field, symbol_map, type_map)?;
        remapped.push(UnionField {
            tag: union_field.tag,
            field,
        });
    }
    Ok(remapped)
}

fn remap_data_type(
    data_type: &DataType,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<DataType> {
    match data_type {
        DataType::Null => Ok(DataType::Null),
        DataType::Boolean => Ok(DataType::Boolean),
        DataType::Int8 => Ok(DataType::Int8),
        DataType::Int16 => Ok(DataType::Int16),
        DataType::Int32 => Ok(DataType::Int32),
        DataType::Int64 => Ok(DataType::Int64),
        DataType::UInt8 => Ok(DataType::UInt8),
        DataType::UInt16 => Ok(DataType::UInt16),
        DataType::UInt32 => Ok(DataType::UInt32),
        DataType::UInt64 => Ok(DataType::UInt64),
        DataType::Float16 => Ok(DataType::Float16),
        DataType::Float32 => Ok(DataType::Float32),
        DataType::Float64 => Ok(DataType::Float64),
        DataType::Decimal128 { precision, scale } => Ok(DataType::Decimal128 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal256 { precision, scale } => Ok(DataType::Decimal256 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Utf8 => Ok(DataType::Utf8),
        DataType::LargeUtf8 => Ok(DataType::LargeUtf8),
        DataType::Utf8View => Ok(DataType::Utf8View),
        DataType::Binary => Ok(DataType::Binary),
        DataType::LargeBinary => Ok(DataType::LargeBinary),
        DataType::BinaryView => Ok(DataType::BinaryView),
        DataType::FixedSizeBinary { size } => Ok(DataType::FixedSizeBinary { size: *size }),
        DataType::Date32 => Ok(DataType::Date32),
        DataType::Date64 => Ok(DataType::Date64),
        DataType::Time32 { unit } => Ok(DataType::Time32 { unit: *unit }),
        DataType::Time64 { unit } => Ok(DataType::Time64 { unit: *unit }),
        DataType::Timestamp { unit, zone } => {
            let zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(symbol) => {
                    TimestampZone::Named(require_mapped_symbol(*symbol, symbol_map)?)
                }
            };
            Ok(DataType::Timestamp { unit: *unit, zone })
        }
        DataType::Duration { unit } => Ok(DataType::Duration { unit: *unit }),
        DataType::Interval { unit } => Ok(DataType::Interval { unit: *unit }),
        DataType::List { item } => Ok(DataType::List {
            item: remap_field(item, symbol_map, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field(item, symbol_map, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field(item, symbol_map, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_fields(fields.as_slice(), symbol_map, type_map)?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: require_mapped_symbol(*entry_name, symbol_map)?,
            key: remap_field(key, symbol_map, type_map)?,
            value: remap_field(value, symbol_map, type_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields(fields.as_slice(), symbol_map, type_map)?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: require_mapped_data_type(*key, type_map)?,
            value: require_mapped_data_type(*value, type_map)?,
        }),
    }
}

fn remap_value(value: &Value, symbol_map: &[SymbolId], value_map: &[ValueId]) -> PlanResult<Value> {
    match value {
        Value::Boolean(v) => Ok(Value::Boolean(*v)),
        Value::Int8(v) => Ok(Value::Int8(*v)),
        Value::Int16(v) => Ok(Value::Int16(*v)),
        Value::Int32(v) => Ok(Value::Int32(*v)),
        Value::Int64(v) => Ok(Value::Int64(*v)),
        Value::UInt8(v) => Ok(Value::UInt8(*v)),
        Value::UInt16(v) => Ok(Value::UInt16(*v)),
        Value::UInt32(v) => Ok(Value::UInt32(*v)),
        Value::UInt64(v) => Ok(Value::UInt64(*v)),
        Value::Float16Bits(v) => Ok(Value::Float16Bits(*v)),
        Value::Float32Bits(v) => Ok(Value::Float32Bits(*v)),
        Value::Float64Bits(v) => Ok(Value::Float64Bits(*v)),
        Value::Decimal128(v) => Ok(Value::Decimal128(*v)),
        Value::Decimal256(v) => Ok(Value::Decimal256(v.clone())),
        Value::Utf8(sym) => Ok(Value::Utf8(require_mapped_symbol(*sym, symbol_map)?)),
        Value::Binary(v) => Ok(Value::Binary(v.clone())),
        Value::Date32(v) => Ok(Value::Date32(*v)),
        Value::Date64(v) => Ok(Value::Date64(*v)),
        Value::Time32(v) => Ok(Value::Time32(*v)),
        Value::Time64(v) => Ok(Value::Time64(*v)),
        Value::Timestamp(v) => Ok(Value::Timestamp(*v)),
        Value::Duration(v) => Ok(Value::Duration(*v)),
        Value::IntervalYearMonth(v) => Ok(Value::IntervalYearMonth(*v)),
        Value::IntervalDayTime { days, milliseconds } => Ok(Value::IntervalDayTime {
            days: *days,
            milliseconds: *milliseconds,
        }),
        Value::IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        } => Ok(Value::IntervalMonthDayNano {
            months: *months,
            days: *days,
            nanoseconds: *nanoseconds,
        }),
        Value::List(items) => Ok(Value::List(remap_optional_values(
            items.as_slice(),
            value_map,
        )?)),
        Value::Struct(items) => Ok(Value::Struct(remap_optional_values(
            items.as_slice(),
            value_map,
        )?)),
        Value::Map { keys, values } => Ok(Value::Map {
            keys: remap_optional_values(keys.as_slice(), value_map)?,
            values: remap_optional_values(values.as_slice(), value_map)?,
        }),
    }
}

fn remap_optional_values(
    items: &[Option<ValueId>],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<ValueId>>> {
    let mut out = Vec::with_capacity(items.len());
    for &item in items {
        match item {
            Some(id) => {
                let Some(&mapped) = value_map.get(id.0 as usize) else {
                    return Err(PlanError::InvalidResponse {
                        origin: Origin::none(),
                    });
                };
                out.push(Some(mapped));
            }
            None => out.push(None),
        }
    }
    Ok(out)
}
