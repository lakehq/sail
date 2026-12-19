// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{
    DataType as ArrowDataType, Field as ArrowField, IntervalUnit as ArrowIntervalUnit,
    Metadata as ArrowMetadata, Schema as ArrowSchema, TimeUnit as ArrowTimeUnit,
    UnionFields as ArrowUnionFields, UnionMode as ArrowUnionMode,
};
use datafusion_common::ScalarValue;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{
    DataType, Field, IntervalUnit, RelationSchema, Schema, TimeUnit, TimestampZone, UnionField,
    UnionMode,
};
use sail_plan_core::graph::id::{DataTypeId, SymbolId};
use sail_plan_core::graph::metadata::{Metadata, MetadataEntry};
use sail_plan_core::graph::symbol::SymbolTable;
use sail_plan_core::graph::value::{TypedValue, Value};

use crate::error::{PlanBackendError, PlanBackendResult};

pub fn symbol_to_str(symbols: &SymbolTable, id: SymbolId) -> PlanBackendResult<String> {
    let bytes = symbols
        .get_bytes(id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid symbol id {}", id.0)))?;
    String::from_utf8(bytes.to_vec())
        .map_err(|e| PlanBackendError::Admission(format!("symbol {} is not UTF-8: {e}", id.0)))
}

pub fn metadata_to_arrow(
    symbols: &SymbolTable,
    metadata: &Metadata,
) -> PlanBackendResult<HashMap<String, String>> {
    let mut map = HashMap::with_capacity(metadata.entries.len());
    for entry in &metadata.entries {
        let key = symbol_to_str(symbols, entry.key)?;
        let value = symbol_to_str(symbols, entry.value)?;
        map.insert(key, value);
    }
    Ok(map)
}

pub fn metadata_from_arrow(
    symbols: &mut SymbolTable,
    metadata: &ArrowMetadata,
) -> PlanBackendResult<Metadata> {
    let mut pairs: Vec<(&str, &str)> = metadata
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    let mut entries = Vec::with_capacity(pairs.len());
    for (k, v) in pairs {
        let key = symbols.intern_str(k)?;
        let value = symbols.intern_str(v)?;
        entries.push(MetadataEntry { key, value });
    }
    Ok(Metadata { entries })
}

fn time_unit_to_arrow(unit: TimeUnit) -> ArrowTimeUnit {
    match unit {
        TimeUnit::Second => ArrowTimeUnit::Second,
        TimeUnit::Millisecond => ArrowTimeUnit::Millisecond,
        TimeUnit::Microsecond => ArrowTimeUnit::Microsecond,
        TimeUnit::Nanosecond => ArrowTimeUnit::Nanosecond,
    }
}

fn time_unit_from_arrow(unit: ArrowTimeUnit) -> TimeUnit {
    match unit {
        ArrowTimeUnit::Second => TimeUnit::Second,
        ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
    }
}

fn interval_unit_to_arrow(unit: IntervalUnit) -> ArrowIntervalUnit {
    match unit {
        IntervalUnit::YearMonth => ArrowIntervalUnit::YearMonth,
        IntervalUnit::DayTime => ArrowIntervalUnit::DayTime,
        IntervalUnit::MonthDayNano => ArrowIntervalUnit::MonthDayNano,
    }
}

fn interval_unit_from_arrow(unit: ArrowIntervalUnit) -> IntervalUnit {
    match unit {
        ArrowIntervalUnit::YearMonth => IntervalUnit::YearMonth,
        ArrowIntervalUnit::DayTime => IntervalUnit::DayTime,
        ArrowIntervalUnit::MonthDayNano => IntervalUnit::MonthDayNano,
    }
}

pub fn data_type_to_arrow(
    symbols: &SymbolTable,
    types: &[DataType],
    id: DataTypeId,
) -> PlanBackendResult<ArrowDataType> {
    let dt = types
        .get(id.0 as usize)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid data type id {}", id.0)))?;
    match dt {
        DataType::Null => Ok(ArrowDataType::Null),
        DataType::Boolean => Ok(ArrowDataType::Boolean),
        DataType::Int8 => Ok(ArrowDataType::Int8),
        DataType::Int16 => Ok(ArrowDataType::Int16),
        DataType::Int32 => Ok(ArrowDataType::Int32),
        DataType::Int64 => Ok(ArrowDataType::Int64),
        DataType::UInt8 => Ok(ArrowDataType::UInt8),
        DataType::UInt16 => Ok(ArrowDataType::UInt16),
        DataType::UInt32 => Ok(ArrowDataType::UInt32),
        DataType::UInt64 => Ok(ArrowDataType::UInt64),
        DataType::Float16 => Ok(ArrowDataType::Float16),
        DataType::Float32 => Ok(ArrowDataType::Float32),
        DataType::Float64 => Ok(ArrowDataType::Float64),
        DataType::Decimal128 { precision, scale } => {
            Ok(ArrowDataType::Decimal128(*precision, *scale))
        }
        DataType::Decimal256 { precision, scale } => {
            Ok(ArrowDataType::Decimal256(*precision, *scale))
        }
        DataType::Utf8 => Ok(ArrowDataType::Utf8),
        DataType::LargeUtf8 => Ok(ArrowDataType::LargeUtf8),
        DataType::Utf8View => Ok(ArrowDataType::Utf8View),
        DataType::Binary => Ok(ArrowDataType::Binary),
        DataType::LargeBinary => Ok(ArrowDataType::LargeBinary),
        DataType::BinaryView => Ok(ArrowDataType::BinaryView),
        DataType::FixedSizeBinary { size } => Ok(ArrowDataType::FixedSizeBinary(*size)),
        DataType::Date32 => Ok(ArrowDataType::Date32),
        DataType::Date64 => Ok(ArrowDataType::Date64),
        DataType::Time32 { unit } => Ok(ArrowDataType::Time32(time_unit_to_arrow(*unit))),
        DataType::Time64 { unit } => Ok(ArrowDataType::Time64(time_unit_to_arrow(*unit))),
        DataType::Timestamp { unit, zone } => {
            let tz: Option<Arc<str>> = match zone {
                TimestampZone::None => None,
                TimestampZone::Local => Some(Arc::from("UTC")),
                TimestampZone::Named(sym) => Some(Arc::from(symbol_to_str(symbols, *sym)?)),
            };
            Ok(ArrowDataType::Timestamp(time_unit_to_arrow(*unit), tz))
        }
        DataType::Duration { unit } => Ok(ArrowDataType::Duration(time_unit_to_arrow(*unit))),
        DataType::Interval { unit } => Ok(ArrowDataType::Interval(interval_unit_to_arrow(*unit))),
        DataType::List { item } => {
            let arrow_field = field_to_arrow(symbols, types, item)?;
            Ok(ArrowDataType::List(Arc::new(arrow_field)))
        }
        DataType::LargeList { item } => {
            let arrow_field = field_to_arrow(symbols, types, item)?;
            Ok(ArrowDataType::LargeList(Arc::new(arrow_field)))
        }
        DataType::FixedSizeList { item, length } => {
            let arrow_field = field_to_arrow(symbols, types, item)?;
            Ok(ArrowDataType::FixedSizeList(Arc::new(arrow_field), *length))
        }
        DataType::Struct { fields } => {
            let mut arrow_fields = Vec::with_capacity(fields.len());
            for f in fields {
                arrow_fields.push(Arc::new(field_to_arrow(symbols, types, f)?));
            }
            Ok(ArrowDataType::Struct(arrow_fields.into()))
        }
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => {
            let name = symbol_to_str(symbols, *entry_name)?;
            let k = Arc::new(field_to_arrow(symbols, types, key)?);
            let v = Arc::new(field_to_arrow(symbols, types, value)?);
            let entry = Arc::new(ArrowField::new(
                name,
                ArrowDataType::Struct(vec![k, v].into()),
                false,
            ));
            Ok(ArrowDataType::Map(entry, *keys_sorted))
        }
        DataType::Union { fields, mode } => {
            let mut type_ids = Vec::with_capacity(fields.len());
            let mut arrow_fields = Vec::with_capacity(fields.len());
            for uf in fields {
                type_ids.push(uf.tag);
                arrow_fields.push(Arc::new(field_to_arrow(symbols, types, &uf.field)?));
            }
            let ufields = ArrowUnionFields::try_new(type_ids, arrow_fields)?;
            let umode = match mode {
                UnionMode::Sparse => ArrowUnionMode::Sparse,
                UnionMode::Dense => ArrowUnionMode::Dense,
            };
            Ok(ArrowDataType::Union(ufields, umode))
        }
        DataType::Dictionary { key, value } => {
            let k = data_type_to_arrow(symbols, types, *key)?;
            let v = data_type_to_arrow(symbols, types, *value)?;
            Ok(ArrowDataType::Dictionary(Box::new(k), Box::new(v)))
        }
    }
}

pub fn data_type_from_arrow(
    symbols: &mut SymbolTable,
    types: &mut Vec<DataType>,
    dt: &ArrowDataType,
) -> PlanBackendResult<DataTypeId> {
    let core_dt = match dt {
        ArrowDataType::Null => DataType::Null,
        ArrowDataType::Boolean => DataType::Boolean,
        ArrowDataType::Int8 => DataType::Int8,
        ArrowDataType::Int16 => DataType::Int16,
        ArrowDataType::Int32 => DataType::Int32,
        ArrowDataType::Int64 => DataType::Int64,
        ArrowDataType::UInt8 => DataType::UInt8,
        ArrowDataType::UInt16 => DataType::UInt16,
        ArrowDataType::UInt32 => DataType::UInt32,
        ArrowDataType::UInt64 => DataType::UInt64,
        ArrowDataType::Float16 => DataType::Float16,
        ArrowDataType::Float32 => DataType::Float32,
        ArrowDataType::Float64 => DataType::Float64,
        ArrowDataType::Decimal128(precision, scale) => DataType::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        ArrowDataType::Decimal256(precision, scale) => DataType::Decimal256 {
            precision: *precision,
            scale: *scale,
        },
        ArrowDataType::Utf8 => DataType::Utf8,
        ArrowDataType::LargeUtf8 => DataType::LargeUtf8,
        ArrowDataType::Utf8View => DataType::Utf8View,
        ArrowDataType::Binary => DataType::Binary,
        ArrowDataType::LargeBinary => DataType::LargeBinary,
        ArrowDataType::BinaryView => DataType::BinaryView,
        ArrowDataType::FixedSizeBinary(size) => DataType::FixedSizeBinary { size: *size },
        ArrowDataType::Date32 => DataType::Date32,
        ArrowDataType::Date64 => DataType::Date64,
        ArrowDataType::Time32(unit) => DataType::Time32 {
            unit: time_unit_from_arrow(*unit),
        },
        ArrowDataType::Time64(unit) => DataType::Time64 {
            unit: time_unit_from_arrow(*unit),
        },
        ArrowDataType::Timestamp(unit, tz) => {
            let zone = match tz {
                None => TimestampZone::None,
                Some(name) => TimestampZone::Named(symbols.intern_str(name.as_ref())?),
            };
            DataType::Timestamp {
                unit: time_unit_from_arrow(*unit),
                zone,
            }
        }
        ArrowDataType::Duration(unit) => DataType::Duration {
            unit: time_unit_from_arrow(*unit),
        },
        ArrowDataType::Interval(unit) => DataType::Interval {
            unit: interval_unit_from_arrow(*unit),
        },
        ArrowDataType::List(item) => DataType::List {
            item: field_from_arrow(symbols, types, item)?,
        },
        ArrowDataType::LargeList(item) => DataType::LargeList {
            item: field_from_arrow(symbols, types, item)?,
        },
        ArrowDataType::FixedSizeList(item, length) => DataType::FixedSizeList {
            item: field_from_arrow(symbols, types, item)?,
            length: *length,
        },
        ArrowDataType::Struct(fields) => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(field_from_arrow(symbols, types, f)?);
            }
            DataType::Struct { fields: out }
        }
        ArrowDataType::Map(entry, keys_sorted) => {
            let ArrowDataType::Struct(entry_fields) = entry.data_type() else {
                return Err(PlanBackendError::Unsupported(format!(
                    "malformed Arrow Map entry type: {entry:?}"
                )));
            };
            if entry_fields.len() != 2 {
                return Err(PlanBackendError::Unsupported(format!(
                    "Arrow Map entry must have 2 fields, got {}",
                    entry_fields.len()
                )));
            }
            let entry_name = symbols.intern_str(entry.name())?;
            let key = field_from_arrow(symbols, types, &entry_fields[0])?;
            let value = field_from_arrow(symbols, types, &entry_fields[1])?;
            DataType::Map {
                entry_name,
                key,
                value,
                keys_sorted: *keys_sorted,
            }
        }
        ArrowDataType::Union(ufields, umode) => {
            let mut out = Vec::new();
            for (tag, f) in ufields.iter() {
                out.push(UnionField {
                    tag,
                    field: field_from_arrow(symbols, types, f)?,
                });
            }
            let mode = match umode {
                ArrowUnionMode::Sparse => UnionMode::Sparse,
                ArrowUnionMode::Dense => UnionMode::Dense,
            };
            DataType::Union { fields: out, mode }
        }
        ArrowDataType::Dictionary(k, v) => {
            let key = data_type_from_arrow(symbols, types, k)?;
            let value = data_type_from_arrow(symbols, types, v)?;
            DataType::Dictionary { key, value }
        }
        other => {
            return Err(PlanBackendError::Unsupported(format!(
                "Arrow data type {other:?}"
            )));
        }
    };
    let id = DataTypeId(types.len() as u32);
    types.push(core_dt);
    Ok(id)
}

pub fn field_to_arrow(
    symbols: &SymbolTable,
    types: &[DataType],
    field: &Field,
) -> PlanBackendResult<ArrowField> {
    let name = symbol_to_str(symbols, field.name)?;
    let dt = data_type_to_arrow(symbols, types, field.data_type)?;
    let meta = metadata_to_arrow(symbols, &field.metadata)?;
    let mut arrow_field = ArrowField::new(name, dt, field.nullable);
    if !meta.is_empty() {
        arrow_field = arrow_field.with_metadata(meta);
    }
    Ok(arrow_field)
}

pub fn field_from_arrow(
    symbols: &mut SymbolTable,
    types: &mut Vec<DataType>,
    field: &ArrowField,
) -> PlanBackendResult<Field> {
    let name = symbols.intern_str(field.name())?;
    let data_type = data_type_from_arrow(symbols, types, field.data_type())?;
    let metadata = metadata_from_arrow(symbols, field.metadata())?;
    Ok(Field {
        name,
        data_type,
        nullable: field.is_nullable(),
        metadata,
    })
}

pub fn schema_to_arrow(
    symbols: &SymbolTable,
    types: &[DataType],
    schema: &Schema,
) -> PlanBackendResult<ArrowSchema> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    for f in &schema.fields {
        fields.push(Arc::new(field_to_arrow(symbols, types, f)?));
    }
    let meta = metadata_to_arrow(symbols, &schema.metadata)?;
    Ok(ArrowSchema::new_with_metadata(fields, meta))
}

pub fn schema_from_arrow(
    symbols: &mut SymbolTable,
    types: &mut Vec<DataType>,
    schema: &ArrowSchema,
) -> PlanBackendResult<Schema> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        fields.push(field_from_arrow(symbols, types, f)?);
    }
    let metadata = metadata_from_arrow(symbols, schema.metadata())?;
    Ok(Schema { fields, metadata })
}

pub fn relation_schema_to_arrow(
    symbols: &SymbolTable,
    types: &[DataType],
    schema: &RelationSchema,
) -> PlanBackendResult<ArrowSchema> {
    schema_to_arrow(symbols, types, &schema.to_schema())
}

pub fn typed_value_to_scalar(graph: &PlanGraph, tv: TypedValue) -> PlanBackendResult<ScalarValue> {
    let arrow_dt = data_type_to_arrow(graph.symbols(), graph.types(), tv.data_type)?;
    let Some(vid) = tv.value else {
        return Ok(ScalarValue::try_from(&arrow_dt)?);
    };
    let val = graph
        .value(vid)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid value id {}", vid.0)))?;
    match (val, &arrow_dt) {
        (Value::Boolean(b), ArrowDataType::Boolean) => Ok(ScalarValue::Boolean(Some(*b))),
        (Value::Int8(v), ArrowDataType::Int8) => Ok(ScalarValue::Int8(Some(*v))),
        (Value::Int16(v), ArrowDataType::Int16) => Ok(ScalarValue::Int16(Some(*v))),
        (Value::Int32(v), ArrowDataType::Int32) => Ok(ScalarValue::Int32(Some(*v))),
        (Value::Int64(v), ArrowDataType::Int64) => Ok(ScalarValue::Int64(Some(*v))),
        (Value::UInt8(v), ArrowDataType::UInt8) => Ok(ScalarValue::UInt8(Some(*v))),
        (Value::UInt16(v), ArrowDataType::UInt16) => Ok(ScalarValue::UInt16(Some(*v))),
        (Value::UInt32(v), ArrowDataType::UInt32) => Ok(ScalarValue::UInt32(Some(*v))),
        (Value::UInt64(v), ArrowDataType::UInt64) => Ok(ScalarValue::UInt64(Some(*v))),
        (Value::Float32Bits(bits), ArrowDataType::Float32) => {
            Ok(ScalarValue::Float32(Some(f32::from_bits(*bits))))
        }
        (Value::Float64Bits(bits), ArrowDataType::Float64) => {
            Ok(ScalarValue::Float64(Some(f64::from_bits(*bits))))
        }
        (Value::Decimal128(v), ArrowDataType::Decimal128(p, s)) => {
            Ok(ScalarValue::Decimal128(Some(*v), *p, *s))
        }
        (Value::Utf8(sym), ArrowDataType::Utf8) => Ok(ScalarValue::Utf8(Some(symbol_to_str(
            graph.symbols(),
            *sym,
        )?))),
        (Value::Utf8(sym), ArrowDataType::LargeUtf8) => Ok(ScalarValue::LargeUtf8(Some(
            symbol_to_str(graph.symbols(), *sym)?,
        ))),
        (Value::Utf8(sym), ArrowDataType::Utf8View) => Ok(ScalarValue::Utf8View(Some(
            symbol_to_str(graph.symbols(), *sym)?,
        ))),
        (Value::Binary(b), ArrowDataType::Binary) => Ok(ScalarValue::Binary(Some(b.clone()))),
        (Value::Binary(b), ArrowDataType::LargeBinary) => {
            Ok(ScalarValue::LargeBinary(Some(b.clone())))
        }
        (Value::Binary(b), ArrowDataType::BinaryView) => {
            Ok(ScalarValue::BinaryView(Some(b.clone())))
        }
        (Value::Date32(d), ArrowDataType::Date32) => Ok(ScalarValue::Date32(Some(*d))),
        (Value::Date64(d), ArrowDataType::Date64) => Ok(ScalarValue::Date64(Some(*d))),
        (Value::Timestamp(ts), ArrowDataType::Timestamp(unit, tz)) => match unit {
            ArrowTimeUnit::Second => Ok(ScalarValue::TimestampSecond(Some(*ts), tz.clone())),
            ArrowTimeUnit::Millisecond => {
                Ok(ScalarValue::TimestampMillisecond(Some(*ts), tz.clone()))
            }
            ArrowTimeUnit::Microsecond => {
                Ok(ScalarValue::TimestampMicrosecond(Some(*ts), tz.clone()))
            }
            ArrowTimeUnit::Nanosecond => {
                Ok(ScalarValue::TimestampNanosecond(Some(*ts), tz.clone()))
            }
        },
        _ => Err(PlanBackendError::Unsupported(format!(
            "literal value {val:?} with Arrow type {arrow_dt:?}"
        ))),
    }
}

/// Verifies that `actual` matches `expected` by field position, name (including duplicate names),
/// data type, nullability, field metadata, and schema metadata.
pub fn validate_arrow_schema_match(
    actual: &ArrowSchema,
    expected: &ArrowSchema,
) -> PlanBackendResult<()> {
    if actual.fields().len() != expected.fields().len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "expected {} fields, got {}",
            expected.fields().len(),
            actual.fields().len()
        )));
    }
    for (idx, (act, exp)) in actual
        .fields()
        .iter()
        .zip(expected.fields().iter())
        .enumerate()
    {
        if act.name() != exp.name()
            || act.data_type() != exp.data_type()
            || act.is_nullable() != exp.is_nullable()
            || act.metadata() != exp.metadata()
        {
            return Err(PlanBackendError::SchemaMismatch(format!(
                "field mismatch at position {idx}: expected {exp:?}, got {act:?}"
            )));
        }
    }
    if actual.metadata() != expected.metadata() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "schema metadata mismatch: expected {:?}, got {:?}",
            expected.metadata(),
            actual.metadata()
        )));
    }
    Ok(())
}
