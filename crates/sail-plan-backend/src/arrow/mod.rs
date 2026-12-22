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

pub fn resolve_symbol(symbols: &SymbolTable, id: SymbolId) -> PlanBackendResult<String> {
    symbols
        .get(id)
        .map(str::to_owned)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid symbol id {}", id.0)))
}

pub fn metadata_to_arrow(
    symbols: &SymbolTable,
    metadata: &Metadata,
) -> PlanBackendResult<HashMap<String, String>> {
    let mut map = HashMap::with_capacity(metadata.entries.len());
    for entry in &metadata.entries {
        let key = resolve_symbol(symbols, entry.key)?;
        let value = resolve_symbol(symbols, entry.value)?;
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
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    pairs.sort_by(|lhs, rhs| lhs.0.cmp(rhs.0));
    let mut entries = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let key = symbols.intern(key)?;
        let value = symbols.intern(value)?;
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
    let data_type = types
        .get(id.0 as usize)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid data type id {}", id.0)))?;
    match data_type {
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
            let timezone: Option<Arc<str>> = match zone {
                TimestampZone::None => None,
                TimestampZone::Local => Some(Arc::from("UTC")),
                TimestampZone::Named(symbol) => Some(Arc::from(resolve_symbol(symbols, *symbol)?)),
            };
            Ok(ArrowDataType::Timestamp(
                time_unit_to_arrow(*unit),
                timezone,
            ))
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
            for field in fields {
                arrow_fields.push(Arc::new(field_to_arrow(symbols, types, field)?));
            }
            Ok(ArrowDataType::Struct(arrow_fields.into()))
        }
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => {
            let name = resolve_symbol(symbols, *entry_name)?;
            let key = Arc::new(field_to_arrow(symbols, types, key)?);
            let value = Arc::new(field_to_arrow(symbols, types, value)?);
            let entry = Arc::new(ArrowField::new(
                name,
                ArrowDataType::Struct(vec![key, value].into()),
                false,
            ));
            Ok(ArrowDataType::Map(entry, *keys_sorted))
        }
        DataType::Union { fields, mode } => {
            let mut type_ids = Vec::with_capacity(fields.len());
            let mut arrow_fields = Vec::with_capacity(fields.len());
            for union_field in fields {
                type_ids.push(union_field.tag);
                arrow_fields.push(Arc::new(field_to_arrow(
                    symbols,
                    types,
                    &union_field.field,
                )?));
            }
            let union_fields = ArrowUnionFields::try_new(type_ids, arrow_fields)?;
            let union_mode = match mode {
                UnionMode::Sparse => ArrowUnionMode::Sparse,
                UnionMode::Dense => ArrowUnionMode::Dense,
            };
            Ok(ArrowDataType::Union(union_fields, union_mode))
        }
        DataType::Dictionary { key, value } => {
            let key = data_type_to_arrow(symbols, types, *key)?;
            let value = data_type_to_arrow(symbols, types, *value)?;
            Ok(ArrowDataType::Dictionary(Box::new(key), Box::new(value)))
        }
    }
}

pub fn data_type_from_arrow(
    symbols: &mut SymbolTable,
    types: &mut Vec<DataType>,
    data_type: &ArrowDataType,
) -> PlanBackendResult<DataTypeId> {
    let data_type = match data_type {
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
        ArrowDataType::Timestamp(unit, timezone) => {
            let zone = match timezone {
                None => TimestampZone::None,
                Some(name) => TimestampZone::Named(symbols.intern(name.as_ref())?),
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
            let mut converted = Vec::with_capacity(fields.len());
            for field in fields {
                converted.push(field_from_arrow(symbols, types, field)?);
            }
            DataType::Struct { fields: converted }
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
            let entry_name = symbols.intern(entry.name())?;
            let key = field_from_arrow(symbols, types, &entry_fields[0])?;
            let value = field_from_arrow(symbols, types, &entry_fields[1])?;
            DataType::Map {
                entry_name,
                key,
                value,
                keys_sorted: *keys_sorted,
            }
        }
        ArrowDataType::Union(union_fields, union_mode) => {
            let mut converted = Vec::new();
            for (tag, field) in union_fields.iter() {
                converted.push(UnionField {
                    tag,
                    field: field_from_arrow(symbols, types, field)?,
                });
            }
            let mode = match union_mode {
                ArrowUnionMode::Sparse => UnionMode::Sparse,
                ArrowUnionMode::Dense => UnionMode::Dense,
            };
            DataType::Union {
                fields: converted,
                mode,
            }
        }
        ArrowDataType::Dictionary(key, value) => {
            let key = data_type_from_arrow(symbols, types, key)?;
            let value = data_type_from_arrow(symbols, types, value)?;
            DataType::Dictionary { key, value }
        }
        other => {
            return Err(PlanBackendError::Unsupported(format!(
                "Arrow data type {other:?}"
            )));
        }
    };
    let id = DataTypeId(types.len() as u32);
    types.push(data_type);
    Ok(id)
}

pub fn field_to_arrow(
    symbols: &SymbolTable,
    types: &[DataType],
    field: &Field,
) -> PlanBackendResult<ArrowField> {
    let name = resolve_symbol(symbols, field.name)?;
    let data_type = data_type_to_arrow(symbols, types, field.data_type)?;
    let metadata = metadata_to_arrow(symbols, &field.metadata)?;
    let mut arrow_field = ArrowField::new(name, data_type, field.nullable);
    if !metadata.is_empty() {
        arrow_field = arrow_field.with_metadata(metadata);
    }
    Ok(arrow_field)
}

pub fn field_from_arrow(
    symbols: &mut SymbolTable,
    types: &mut Vec<DataType>,
    field: &ArrowField,
) -> PlanBackendResult<Field> {
    let name = symbols.intern(field.name())?;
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
    for field in &schema.fields {
        fields.push(Arc::new(field_to_arrow(symbols, types, field)?));
    }
    let metadata = metadata_to_arrow(symbols, &schema.metadata)?;
    Ok(ArrowSchema::new_with_metadata(fields, metadata))
}

pub fn schema_from_arrow(
    symbols: &mut SymbolTable,
    types: &mut Vec<DataType>,
    schema: &ArrowSchema,
) -> PlanBackendResult<Schema> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        fields.push(field_from_arrow(symbols, types, field)?);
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

pub fn typed_value_to_scalar(
    graph: &PlanGraph,
    typed_value: TypedValue,
) -> PlanBackendResult<ScalarValue> {
    let arrow_type = data_type_to_arrow(graph.symbols(), graph.types(), typed_value.data_type)?;
    let Some(value_id) = typed_value.value else {
        return Ok(ScalarValue::try_from(&arrow_type)?);
    };
    let value = graph
        .value(value_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid value id {}", value_id.0)))?;
    match (value, &arrow_type) {
        (Value::Boolean(boolean), ArrowDataType::Boolean) => {
            Ok(ScalarValue::Boolean(Some(*boolean)))
        }
        (Value::Int8(number), ArrowDataType::Int8) => Ok(ScalarValue::Int8(Some(*number))),
        (Value::Int16(number), ArrowDataType::Int16) => Ok(ScalarValue::Int16(Some(*number))),
        (Value::Int32(number), ArrowDataType::Int32) => Ok(ScalarValue::Int32(Some(*number))),
        (Value::Int64(number), ArrowDataType::Int64) => Ok(ScalarValue::Int64(Some(*number))),
        (Value::UInt8(number), ArrowDataType::UInt8) => Ok(ScalarValue::UInt8(Some(*number))),
        (Value::UInt16(number), ArrowDataType::UInt16) => Ok(ScalarValue::UInt16(Some(*number))),
        (Value::UInt32(number), ArrowDataType::UInt32) => Ok(ScalarValue::UInt32(Some(*number))),
        (Value::UInt64(number), ArrowDataType::UInt64) => Ok(ScalarValue::UInt64(Some(*number))),
        (Value::Float32Bits(bits), ArrowDataType::Float32) => {
            Ok(ScalarValue::Float32(Some(f32::from_bits(*bits))))
        }
        (Value::Float64Bits(bits), ArrowDataType::Float64) => {
            Ok(ScalarValue::Float64(Some(f64::from_bits(*bits))))
        }
        (Value::Decimal128(number), ArrowDataType::Decimal128(precision, scale)) => {
            Ok(ScalarValue::Decimal128(Some(*number), *precision, *scale))
        }
        (Value::Utf8(symbol), ArrowDataType::Utf8) => Ok(ScalarValue::Utf8(Some(resolve_symbol(
            graph.symbols(),
            *symbol,
        )?))),
        (Value::Utf8(symbol), ArrowDataType::LargeUtf8) => Ok(ScalarValue::LargeUtf8(Some(
            resolve_symbol(graph.symbols(), *symbol)?,
        ))),
        (Value::Utf8(symbol), ArrowDataType::Utf8View) => Ok(ScalarValue::Utf8View(Some(
            resolve_symbol(graph.symbols(), *symbol)?,
        ))),
        (Value::Binary(bytes), ArrowDataType::Binary) => {
            Ok(ScalarValue::Binary(Some(bytes.clone())))
        }
        (Value::Binary(bytes), ArrowDataType::LargeBinary) => {
            Ok(ScalarValue::LargeBinary(Some(bytes.clone())))
        }
        (Value::Binary(bytes), ArrowDataType::BinaryView) => {
            Ok(ScalarValue::BinaryView(Some(bytes.clone())))
        }
        (Value::Date32(days), ArrowDataType::Date32) => Ok(ScalarValue::Date32(Some(*days))),
        (Value::Date64(milliseconds), ArrowDataType::Date64) => {
            Ok(ScalarValue::Date64(Some(*milliseconds)))
        }
        (Value::Timestamp(timestamp), ArrowDataType::Timestamp(unit, timezone)) => match unit {
            ArrowTimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                Some(*timestamp),
                timezone.clone(),
            )),
            ArrowTimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
                Some(*timestamp),
                timezone.clone(),
            )),
            ArrowTimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(
                Some(*timestamp),
                timezone.clone(),
            )),
            ArrowTimeUnit::Nanosecond => Ok(ScalarValue::TimestampNanosecond(
                Some(*timestamp),
                timezone.clone(),
            )),
        },
        _ => Err(PlanBackendError::Unsupported(format!(
            "literal value {value:?} with Arrow type {arrow_type:?}"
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
    for (i, (actual_field, expected_field)) in actual
        .fields()
        .iter()
        .zip(expected.fields().iter())
        .enumerate()
    {
        if actual_field.name() != expected_field.name()
            || actual_field.data_type() != expected_field.data_type()
            || actual_field.is_nullable() != expected_field.is_nullable()
            || actual_field.metadata() != expected_field.metadata()
        {
            return Err(PlanBackendError::SchemaMismatch(format!(
                "field mismatch at position {i}: expected {expected_field:?}, got {actual_field:?}"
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
