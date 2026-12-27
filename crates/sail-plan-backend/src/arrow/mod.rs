// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::Array;
use datafusion_common::ScalarValue;
use sail_plan_core::graph::{
    DataType, DataTypeId, Field, IntervalUnit, Metadata, MetadataEntry, PlanGraph, RelationSchema,
    Schema, SymbolId, SymbolTable, TimeUnit, TimestampZone, TypedValue, UnionField, UnionMode,
    Value, ValueStore,
};

use crate::error::{PlanBackendError, PlanBackendResult};

pub fn require_symbol(symbols: &SymbolTable, id: SymbolId) -> PlanBackendResult<String> {
    symbols
        .get(id)
        .map(str::to_owned)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid symbol id {}", id.0)))
}

pub fn metadata_to_arrow(
    symbols: &SymbolTable,
    metadata: &Metadata,
) -> PlanBackendResult<HashMap<String, String>> {
    metadata
        .entries
        .iter()
        .map(|entry| {
            let key = require_symbol(symbols, entry.key)?;
            let value = require_symbol(symbols, entry.value)?;
            Ok((key, value))
        })
        .collect()
}

pub fn metadata_from_arrow(
    symbols: &mut SymbolTable,
    metadata: &arrow_schema::Metadata,
) -> PlanBackendResult<Metadata> {
    let mut pairs: Vec<(&str, &str)> = metadata
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    pairs.sort_by(|left, right| left.0.cmp(right.0));
    let entries = pairs
        .into_iter()
        .map(|(key, value)| {
            let key = symbols.intern(key)?;
            let value = symbols.intern(value)?;
            Ok(MetadataEntry { key, value })
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;
    Ok(Metadata { entries })
}

pub fn data_type_to_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    id: DataTypeId,
) -> PlanBackendResult<arrow_schema::DataType> {
    let data_type = data_types
        .get(id.0 as usize)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid data type id {}", id.0)))?;
    match data_type {
        DataType::Null => Ok(arrow_schema::DataType::Null),
        DataType::Boolean => Ok(arrow_schema::DataType::Boolean),
        DataType::Int8 => Ok(arrow_schema::DataType::Int8),
        DataType::Int16 => Ok(arrow_schema::DataType::Int16),
        DataType::Int32 => Ok(arrow_schema::DataType::Int32),
        DataType::Int64 => Ok(arrow_schema::DataType::Int64),
        DataType::UInt8 => Ok(arrow_schema::DataType::UInt8),
        DataType::UInt16 => Ok(arrow_schema::DataType::UInt16),
        DataType::UInt32 => Ok(arrow_schema::DataType::UInt32),
        DataType::UInt64 => Ok(arrow_schema::DataType::UInt64),
        DataType::Float16 => Ok(arrow_schema::DataType::Float16),
        DataType::Float32 => Ok(arrow_schema::DataType::Float32),
        DataType::Float64 => Ok(arrow_schema::DataType::Float64),
        DataType::Decimal128 { precision, scale } => {
            Ok(arrow_schema::DataType::Decimal128(*precision, *scale))
        }
        DataType::Decimal256 { precision, scale } => {
            Ok(arrow_schema::DataType::Decimal256(*precision, *scale))
        }
        DataType::Utf8 => Ok(arrow_schema::DataType::Utf8),
        DataType::LargeUtf8 => Ok(arrow_schema::DataType::LargeUtf8),
        DataType::Utf8View => Ok(arrow_schema::DataType::Utf8View),
        DataType::Binary => Ok(arrow_schema::DataType::Binary),
        DataType::LargeBinary => Ok(arrow_schema::DataType::LargeBinary),
        DataType::BinaryView => Ok(arrow_schema::DataType::BinaryView),
        DataType::FixedSizeBinary { size } => Ok(arrow_schema::DataType::FixedSizeBinary(*size)),
        DataType::Date32 => Ok(arrow_schema::DataType::Date32),
        DataType::Date64 => Ok(arrow_schema::DataType::Date64),
        DataType::Time32 { unit } => Ok(arrow_schema::DataType::Time32(time_unit_to_arrow(*unit))),
        DataType::Time64 { unit } => Ok(arrow_schema::DataType::Time64(time_unit_to_arrow(*unit))),
        DataType::Timestamp { unit, zone } => {
            let timezone: Option<Arc<str>> = match zone {
                TimestampZone::None => None,
                TimestampZone::Local => Some(Arc::from("UTC")),
                TimestampZone::Named(symbol) => Some(Arc::from(require_symbol(symbols, *symbol)?)),
            };
            Ok(arrow_schema::DataType::Timestamp(
                time_unit_to_arrow(*unit),
                timezone,
            ))
        }
        DataType::Duration { unit } => {
            Ok(arrow_schema::DataType::Duration(time_unit_to_arrow(*unit)))
        }
        DataType::Interval { unit } => Ok(arrow_schema::DataType::Interval(
            interval_unit_to_arrow(*unit),
        )),
        DataType::List { item } => {
            let arrow_field = field_to_arrow(symbols, data_types, item)?;
            Ok(arrow_schema::DataType::List(Arc::new(arrow_field)))
        }
        DataType::LargeList { item } => {
            let arrow_field = field_to_arrow(symbols, data_types, item)?;
            Ok(arrow_schema::DataType::LargeList(Arc::new(arrow_field)))
        }
        DataType::FixedSizeList { item, length } => {
            let arrow_field = field_to_arrow(symbols, data_types, item)?;
            Ok(arrow_schema::DataType::FixedSizeList(
                Arc::new(arrow_field),
                *length,
            ))
        }
        DataType::Struct { fields } => {
            let arrow_fields = fields
                .iter()
                .map(|field| Ok(Arc::new(field_to_arrow(symbols, data_types, field)?)))
                .collect::<PlanBackendResult<Vec<_>>>()?;
            Ok(arrow_schema::DataType::Struct(arrow_fields.into()))
        }
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => {
            let name = require_symbol(symbols, *entry_name)?;
            let key = Arc::new(field_to_arrow(symbols, data_types, key)?);
            let value = Arc::new(field_to_arrow(symbols, data_types, value)?);
            let entry = Arc::new(arrow_schema::Field::new(
                name,
                arrow_schema::DataType::Struct(vec![key, value].into()),
                false,
            ));
            Ok(arrow_schema::DataType::Map(entry, *keys_sorted))
        }
        DataType::Union { fields, mode } => {
            let type_ids: Vec<i8> = fields.iter().map(|union_field| union_field.tag).collect();
            let arrow_fields = fields
                .iter()
                .map(|union_field| {
                    Ok(Arc::new(field_to_arrow(
                        symbols,
                        data_types,
                        &union_field.field,
                    )?))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let union_fields = arrow_schema::UnionFields::try_new(type_ids, arrow_fields)?;
            let union_mode = match mode {
                UnionMode::Sparse => arrow_schema::UnionMode::Sparse,
                UnionMode::Dense => arrow_schema::UnionMode::Dense,
            };
            Ok(arrow_schema::DataType::Union(union_fields, union_mode))
        }
        DataType::Dictionary { key, value } => {
            if key.0 >= id.0 || value.0 >= id.0 {
                return Err(PlanBackendError::Admission(format!(
                    "cyclic or out-of-order dictionary data type id {} (key={}, value={})",
                    id.0, key.0, value.0
                )));
            }
            let key = data_type_to_arrow(symbols, data_types, *key)?;
            let value = data_type_to_arrow(symbols, data_types, *value)?;
            Ok(arrow_schema::DataType::Dictionary(
                Box::new(key),
                Box::new(value),
            ))
        }
    }
}

pub fn data_type_from_arrow(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    data_type: &arrow_schema::DataType,
) -> PlanBackendResult<DataTypeId> {
    let data_type = match data_type {
        arrow_schema::DataType::Null => DataType::Null,
        arrow_schema::DataType::Boolean => DataType::Boolean,
        arrow_schema::DataType::Int8 => DataType::Int8,
        arrow_schema::DataType::Int16 => DataType::Int16,
        arrow_schema::DataType::Int32 => DataType::Int32,
        arrow_schema::DataType::Int64 => DataType::Int64,
        arrow_schema::DataType::UInt8 => DataType::UInt8,
        arrow_schema::DataType::UInt16 => DataType::UInt16,
        arrow_schema::DataType::UInt32 => DataType::UInt32,
        arrow_schema::DataType::UInt64 => DataType::UInt64,
        arrow_schema::DataType::Float16 => DataType::Float16,
        arrow_schema::DataType::Float32 => DataType::Float32,
        arrow_schema::DataType::Float64 => DataType::Float64,
        arrow_schema::DataType::Decimal32(precision, scale)
        | arrow_schema::DataType::Decimal64(precision, scale)
        | arrow_schema::DataType::Decimal128(precision, scale) => DataType::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        arrow_schema::DataType::Decimal256(precision, scale) => DataType::Decimal256 {
            precision: *precision,
            scale: *scale,
        },
        arrow_schema::DataType::Utf8 => DataType::Utf8,
        arrow_schema::DataType::LargeUtf8 => DataType::LargeUtf8,
        arrow_schema::DataType::Utf8View => DataType::Utf8View,
        arrow_schema::DataType::Binary => DataType::Binary,
        arrow_schema::DataType::LargeBinary => DataType::LargeBinary,
        arrow_schema::DataType::BinaryView => DataType::BinaryView,
        arrow_schema::DataType::FixedSizeBinary(size) => DataType::FixedSizeBinary { size: *size },
        arrow_schema::DataType::Date32 => DataType::Date32,
        arrow_schema::DataType::Date64 => DataType::Date64,
        arrow_schema::DataType::Time32(unit) => DataType::Time32 {
            unit: time_unit_from_arrow(*unit),
        },
        arrow_schema::DataType::Time64(unit) => DataType::Time64 {
            unit: time_unit_from_arrow(*unit),
        },
        arrow_schema::DataType::Timestamp(unit, timezone) => {
            let zone = match timezone {
                None => TimestampZone::None,
                Some(name) => TimestampZone::Named(symbols.intern(name.as_ref())?),
            };
            DataType::Timestamp {
                unit: time_unit_from_arrow(*unit),
                zone,
            }
        }
        arrow_schema::DataType::Duration(unit) => DataType::Duration {
            unit: time_unit_from_arrow(*unit),
        },
        arrow_schema::DataType::Interval(unit) => DataType::Interval {
            unit: interval_unit_from_arrow(*unit),
        },
        arrow_schema::DataType::List(item) | arrow_schema::DataType::ListView(item) => {
            DataType::List {
                item: field_from_arrow(symbols, data_types, item)?,
            }
        }
        arrow_schema::DataType::LargeList(item) | arrow_schema::DataType::LargeListView(item) => {
            DataType::LargeList {
                item: field_from_arrow(symbols, data_types, item)?,
            }
        }
        arrow_schema::DataType::FixedSizeList(item, length) => DataType::FixedSizeList {
            item: field_from_arrow(symbols, data_types, item)?,
            length: *length,
        },
        arrow_schema::DataType::Struct(fields) => {
            let converted = fields
                .iter()
                .map(|field| field_from_arrow(symbols, data_types, field))
                .collect::<PlanBackendResult<Vec<_>>>()?;
            DataType::Struct { fields: converted }
        }
        arrow_schema::DataType::Map(entry, keys_sorted) => {
            let arrow_schema::DataType::Struct(entry_fields) = entry.data_type() else {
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
            let key = field_from_arrow(symbols, data_types, &entry_fields[0])?;
            let value = field_from_arrow(symbols, data_types, &entry_fields[1])?;
            DataType::Map {
                entry_name,
                key,
                value,
                keys_sorted: *keys_sorted,
            }
        }
        arrow_schema::DataType::Union(union_fields, union_mode) => {
            let converted = union_fields
                .iter()
                .map(|(tag, field)| {
                    Ok(UnionField {
                        tag,
                        field: field_from_arrow(symbols, data_types, field)?,
                    })
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let mode = match union_mode {
                arrow_schema::UnionMode::Sparse => UnionMode::Sparse,
                arrow_schema::UnionMode::Dense => UnionMode::Dense,
            };
            DataType::Union {
                fields: converted,
                mode,
            }
        }
        arrow_schema::DataType::Dictionary(key, value) => {
            let key = data_type_from_arrow(symbols, data_types, key)?;
            let value = data_type_from_arrow(symbols, data_types, value)?;
            DataType::Dictionary { key, value }
        }
        other => {
            return Err(PlanBackendError::Unsupported(format!(
                "Arrow data type {other:?}"
            )));
        }
    };
    let id = DataTypeId(data_types.len() as u32);
    data_types.push(data_type);
    Ok(id)
}

pub fn field_to_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    field: &Field,
) -> PlanBackendResult<arrow_schema::Field> {
    let name = require_symbol(symbols, field.name)?;
    let data_type = data_type_to_arrow(symbols, data_types, field.data_type)?;
    let mut metadata = metadata_to_arrow(symbols, &field.metadata)?;
    metadata.remove("__sail_hidden_metadata");
    let mut arrow_field = arrow_schema::Field::new(name, data_type, field.nullable);
    if !metadata.is_empty() {
        arrow_field = arrow_field.with_metadata(metadata);
    }
    Ok(arrow_field)
}

pub fn field_from_arrow(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    field: &arrow_schema::Field,
) -> PlanBackendResult<Field> {
    let name = symbols.intern(field.name())?;
    let data_type = data_type_from_arrow(symbols, data_types, field.data_type())?;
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
    data_types: &[DataType],
    schema: &Schema,
) -> PlanBackendResult<arrow_schema::Schema> {
    let fields = schema
        .fields
        .iter()
        .map(|field| Ok(Arc::new(field_to_arrow(symbols, data_types, field)?)))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let metadata = metadata_to_arrow(symbols, &schema.metadata)?;
    Ok(arrow_schema::Schema::new_with_metadata(fields, metadata))
}

pub fn schema_from_arrow(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    schema: &arrow_schema::Schema,
) -> PlanBackendResult<Schema> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| field_from_arrow(symbols, data_types, field))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let metadata = metadata_from_arrow(symbols, schema.metadata())?;
    Ok(Schema { fields, metadata })
}

pub fn relation_schema_to_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    schema: &RelationSchema,
) -> PlanBackendResult<arrow_schema::Schema> {
    schema_to_arrow(symbols, data_types, &schema.to_schema())
}

/// Relabels all timezone-aware `Timestamp(unit, Some(_))` types in `schema` (including nested
/// containers) to use the Arrow timezone label of `session_timezone`.
pub fn relabel_schema_timestamps(
    schema: &arrow_schema::Schema,
    session_timezone: &str,
) -> arrow_schema::Schema {
    let tz_label: Arc<str> = Arc::from(
        sail_common_datafusion::utils::datetime::arrow_timezone_label(session_timezone).as_ref(),
    );
    let fields: Vec<Arc<arrow_schema::Field>> = schema
        .fields()
        .iter()
        .map(|field| Arc::new(relabel_field_timestamps(field, &tz_label)))
        .collect();
    arrow_schema::Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn relabel_field_timestamps(
    field: &arrow_schema::Field,
    tz_label: &Arc<str>,
) -> arrow_schema::Field {
    let dt = relabel_data_type_timestamps(field.data_type(), tz_label);
    field.clone().with_data_type(dt)
}

fn relabel_data_type_timestamps(
    dt: &arrow_schema::DataType,
    tz_label: &Arc<str>,
) -> arrow_schema::DataType {
    match dt {
        arrow_schema::DataType::Timestamp(unit, Some(_)) => {
            arrow_schema::DataType::Timestamp(*unit, Some(Arc::clone(tz_label)))
        }
        arrow_schema::DataType::List(field) => {
            arrow_schema::DataType::List(Arc::new(relabel_field_timestamps(field, tz_label)))
        }
        arrow_schema::DataType::LargeList(field) => {
            arrow_schema::DataType::LargeList(Arc::new(relabel_field_timestamps(field, tz_label)))
        }
        arrow_schema::DataType::FixedSizeList(field, len) => arrow_schema::DataType::FixedSizeList(
            Arc::new(relabel_field_timestamps(field, tz_label)),
            *len,
        ),
        arrow_schema::DataType::Struct(fields) => arrow_schema::DataType::Struct(
            fields
                .iter()
                .map(|f| Arc::new(relabel_field_timestamps(f, tz_label)))
                .collect(),
        ),
        arrow_schema::DataType::Map(field, sorted) => arrow_schema::DataType::Map(
            Arc::new(relabel_field_timestamps(field, tz_label)),
            *sorted,
        ),
        other => other.clone(),
    }
}

/// Returns true when `from` and `to` differ only in the timezone label of timezone-aware
/// `Timestamp(unit, Some(_))` types (a zero-cost metadata-only Arrow cast).
pub(crate) fn is_timestamp_relabel_only(
    from: &arrow_schema::DataType,
    to: &arrow_schema::DataType,
) -> bool {
    if from == to {
        return false;
    }
    match (from, to) {
        (
            arrow_schema::DataType::Timestamp(u1, Some(_)),
            arrow_schema::DataType::Timestamp(u2, Some(_)),
        ) => u1 == u2,
        (arrow_schema::DataType::List(a), arrow_schema::DataType::List(b))
        | (arrow_schema::DataType::LargeList(a), arrow_schema::DataType::LargeList(b)) => {
            is_timestamp_relabel_only(a.data_type(), b.data_type())
        }
        (
            arrow_schema::DataType::FixedSizeList(a, la),
            arrow_schema::DataType::FixedSizeList(b, lb),
        ) => la == lb && is_timestamp_relabel_only(a.data_type(), b.data_type()),
        (arrow_schema::DataType::Struct(a), arrow_schema::DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(fa, fb)| {
                    fa.name() == fb.name()
                        && (fa.data_type() == fb.data_type()
                            || is_timestamp_relabel_only(fa.data_type(), fb.data_type()))
                })
        }
        (arrow_schema::DataType::Map(a, sa), arrow_schema::DataType::Map(b, sb)) => {
            sa == sb && is_timestamp_relabel_only(a.data_type(), b.data_type())
        }
        _ => false,
    }
}

/// Converts a `RelationSchema` to an Arrow `Schema` whose top-level field names use unique
/// internal `#<attribute_id>` identifiers while preserving user-facing nested `Struct` field
/// names, data types, nullability, and metadata.
pub fn relation_schema_to_internal_arrow(
    symbols: &SymbolTable,
    data_types: &[DataType],
    schema: &RelationSchema,
) -> PlanBackendResult<arrow_schema::Schema> {
    let mut seen: HashSet<u32> = HashSet::with_capacity(schema.attributes.len());
    let fields = schema
        .attributes
        .iter()
        .enumerate()
        .map(|(slot_idx, attribute)| {
            let internal_name = if seen.insert(attribute.id.0) {
                format!("#{}", attribute.id.0)
            } else {
                format!("#{}__slot_{slot_idx}", attribute.id.0)
            };
            let arrow_field =
                field_to_arrow(symbols, data_types, &attribute.field)?.with_name(internal_name);
            Ok(Arc::new(arrow_field))
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let metadata = metadata_to_arrow(symbols, &schema.metadata)?;
    Ok(arrow_schema::Schema::new_with_metadata(fields, metadata))
}

pub fn scalar_to_typed_value(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    values: &mut sail_plan_core::graph::ValueStore,
    scalar: &ScalarValue,
) -> PlanBackendResult<TypedValue> {
    let data_type = data_type_from_arrow(symbols, data_types, &scalar.data_type())?;
    if scalar.is_null() {
        return Ok(TypedValue {
            data_type,
            value: None,
        });
    }
    let val = match scalar {
        ScalarValue::Boolean(Some(v)) => Value::Boolean(*v),
        ScalarValue::Int8(Some(v)) => Value::Int8(*v),
        ScalarValue::Int16(Some(v)) => Value::Int16(*v),
        ScalarValue::Int32(Some(v)) => Value::Int32(*v),
        ScalarValue::Int64(Some(v)) => Value::Int64(*v),
        ScalarValue::UInt8(Some(v)) => Value::UInt8(*v),
        ScalarValue::UInt16(Some(v)) => Value::UInt16(*v),
        ScalarValue::UInt32(Some(v)) => Value::UInt32(*v),
        ScalarValue::UInt64(Some(v)) => Value::UInt64(*v),
        ScalarValue::Float16(Some(v)) => Value::Float16Bits(v.to_bits()),
        ScalarValue::Float32(Some(v)) => Value::Float32Bits(v.to_bits()),
        ScalarValue::Float64(Some(v)) => Value::Float64Bits(v.to_bits()),
        ScalarValue::Decimal128(Some(v), _, _) => Value::Decimal128(*v),
        ScalarValue::Decimal256(Some(v), _, _) => Value::Decimal256(v.to_le_bytes().to_vec()),
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => Value::Utf8(symbols.intern(v)?),
        ScalarValue::Binary(Some(v))
        | ScalarValue::LargeBinary(Some(v))
        | ScalarValue::BinaryView(Some(v))
        | ScalarValue::FixedSizeBinary(_, Some(v)) => Value::Binary(v.clone()),
        ScalarValue::Date32(Some(v)) => Value::Date32(*v),
        ScalarValue::Date64(Some(v)) => Value::Date64(*v),
        ScalarValue::Time32Second(Some(v)) | ScalarValue::Time32Millisecond(Some(v)) => {
            Value::Time32(*v)
        }
        ScalarValue::Time64Microsecond(Some(v)) | ScalarValue::Time64Nanosecond(Some(v)) => {
            Value::Time64(*v)
        }
        ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => Value::Timestamp(*v),
        ScalarValue::DurationSecond(Some(v))
        | ScalarValue::DurationMillisecond(Some(v))
        | ScalarValue::DurationMicrosecond(Some(v))
        | ScalarValue::DurationNanosecond(Some(v)) => Value::Duration(*v),
        ScalarValue::IntervalYearMonth(Some(v)) => Value::IntervalYearMonth(*v),
        ScalarValue::IntervalDayTime(Some(v)) => Value::IntervalDayTime {
            days: v.days,
            milliseconds: v.milliseconds,
        },
        ScalarValue::IntervalMonthDayNano(Some(v)) => Value::IntervalMonthDayNano {
            months: v.months,
            days: v.days,
            nanoseconds: v.nanoseconds,
        },
        ScalarValue::List(arr) => {
            let elem_arr = arr.value(0);
            let mut items = Vec::with_capacity(elem_arr.len());
            for i in 0..elem_arr.len() {
                let elem = ScalarValue::try_from_array(&elem_arr, i)?;
                let tv = scalar_to_typed_value(symbols, data_types, values, &elem)?;
                items.push(tv.value);
            }
            Value::List(items)
        }
        ScalarValue::LargeList(arr) => {
            let elem_arr = arr.value(0);
            let mut items = Vec::with_capacity(elem_arr.len());
            for i in 0..elem_arr.len() {
                let elem = ScalarValue::try_from_array(&elem_arr, i)?;
                let tv = scalar_to_typed_value(symbols, data_types, values, &elem)?;
                items.push(tv.value);
            }
            Value::List(items)
        }
        ScalarValue::FixedSizeList(arr) => {
            let elem_arr = arr.value(0);
            let mut items = Vec::with_capacity(elem_arr.len());
            for i in 0..elem_arr.len() {
                let elem = ScalarValue::try_from_array(&elem_arr, i)?;
                let tv = scalar_to_typed_value(symbols, data_types, values, &elem)?;
                items.push(tv.value);
            }
            Value::List(items)
        }
        ScalarValue::Struct(arr) => {
            let mut fields = Vec::with_capacity(arr.num_columns());
            for col in arr.columns() {
                let elem = ScalarValue::try_from_array(col, 0)?;
                let tv = scalar_to_typed_value(symbols, data_types, values, &elem)?;
                fields.push(tv.value);
            }
            Value::Struct(fields)
        }
        ScalarValue::Map(arr) => {
            let entries = arr.value(0);
            let key_col = entries.column(0);
            let val_col = entries.column(1);
            let mut keys = Vec::with_capacity(entries.len());
            let mut vals = Vec::with_capacity(entries.len());
            for i in 0..entries.len() {
                let k = ScalarValue::try_from_array(key_col, i)?;
                let v = ScalarValue::try_from_array(val_col, i)?;
                let k_tv = scalar_to_typed_value(symbols, data_types, values, &k)?;
                let v_tv = scalar_to_typed_value(symbols, data_types, values, &v)?;
                keys.push(k_tv.value);
                vals.push(v_tv.value);
            }
            Value::Map { keys, values: vals }
        }
        other => {
            return Err(PlanBackendError::Unsupported(format!(
                "converting ScalarValue to portable TypedValue: {other:?}"
            )));
        }
    };
    let value_id = values.add(val)?;
    Ok(TypedValue {
        data_type,
        value: Some(value_id),
    })
}

pub fn typed_value_to_scalar(
    graph: &PlanGraph,
    typed_value: TypedValue,
) -> PlanBackendResult<ScalarValue> {
    typed_value_to_scalar_from_tables(
        graph.symbols(),
        graph.data_types(),
        graph.values(),
        typed_value,
    )
}

pub fn typed_value_to_scalar_from_tables(
    symbols: &SymbolTable,
    data_types: &[DataType],
    values: &ValueStore,
    typed_value: TypedValue,
) -> PlanBackendResult<ScalarValue> {
    let arrow_type = data_type_to_arrow(symbols, data_types, typed_value.data_type)?;
    let Some(value_id) = typed_value.value else {
        return Ok(ScalarValue::try_from(&arrow_type)?);
    };
    let value = values
        .get(value_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid value id {}", value_id.0)))?;
    match (value, &arrow_type) {
        (Value::Boolean(boolean), arrow_schema::DataType::Boolean) => {
            Ok(ScalarValue::Boolean(Some(*boolean)))
        }
        (Value::Int8(number), arrow_schema::DataType::Int8) => Ok(ScalarValue::Int8(Some(*number))),
        (Value::Int16(number), arrow_schema::DataType::Int16) => {
            Ok(ScalarValue::Int16(Some(*number)))
        }
        (Value::Int32(number), arrow_schema::DataType::Int32) => {
            Ok(ScalarValue::Int32(Some(*number)))
        }
        (Value::Int64(number), arrow_schema::DataType::Int64) => {
            Ok(ScalarValue::Int64(Some(*number)))
        }
        (Value::UInt8(number), arrow_schema::DataType::UInt8) => {
            Ok(ScalarValue::UInt8(Some(*number)))
        }
        (Value::UInt16(number), arrow_schema::DataType::UInt16) => {
            Ok(ScalarValue::UInt16(Some(*number)))
        }
        (Value::UInt32(number), arrow_schema::DataType::UInt32) => {
            Ok(ScalarValue::UInt32(Some(*number)))
        }
        (Value::UInt64(number), arrow_schema::DataType::UInt64) => {
            Ok(ScalarValue::UInt64(Some(*number)))
        }
        (Value::Float16Bits(bits), arrow_schema::DataType::Float16) => {
            Ok(ScalarValue::Float16(Some(half::f16::from_bits(*bits))))
        }
        (Value::Float32Bits(bits), arrow_schema::DataType::Float32) => {
            Ok(ScalarValue::Float32(Some(f32::from_bits(*bits))))
        }
        (Value::Float64Bits(bits), arrow_schema::DataType::Float64) => {
            Ok(ScalarValue::Float64(Some(f64::from_bits(*bits))))
        }
        (Value::Decimal128(number), arrow_schema::DataType::Decimal128(precision, scale)) => {
            Ok(ScalarValue::Decimal128(Some(*number), *precision, *scale))
        }
        (Value::Decimal256(bytes), arrow_schema::DataType::Decimal256(precision, scale)) => {
            let arr: [u8; 32] = bytes.as_slice().try_into().map_err(|_| {
                PlanBackendError::Admission(format!(
                    "invalid Decimal256 byte length {}",
                    bytes.len()
                ))
            })?;
            Ok(ScalarValue::Decimal256(
                Some(arrow::datatypes::i256::from_le_bytes(arr)),
                *precision,
                *scale,
            ))
        }
        (Value::Utf8(symbol), arrow_schema::DataType::Utf8) => {
            Ok(ScalarValue::Utf8(Some(require_symbol(symbols, *symbol)?)))
        }
        (Value::Utf8(symbol), arrow_schema::DataType::LargeUtf8) => Ok(ScalarValue::LargeUtf8(
            Some(require_symbol(symbols, *symbol)?),
        )),
        (Value::Utf8(symbol), arrow_schema::DataType::Utf8View) => Ok(ScalarValue::Utf8View(Some(
            require_symbol(symbols, *symbol)?,
        ))),
        (Value::Binary(bytes), arrow_schema::DataType::Binary) => {
            Ok(ScalarValue::Binary(Some(bytes.clone())))
        }
        (Value::Binary(bytes), arrow_schema::DataType::LargeBinary) => {
            Ok(ScalarValue::LargeBinary(Some(bytes.clone())))
        }
        (Value::Binary(bytes), arrow_schema::DataType::BinaryView) => {
            Ok(ScalarValue::BinaryView(Some(bytes.clone())))
        }
        (Value::Binary(bytes), arrow_schema::DataType::FixedSizeBinary(size)) => {
            Ok(ScalarValue::FixedSizeBinary(*size, Some(bytes.clone())))
        }
        (Value::Date32(days), arrow_schema::DataType::Date32) => {
            Ok(ScalarValue::Date32(Some(*days)))
        }
        (Value::Date64(milliseconds), arrow_schema::DataType::Date64) => {
            Ok(ScalarValue::Date64(Some(*milliseconds)))
        }
        (Value::Time32(val), arrow_schema::DataType::Time32(unit)) => match unit {
            arrow_schema::TimeUnit::Second => Ok(ScalarValue::Time32Second(Some(*val))),
            arrow_schema::TimeUnit::Millisecond => Ok(ScalarValue::Time32Millisecond(Some(*val))),
            _ => Err(PlanBackendError::Unsupported(format!(
                "invalid Time32 unit {unit:?}"
            ))),
        },
        (Value::Time64(val), arrow_schema::DataType::Time64(unit)) => match unit {
            arrow_schema::TimeUnit::Microsecond => Ok(ScalarValue::Time64Microsecond(Some(*val))),
            arrow_schema::TimeUnit::Nanosecond => Ok(ScalarValue::Time64Nanosecond(Some(*val))),
            _ => Err(PlanBackendError::Unsupported(format!(
                "invalid Time64 unit {unit:?}"
            ))),
        },
        (Value::IntervalYearMonth(months), arrow_schema::DataType::Interval(_)) => {
            Ok(ScalarValue::IntervalYearMonth(Some(*months)))
        }
        (Value::IntervalDayTime { days, milliseconds }, arrow_schema::DataType::Interval(_)) => {
            Ok(ScalarValue::IntervalDayTime(Some(
                arrow::datatypes::IntervalDayTime::new(*days, *milliseconds),
            )))
        }
        (
            Value::IntervalMonthDayNano {
                months,
                days,
                nanoseconds,
            },
            arrow_schema::DataType::Interval(_),
        ) => Ok(ScalarValue::IntervalMonthDayNano(Some(
            arrow::datatypes::IntervalMonthDayNano::new(*months, *days, *nanoseconds),
        ))),
        (Value::Duration(val), arrow_schema::DataType::Duration(unit)) => match unit {
            arrow_schema::TimeUnit::Second => Ok(ScalarValue::DurationSecond(Some(*val))),
            arrow_schema::TimeUnit::Millisecond => Ok(ScalarValue::DurationMillisecond(Some(*val))),
            arrow_schema::TimeUnit::Microsecond => Ok(ScalarValue::DurationMicrosecond(Some(*val))),
            arrow_schema::TimeUnit::Nanosecond => Ok(ScalarValue::DurationNanosecond(Some(*val))),
        },
        (Value::Timestamp(timestamp), arrow_schema::DataType::Timestamp(unit, timezone)) => {
            match unit {
                arrow_schema::TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                    Some(*timestamp),
                    timezone.clone(),
                )),
                arrow_schema::TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
                    Some(*timestamp),
                    timezone.clone(),
                )),
                arrow_schema::TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(
                    Some(*timestamp),
                    timezone.clone(),
                )),
                arrow_schema::TimeUnit::Nanosecond => Ok(ScalarValue::TimestampNanosecond(
                    Some(*timestamp),
                    timezone.clone(),
                )),
            }
        }
        (Value::List(items), arrow_schema::DataType::List(item_field)) => {
            let Some(DataType::List { item }) = data_types.get(typed_value.data_type.0 as usize)
            else {
                return Err(PlanBackendError::Admission(
                    "mismatched list data type for list value".to_string(),
                ));
            };
            let child_array = build_array_from_opt_values(
                symbols,
                data_types,
                values,
                items,
                item.data_type,
                item_field.data_type(),
            )?;
            let offsets = arrow::buffer::OffsetBuffer::from_lengths([items.len()]);
            let list_array = arrow::array::ListArray::try_new(
                Arc::clone(item_field),
                offsets,
                child_array,
                None,
            )?;
            Ok(ScalarValue::List(Arc::new(list_array)))
        }
        (Value::List(items), arrow_schema::DataType::LargeList(item_field)) => {
            let Some(DataType::LargeList { item }) =
                data_types.get(typed_value.data_type.0 as usize)
            else {
                return Err(PlanBackendError::Admission(
                    "mismatched large list data type for list value".to_string(),
                ));
            };
            let child_array = build_array_from_opt_values(
                symbols,
                data_types,
                values,
                items,
                item.data_type,
                item_field.data_type(),
            )?;
            let offsets = arrow::buffer::OffsetBuffer::<i64>::from_lengths([items.len()]);
            let list_array = arrow::array::LargeListArray::try_new(
                Arc::clone(item_field),
                offsets,
                child_array,
                None,
            )?;
            Ok(ScalarValue::LargeList(Arc::new(list_array)))
        }
        (Value::List(items), arrow_schema::DataType::FixedSizeList(item_field, size)) => {
            let Some(DataType::FixedSizeList { item, .. }) =
                data_types.get(typed_value.data_type.0 as usize)
            else {
                return Err(PlanBackendError::Admission(
                    "mismatched fixed-size list data type for list value".to_string(),
                ));
            };
            let child_array = build_array_from_opt_values(
                symbols,
                data_types,
                values,
                items,
                item.data_type,
                item_field.data_type(),
            )?;
            let list_array = arrow::array::FixedSizeListArray::try_new(
                Arc::clone(item_field),
                *size,
                child_array,
                None,
            )?;
            Ok(ScalarValue::FixedSizeList(Arc::new(list_array)))
        }
        (Value::Struct(field_vals), arrow_schema::DataType::Struct(arrow_fields)) => {
            let Some(DataType::Struct { fields }) =
                data_types.get(typed_value.data_type.0 as usize)
            else {
                return Err(PlanBackendError::Admission(
                    "mismatched struct data type for struct value".to_string(),
                ));
            };
            if field_vals.len() != fields.len() || field_vals.len() != arrow_fields.len() {
                return Err(PlanBackendError::Admission(
                    "struct literal field count mismatch".to_string(),
                ));
            }
            if arrow_fields.is_empty() {
                return Ok(ScalarValue::Struct(Arc::new(
                    arrow::array::StructArray::new_empty_fields(1, None),
                )));
            }
            let mut columns = Vec::with_capacity(field_vals.len());
            for (val_opt, field) in field_vals.iter().zip(fields.iter()) {
                let scalar = typed_value_to_scalar_from_tables(
                    symbols,
                    data_types,
                    values,
                    TypedValue {
                        data_type: field.data_type,
                        value: *val_opt,
                    },
                )?;
                columns.push(scalar.to_array_of_size(1)?);
            }
            let struct_array =
                arrow::array::StructArray::try_new(arrow_fields.clone(), columns, None)?;
            Ok(ScalarValue::Struct(Arc::new(struct_array)))
        }
        (
            Value::Map {
                keys,
                values: map_vals,
            },
            arrow_schema::DataType::Map(entries_field, ordered),
        ) => {
            let Some(DataType::Map { key, value, .. }) =
                data_types.get(typed_value.data_type.0 as usize)
            else {
                return Err(PlanBackendError::Admission(
                    "mismatched map data type for map value".to_string(),
                ));
            };
            let arrow_schema::DataType::Struct(entry_fields) = entries_field.data_type() else {
                return Err(PlanBackendError::Admission(
                    "expected struct entries field in Arrow Map type".to_string(),
                ));
            };
            if keys.len() != map_vals.len() || entry_fields.len() != 2 {
                return Err(PlanBackendError::Admission(
                    "invalid map literal entry layout".to_string(),
                ));
            }
            let key_arr = build_array_from_opt_values(
                symbols,
                data_types,
                values,
                keys,
                key.data_type,
                entry_fields[0].data_type(),
            )?;
            let val_arr = build_array_from_opt_values(
                symbols,
                data_types,
                values,
                map_vals,
                value.data_type,
                entry_fields[1].data_type(),
            )?;
            let entries = arrow::array::StructArray::try_new(
                entry_fields.clone(),
                vec![key_arr, val_arr],
                None,
            )?;
            let offsets = arrow::buffer::OffsetBuffer::from_lengths([keys.len()]);
            let map_array = arrow::array::MapArray::try_new(
                Arc::clone(entries_field),
                offsets,
                entries,
                None,
                *ordered,
            )?;
            Ok(ScalarValue::Map(Arc::new(map_array)))
        }
        _ => Err(PlanBackendError::Unsupported(format!(
            "literal value {value:?} with Arrow type {arrow_type:?}"
        ))),
    }
}

fn build_array_from_opt_values(
    symbols: &SymbolTable,
    data_types: &[DataType],
    values: &ValueStore,
    items: &[Option<sail_plan_core::graph::ValueId>],
    elem_type_id: DataTypeId,
    arrow_elem_type: &arrow_schema::DataType,
) -> PlanBackendResult<arrow::array::ArrayRef> {
    if items.is_empty() {
        return Ok(arrow::array::new_empty_array(arrow_elem_type));
    }
    let mut scalars = Vec::with_capacity(items.len());
    for &val_opt in items {
        scalars.push(typed_value_to_scalar_from_tables(
            symbols,
            data_types,
            values,
            TypedValue {
                data_type: elem_type_id,
                value: val_opt,
            },
        )?);
    }
    Ok(ScalarValue::iter_to_array(scalars)?)
}

/// Verifies that `actual` matches `expected` by field position, name (including duplicate names),
/// data type, nullability, field metadata, and schema metadata.
pub fn validate_arrow_schema_match(
    actual: &arrow_schema::Schema,
    expected: &arrow_schema::Schema,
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
            || !arrow_types_admission_compatible(
                actual_field.data_type(),
                expected_field.data_type(),
            )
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

fn arrow_types_admission_compatible(
    actual: &arrow_schema::DataType,
    expected: &arrow_schema::DataType,
) -> bool {
    use arrow_schema::DataType;
    if actual == expected {
        return true;
    }
    match (actual, expected) {
        (DataType::ListView(a), DataType::List(e))
        | (DataType::LargeListView(a), DataType::LargeList(e))
        | (DataType::List(a), DataType::List(e))
        | (DataType::LargeList(a), DataType::LargeList(e)) => {
            a.is_nullable() == e.is_nullable()
                && arrow_types_admission_compatible(a.data_type(), e.data_type())
        }
        (DataType::FixedSizeList(a, sa), DataType::FixedSizeList(e, se)) => {
            sa == se
                && a.is_nullable() == e.is_nullable()
                && arrow_types_admission_compatible(a.data_type(), e.data_type())
        }
        (DataType::Struct(af), DataType::Struct(ef)) if af.len() == ef.len() => {
            af.iter().zip(ef.iter()).all(|(a, e)| {
                a.name() == e.name()
                    && a.is_nullable() == e.is_nullable()
                    && arrow_types_admission_compatible(a.data_type(), e.data_type())
            })
        }
        (DataType::Map(a, sa), DataType::Map(e, se)) => {
            sa == se
                && a.is_nullable() == e.is_nullable()
                && arrow_types_admission_compatible(a.data_type(), e.data_type())
        }
        _ => false,
    }
}

fn time_unit_to_arrow(unit: TimeUnit) -> arrow_schema::TimeUnit {
    match unit {
        TimeUnit::Second => arrow_schema::TimeUnit::Second,
        TimeUnit::Millisecond => arrow_schema::TimeUnit::Millisecond,
        TimeUnit::Microsecond => arrow_schema::TimeUnit::Microsecond,
        TimeUnit::Nanosecond => arrow_schema::TimeUnit::Nanosecond,
    }
}

fn time_unit_from_arrow(unit: arrow_schema::TimeUnit) -> TimeUnit {
    match unit {
        arrow_schema::TimeUnit::Second => TimeUnit::Second,
        arrow_schema::TimeUnit::Millisecond => TimeUnit::Millisecond,
        arrow_schema::TimeUnit::Microsecond => TimeUnit::Microsecond,
        arrow_schema::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
    }
}

fn interval_unit_to_arrow(unit: IntervalUnit) -> arrow_schema::IntervalUnit {
    match unit {
        IntervalUnit::YearMonth => arrow_schema::IntervalUnit::YearMonth,
        IntervalUnit::DayTime => arrow_schema::IntervalUnit::DayTime,
        IntervalUnit::MonthDayNanosecond => arrow_schema::IntervalUnit::MonthDayNano,
    }
}

fn interval_unit_from_arrow(unit: arrow_schema::IntervalUnit) -> IntervalUnit {
    match unit {
        arrow_schema::IntervalUnit::YearMonth => IntervalUnit::YearMonth,
        arrow_schema::IntervalUnit::DayTime => IntervalUnit::DayTime,
        arrow_schema::IntervalUnit::MonthDayNano => IntervalUnit::MonthDayNanosecond,
    }
}
