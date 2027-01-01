// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::UnionFields;
use sail_plan_core::graph::{
    DataType, DataTypeId, IntervalUnit, SymbolTable, TimeUnit, TimestampZone, UnionField, UnionMode,
};

use crate::arrow::schema::{field_from_arrow, field_to_arrow, require_symbol};
use crate::error::{PlanBackendError, PlanBackendResult};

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
            let union_fields = UnionFields::try_new(type_ids, arrow_fields)?;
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
        DataType::RunEndEncoded { run_ends, values } => {
            let run_ends = Arc::new(field_to_arrow(symbols, data_types, run_ends)?);
            let values = Arc::new(field_to_arrow(symbols, data_types, values)?);
            Ok(arrow_schema::DataType::RunEndEncoded(run_ends, values))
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
        arrow_schema::DataType::RunEndEncoded(run_ends, values) => {
            let run_ends = field_from_arrow(symbols, data_types, run_ends)?;
            let values = field_from_arrow(symbols, data_types, values)?;
            DataType::RunEndEncoded { run_ends, values }
        }
    };
    let id = DataTypeId(data_types.len() as u32);
    data_types.push(data_type);
    Ok(id)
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
