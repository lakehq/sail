// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
    new_empty_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{IntervalDayTime, IntervalMonthDayNano, i256};
use arrow_schema::TimeUnit;
use datafusion_common::ScalarValue;
use sail_plan_core::graph::{
    DataType, DataTypeId, PlanGraph, SymbolTable, TypedValue, Value, ValueId, ValueStore,
};

use crate::arrow::data_type::{data_type_from_arrow, data_type_to_arrow};
use crate::arrow::schema::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};

pub fn scalar_to_typed_value(
    symbols: &mut SymbolTable,
    data_types: &mut Vec<DataType>,
    values: &mut ValueStore,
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
        | ScalarValue::TimestampNanosecond(Some(v), _) => Value::Timestamp {
            value: *v,
            display: None,
        },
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
                Some(i256::from_le_bytes(arr)),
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
            TimeUnit::Second => Ok(ScalarValue::Time32Second(Some(*val))),
            TimeUnit::Millisecond => Ok(ScalarValue::Time32Millisecond(Some(*val))),
            _ => Err(PlanBackendError::Unsupported(format!(
                "invalid Time32 unit {unit:?}"
            ))),
        },
        (Value::Time64(val), arrow_schema::DataType::Time64(unit)) => match unit {
            TimeUnit::Microsecond => Ok(ScalarValue::Time64Microsecond(Some(*val))),
            TimeUnit::Nanosecond => Ok(ScalarValue::Time64Nanosecond(Some(*val))),
            _ => Err(PlanBackendError::Unsupported(format!(
                "invalid Time64 unit {unit:?}"
            ))),
        },
        (Value::IntervalYearMonth(months), arrow_schema::DataType::Interval(_)) => {
            Ok(ScalarValue::IntervalYearMonth(Some(*months)))
        }
        (Value::IntervalDayTime { days, milliseconds }, arrow_schema::DataType::Interval(_)) => Ok(
            ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(*days, *milliseconds))),
        ),
        (
            Value::IntervalMonthDayNano {
                months,
                days,
                nanoseconds,
            },
            arrow_schema::DataType::Interval(_),
        ) => Ok(ScalarValue::IntervalMonthDayNano(Some(
            IntervalMonthDayNano::new(*months, *days, *nanoseconds),
        ))),
        (Value::Duration(val), arrow_schema::DataType::Duration(unit)) => match unit {
            TimeUnit::Second => Ok(ScalarValue::DurationSecond(Some(*val))),
            TimeUnit::Millisecond => Ok(ScalarValue::DurationMillisecond(Some(*val))),
            TimeUnit::Microsecond => Ok(ScalarValue::DurationMicrosecond(Some(*val))),
            TimeUnit::Nanosecond => Ok(ScalarValue::DurationNanosecond(Some(*val))),
        },
        (
            Value::Timestamp {
                value: timestamp, ..
            },
            arrow_schema::DataType::Timestamp(unit, timezone),
        ) => match unit {
            TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                Some(*timestamp),
                timezone.clone(),
            )),
            TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
                Some(*timestamp),
                timezone.clone(),
            )),
            TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(
                Some(*timestamp),
                timezone.clone(),
            )),
            TimeUnit::Nanosecond => Ok(ScalarValue::TimestampNanosecond(
                Some(*timestamp),
                timezone.clone(),
            )),
        },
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
            let offsets = OffsetBuffer::from_lengths([items.len()]);
            let list_array =
                ListArray::try_new(Arc::clone(item_field), offsets, child_array, None)?;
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
            let offsets = OffsetBuffer::<i64>::from_lengths([items.len()]);
            let list_array =
                LargeListArray::try_new(Arc::clone(item_field), offsets, child_array, None)?;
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
            let list_array =
                FixedSizeListArray::try_new(Arc::clone(item_field), *size, child_array, None)?;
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
                    StructArray::new_empty_fields(1, None),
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
            let struct_array = StructArray::try_new(arrow_fields.clone(), columns, None)?;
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
            let entries = StructArray::try_new(entry_fields.clone(), vec![key_arr, val_arr], None)?;
            let offsets = OffsetBuffer::from_lengths([keys.len()]);
            let map_array =
                MapArray::try_new(Arc::clone(entries_field), offsets, entries, None, *ordered)?;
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
    items: &[Option<ValueId>],
    elem_type_id: DataTypeId,
    arrow_elem_type: &arrow_schema::DataType,
) -> PlanBackendResult<ArrayRef> {
    if items.is_empty() {
        return Ok(new_empty_array(arrow_elem_type));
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
