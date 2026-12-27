// SPDX-License-Identifier: Apache-2.0

//! Converts Arrow values to Avro values for `to_avro`.

use apache_avro::Schema;
use apache_avro::types::Value;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, FixedSizeBinaryArray, GenericListArray, MapArray,
    StructArray,
};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimeUnit,
};
use datafusion_common::{DataFusionError, Result, exec_err};
use serde_json::{Value as Json, json};

use super::schema::{AvroContext, ddl};

/// The Avro schema that Spark derives for a Spark type (`SchemaConverters.toAvroType`).
pub fn derive_schema(
    data_type: &DataType,
    nullable: bool,
    name: &str,
    namespace: &str,
) -> Result<Json> {
    let child_namespace = if namespace.is_empty() {
        name.to_string()
    } else {
        format!("{namespace}.{name}")
    };
    let inner = match data_type {
        DataType::Null => json!("null"),
        DataType::Boolean => json!("boolean"),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => json!("string"),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => json!("bytes"),
        DataType::Date32 => json!({"type": "int", "logicalType": "date"}),
        DataType::Timestamp(_, Some(_)) => {
            json!({"type": "long", "logicalType": "timestamp-micros"})
        }
        DataType::Timestamp(_, None) => {
            json!({"type": "long", "logicalType": "local-timestamp-micros"})
        }
        DataType::Decimal128(precision, scale) => {
            let mut size = 1_u32;
            while (1_u128 << (8 * size - 1)) <= 10_u128.pow(u32::from(*precision)) {
                size += 1;
            }
            json!({
                "type": "fixed", "name": name, "namespace": namespace, "size": size,
                "logicalType": "decimal", "precision": precision, "scale": scale
            })
        }
        DataType::List(f) | DataType::LargeList(f) => json!({
            "type": "array",
            "items": derive_schema(f.data_type(), f.is_nullable(), name, namespace)?
        }),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => json!({
                "type": "map",
                "values": derive_schema(kv[1].data_type(), kv[1].is_nullable(), name, namespace)?
            }),
            other => return exec_err!("unexpected map entries type {other}"),
        },
        DataType::Struct(fields) => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(json!({
                    "name": f.name(),
                    "type": derive_schema(f.data_type(), f.is_nullable(), f.name(), &child_namespace)?
                }));
            }
            let mut record = json!({"type": "record", "name": name, "fields": out});
            if !namespace.is_empty() {
                record["namespace"] = json!(namespace);
            }
            record
        }
        other => {
            return exec_err!("Unsupported type {other} for to_avro: cannot derive an Avro schema");
        }
    };
    Ok(if nullable {
        json!([inner, "null"])
    } else {
        inner
    })
}

fn incompatible<T>(data_type: &DataType, schema: &Schema) -> Result<T> {
    let avro = serde_json::to_string(schema).unwrap_or_else(|_| format!("{schema:?}"));
    exec_err!(
        "[IncompatibleSchemaException] Cannot convert SQL type {} to Avro type {avro}.",
        ddl(data_type)
    )
}

/// Whether a value of the Arrow type can be written as the Avro schema.
fn compatible(data_type: &DataType, schema: &Schema, ctx: &AvroContext<'_>) -> bool {
    let Ok(schema) = ctx.resolve(schema) else {
        return false;
    };
    matches!(
        (data_type, schema),
        (DataType::Null, Schema::Null)
            | (DataType::Boolean, Schema::Boolean)
            | (
                DataType::Int8 | DataType::Int16 | DataType::Int32,
                Schema::Int | Schema::Date | Schema::TimeMillis,
            )
            | (DataType::Date32, Schema::Date | Schema::Int)
            | (DataType::Int64, Schema::Long | Schema::TimeMicros)
            | (DataType::Float32, Schema::Float)
            | (DataType::Float64, Schema::Double)
            | (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                Schema::String | Schema::Enum(_),
            )
            | (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                Schema::Bytes | Schema::Fixed(_),
            )
            | (DataType::Decimal128(..), Schema::Decimal(_))
            | (
                DataType::Timestamp(..),
                Schema::TimestampMillis
                    | Schema::TimestampMicros
                    | Schema::LocalTimestampMillis
                    | Schema::LocalTimestampMicros
                    | Schema::Long,
            )
            | (DataType::List(_) | DataType::LargeList(_), Schema::Array(_))
            | (DataType::Map(..), Schema::Map(_))
            | (DataType::Struct(_), Schema::Record(_))
    )
}

fn to_micros(value: i64, unit: &TimeUnit) -> Result<i64> {
    let converted = match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => Some(value.div_euclid(1_000)),
    };
    converted.ok_or_else(|| DataFusionError::Execution("timestamp is out of range".into()))
}

/// The two's complement big-endian bytes of a decimal's unscaled value, without redundant
/// leading bytes.
fn minimal_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let fill = if value < 0 { 0xFF } else { 0 };
    let mut start = 0;
    while start < 15 && bytes[start] == fill && (bytes[start + 1] & 0x80 != 0) == (value < 0) {
        start += 1;
    }
    bytes[start..].to_vec()
}

/// The Avro value of row `row` of `array`, written as `schema`.
pub fn write_value(
    array: &ArrayRef,
    row: usize,
    schema: &Schema,
    ctx: &AvroContext<'_>,
) -> Result<Value> {
    let schema = ctx.resolve(schema)?;
    let data_type = array.data_type();
    if let Schema::Union(union) = schema {
        let variants = union.variants();
        if array.is_null(row) {
            let index = variants
                .iter()
                .position(|v| matches!(ctx.resolve(v), Ok(Schema::Null)));
            return match index {
                Some(i) => Ok(Value::Union(i as u32, Box::new(Value::Null))),
                None => incompatible(data_type, schema),
            };
        }
        let index = variants.iter().position(|v| compatible(data_type, v, ctx));
        return match index {
            Some(i) => Ok(Value::Union(
                i as u32,
                Box::new(write_value(array, row, &variants[i], ctx)?),
            )),
            None => incompatible(data_type, schema),
        };
    }
    if array.is_null(row) {
        return if matches!(schema, Schema::Null) {
            Ok(Value::Null)
        } else {
            exec_err!("cannot write a NULL value as the non-nullable Avro type {schema:?}")
        };
    }
    if !compatible(data_type, schema, ctx) {
        return incompatible(data_type, schema);
    }
    Ok(match (data_type, schema) {
        (_, Schema::Null) => Value::Null,
        (_, Schema::Boolean) => Value::Boolean(array.as_boolean().value(row)),
        (DataType::Int8, Schema::Int | Schema::Date | Schema::TimeMillis) => int(
            i32::from(array.as_primitive::<Int8Type>().value(row)),
            schema,
        ),
        (DataType::Int16, Schema::Int | Schema::Date | Schema::TimeMillis) => int(
            i32::from(array.as_primitive::<Int16Type>().value(row)),
            schema,
        ),
        (DataType::Int32, Schema::Int | Schema::Date | Schema::TimeMillis) => {
            int(array.as_primitive::<Int32Type>().value(row), schema)
        }
        (DataType::Date32, Schema::Int | Schema::Date) => {
            int(array.as_primitive::<Date32Type>().value(row), schema)
        }
        (DataType::Int64, Schema::Long) => {
            Value::Long(array.as_primitive::<Int64Type>().value(row))
        }
        (DataType::Int64, Schema::TimeMicros) => {
            Value::TimeMicros(array.as_primitive::<Int64Type>().value(row))
        }
        (_, Schema::Float) => Value::Float(array.as_primitive::<Float32Type>().value(row)),
        (_, Schema::Double) => Value::Double(array.as_primitive::<Float64Type>().value(row)),
        (_, Schema::String) => Value::String(string_at(array, row)?),
        (_, Schema::Enum(e)) => {
            let symbol = string_at(array, row)?;
            match e.symbols.iter().position(|s| *s == symbol) {
                Some(i) => Value::Enum(i as u32, symbol),
                None => {
                    return exec_err!(
                        "[IncompatibleSchemaException] Cannot convert SQL top-level record to \
                         Avro top-level record because \"{symbol}\" cannot be written since it's \
                         not defined in enum {}",
                        e.symbols
                            .iter()
                            .map(|s| format!("\"{s}\""))
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                }
            }
        }
        (_, Schema::Bytes) => Value::Bytes(binary_at(array, row)?),
        (_, Schema::Fixed(f)) => {
            let bytes = binary_at(array, row)?;
            if bytes.len() != f.size {
                return exec_err!(
                    "[IncompatibleSchemaException] Cannot convert SQL top-level record to Avro \
                     top-level record because {} bytes of binary data cannot be written into \
                     FIXED type with size of {} bytes",
                    bytes.len(),
                    f.size
                );
            }
            Value::Fixed(f.size, bytes)
        }
        (_, Schema::Decimal(_)) => {
            let value = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| DataFusionError::Execution("expected a decimal array".into()))?
                .value(row);
            Value::Decimal(
                apache_avro::Decimal::new(minimal_bytes(value))
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?,
            )
        }
        (DataType::Timestamp(unit, _), _) => {
            let raw = timestamp_at(array, row, unit)?;
            let micros = to_micros(raw, unit)?;
            match schema {
                Schema::TimestampMillis => Value::TimestampMillis(micros.div_euclid(1000)),
                Schema::TimestampMicros => Value::TimestampMicros(micros),
                Schema::LocalTimestampMillis => {
                    Value::LocalTimestampMillis(micros.div_euclid(1000))
                }
                Schema::LocalTimestampMicros => Value::LocalTimestampMicros(micros),
                _ => Value::Long(micros),
            }
        }
        (DataType::List(_), Schema::Array(a)) => {
            let list = array.as_list::<i32>();
            list_value(list, row, &a.items, ctx)?
        }
        (DataType::LargeList(_), Schema::Array(a)) => {
            let list = array.as_list::<i64>();
            list_value(list, row, &a.items, ctx)?
        }
        (DataType::Map(..), Schema::Map(m)) => {
            let map: &MapArray = array.as_map();
            let entries = map.value(row);
            let keys = entries.column(0).clone();
            let values = entries.column(1).clone();
            let mut out = std::collections::HashMap::new();
            for i in 0..entries.len() {
                out.insert(
                    string_at(&keys, i)?,
                    write_value(&values, i, &m.types, ctx)?,
                );
            }
            Value::Map(out)
        }
        (DataType::Struct(_), Schema::Record(r)) => {
            let structure: &StructArray = array.as_struct();
            let mut fields = Vec::with_capacity(r.fields.len());
            for field in &r.fields {
                let Some(column) = structure.column_by_name(&field.name) else {
                    return exec_err!(
                        "[IncompatibleSchemaException] Cannot convert SQL type {} to Avro type {}.",
                        ddl(data_type),
                        serde_json::to_string(schema).unwrap_or_default()
                    );
                };
                fields.push((
                    field.name.clone(),
                    write_value(column, row, &field.schema, ctx)?,
                ));
            }
            Value::Record(fields)
        }
        _ => return incompatible(data_type, schema),
    })
}

fn int(value: i32, schema: &Schema) -> Value {
    match schema {
        Schema::Date => Value::Date(value),
        Schema::TimeMillis => Value::TimeMillis(value),
        _ => Value::Int(value),
    }
}

fn list_value<O: datafusion::arrow::array::OffsetSizeTrait>(
    list: &GenericListArray<O>,
    row: usize,
    items: &Schema,
    ctx: &AvroContext<'_>,
) -> Result<Value> {
    let values = list.value(row);
    let mut out = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        out.push(write_value(&values, i, items, ctx)?);
    }
    Ok(Value::Array(out))
}

fn string_at(array: &ArrayRef, row: usize) -> Result<String> {
    match array.data_type() {
        DataType::Utf8 => Ok(array.as_string::<i32>().value(row).to_string()),
        DataType::LargeUtf8 => Ok(array.as_string::<i64>().value(row).to_string()),
        DataType::Utf8View => Ok(array.as_string_view().value(row).to_string()),
        other => exec_err!("expected a string array but found {other}"),
    }
}

fn binary_at(array: &ArrayRef, row: usize) -> Result<Vec<u8>> {
    match array.data_type() {
        DataType::Binary => Ok(array.as_binary::<i32>().value(row).to_vec()),
        DataType::LargeBinary => Ok(array.as_binary::<i64>().value(row).to_vec()),
        DataType::BinaryView => Ok(array.as_binary_view().value(row).to_vec()),
        DataType::FixedSizeBinary(_) => Ok(array
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map(|a| a.value(row).to_vec())
            .unwrap_or_default()),
        other => exec_err!("expected a binary array but found {other}"),
    }
}

fn timestamp_at(array: &ArrayRef, row: usize, unit: &TimeUnit) -> Result<i64> {
    use datafusion::arrow::datatypes::{
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    Ok(match unit {
        TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
        TimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().value(row),
        TimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().value(row),
        TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
    })
}
