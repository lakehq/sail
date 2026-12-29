// SPDX-License-Identifier: Apache-2.0

//! Builds Arrow arrays from decoded Avro values.

use std::sync::Arc;

use apache_avro::Schema;
use apache_avro::types::Value;
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, ListArray, MapArray, NullArray, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion_common::{DataFusionError, Result, exec_err};

use super::schema::{AvroContext, UnionShape, map_entries_field, map_type, union_shape};

type Rows<'a> = Vec<Option<&'a Value>>;

/// Removes the union wrappers of a value. A `null` becomes `None`.
fn strip(value: Option<&Value>) -> Option<&Value> {
    let mut value = value?;
    loop {
        match value {
            Value::Union(_, inner) => value = inner,
            Value::Null => return None,
            other => return Some(other),
        }
    }
}

fn mismatch<T>(expected: &str, found: &Value) -> Result<T> {
    exec_err!("expected an Avro {expected} value but found {found:?}")
}

fn extract<T>(
    rows: &[Option<&Value>],
    expected: &str,
    f: impl Fn(&Value) -> Option<T>,
) -> Result<Vec<Option<T>>> {
    rows.iter()
        .map(|row| match row {
            None => Ok(None),
            Some(value) => match f(value) {
                Some(v) => Ok(Some(v)),
                None => mismatch(expected, value),
            },
        })
        .collect()
}

fn validity(rows: &[Option<&Value>]) -> Option<NullBuffer> {
    if rows.iter().all(Option::is_some) {
        None
    } else {
        Some(NullBuffer::from(
            rows.iter().map(Option::is_some).collect::<Vec<_>>(),
        ))
    }
}

fn decimal_to_i128(decimal: &apache_avro::Decimal) -> Result<i128> {
    let bytes = Vec::<u8>::try_from(decimal)
        .map_err(|e| DataFusionError::Execution(format!("invalid Avro decimal: {e}")))?;
    if bytes.len() > 16 {
        return exec_err!(
            "Avro decimal of {} bytes does not fit DECIMAL(38)",
            bytes.len()
        );
    }
    let fill = if bytes.first().is_some_and(|b| b & 0x80 != 0) {
        0xFF
    } else {
        0
    };
    let mut buf = [fill; 16];
    buf[16 - bytes.len()..].copy_from_slice(&bytes);
    Ok(i128::from_be_bytes(buf))
}

/// Builds the array of an Avro schema from one decoded value per row.
pub fn build_array(
    schema: &Schema,
    ctx: &AvroContext<'_>,
    rows: &[Option<&Value>],
) -> Result<ArrayRef> {
    let schema = ctx.resolve(schema)?;
    if let Schema::Union(union) = schema {
        return build_union(union, ctx, rows);
    }
    let rows: Rows = rows.iter().map(|r| strip(*r)).collect();
    let rows = rows.as_slice();
    let (data_type, _) = map_type(schema, ctx)?;
    Ok(match schema {
        Schema::Null => Arc::new(NullArray::new(rows.len())),
        Schema::Boolean => Arc::new(BooleanArray::from(extract(rows, "boolean", |v| match v {
            Value::Boolean(b) => Some(*b),
            _ => None,
        })?)),
        Schema::Int => Arc::new(Int32Array::from(extract(rows, "int", |v| match v {
            Value::Int(i) => Some(*i),
            _ => None,
        })?)),
        Schema::TimeMillis => Arc::new(Int32Array::from(extract(
            rows,
            "time-millis",
            |v| match v {
                Value::TimeMillis(i) | Value::Int(i) => Some(*i),
                _ => None,
            },
        )?)),
        Schema::Long => Arc::new(Int64Array::from(extract(rows, "long", |v| match v {
            Value::Long(i) => Some(*i),
            _ => None,
        })?)),
        Schema::TimeMicros => Arc::new(Int64Array::from(extract(
            rows,
            "time-micros",
            |v| match v {
                Value::TimeMicros(i) | Value::Long(i) => Some(*i),
                _ => None,
            },
        )?)),
        Schema::Float => Arc::new(Float32Array::from(extract(rows, "float", |v| match v {
            Value::Float(f) => Some(*f),
            _ => None,
        })?)),
        Schema::Double => Arc::new(Float64Array::from(extract(rows, "double", |v| match v {
            Value::Double(f) => Some(*f),
            _ => None,
        })?)),
        Schema::Bytes | Schema::Fixed(_) => {
            let values = extract(rows, "bytes", |v| match v {
                Value::Bytes(b) | Value::Fixed(_, b) => Some(b.clone()),
                _ => None,
            })?;
            Arc::new(BinaryArray::from_iter(values))
        }
        Schema::String | Schema::Enum(_) | Schema::Uuid(_) => {
            let values = extract(rows, "string", |v| match v {
                Value::String(s) | Value::Enum(_, s) => Some(s.clone()),
                Value::Uuid(u) => Some(u.to_string()),
                _ => None,
            })?;
            Arc::new(StringArray::from(values))
        }
        Schema::Date => Arc::new(Date32Array::from(extract(rows, "date", |v| match v {
            Value::Date(d) | Value::Int(d) => Some(*d),
            _ => None,
        })?)),
        Schema::Decimal(_) => {
            let DataType::Decimal128(p, s) = data_type else {
                return exec_err!("unexpected decimal type {data_type}");
            };
            let values = rows
                .iter()
                .map(|row| match row {
                    None => Ok(None),
                    Some(Value::Decimal(d)) => decimal_to_i128(d).map(Some),
                    Some(other) => mismatch("decimal", other),
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(p, s)
                    .map_err(DataFusionError::from)?,
            )
        }
        Schema::TimestampMillis => {
            let values = extract(rows, "timestamp-millis", |v| match v {
                Value::TimestampMillis(t) => t.checked_mul(1000),
                _ => None,
            })?;
            Arc::new(TimestampMicrosecondArray::from(values).with_data_type(data_type))
        }
        Schema::TimestampMicros => {
            let values = extract(rows, "timestamp-micros", |v| match v {
                Value::TimestampMicros(t) => Some(*t),
                _ => None,
            })?;
            Arc::new(TimestampMicrosecondArray::from(values).with_data_type(data_type))
        }
        Schema::LocalTimestampMillis => {
            let values = extract(rows, "local-timestamp-millis", |v| match v {
                Value::LocalTimestampMillis(t) => t.checked_mul(1000),
                _ => None,
            })?;
            Arc::new(TimestampMicrosecondArray::from(values).with_data_type(data_type))
        }
        Schema::LocalTimestampMicros => {
            let values = extract(rows, "local-timestamp-micros", |v| match v {
                Value::LocalTimestampMicros(t) => Some(*t),
                _ => None,
            })?;
            Arc::new(TimestampMicrosecondArray::from(values).with_data_type(data_type))
        }
        Schema::Array(a) => {
            let mut offsets = vec![0_i32];
            let mut items: Rows = Vec::new();
            for row in rows {
                match row {
                    Some(Value::Array(values)) => items.extend(values.iter().map(Some)),
                    Some(other) => return mismatch("array", other),
                    None => {}
                }
                offsets.push(i32::try_from(items.len()).map_err(|_| {
                    DataFusionError::Execution("Avro array data is too large".into())
                })?);
            }
            let child = build_array(&a.items, ctx, &items)?;
            let DataType::List(field) = data_type else {
                return exec_err!("unexpected array type {data_type}");
            };
            Arc::new(ListArray::try_new(
                field,
                OffsetBuffer::new(offsets.into()),
                child,
                validity(rows),
            )?)
        }
        Schema::Map(m) => {
            let mut offsets = vec![0_i32];
            let mut keys: Vec<&str> = Vec::new();
            let mut values: Rows = Vec::new();
            for row in rows {
                match row {
                    Some(Value::Map(map)) => {
                        for (k, v) in map {
                            keys.push(k);
                            values.push(Some(v));
                        }
                    }
                    Some(other) => return mismatch("map", other),
                    None => {}
                }
                offsets.push(i32::try_from(keys.len()).map_err(|_| {
                    DataFusionError::Execution("Avro map data is too large".into())
                })?);
            }
            let values = build_array(&m.types, ctx, &values)?;
            let DataType::Map(entries_field, _) = data_type else {
                return exec_err!("unexpected map type {data_type}");
            };
            let _ = map_entries_field;
            let DataType::Struct(kv) = entries_field.data_type() else {
                return exec_err!("unexpected map entries type");
            };
            let entries = StructArray::try_new(
                kv.clone(),
                vec![Arc::new(StringArray::from(keys)), values],
                None,
            )?;
            Arc::new(MapArray::try_new(
                entries_field,
                OffsetBuffer::new(offsets.into()),
                entries,
                validity(rows),
                false,
            )?)
        }
        Schema::Record(r) => {
            let DataType::Struct(fields) = data_type else {
                return exec_err!("unexpected record type {data_type}");
            };
            let mut columns: Vec<Rows> = vec![Vec::with_capacity(rows.len()); r.fields.len()];
            for row in rows {
                match row {
                    Some(Value::Record(values)) => {
                        if values.len() != r.fields.len() {
                            return exec_err!("an Avro record has an unexpected number of fields");
                        }
                        for (column, (_, value)) in columns.iter_mut().zip(values) {
                            column.push(Some(value));
                        }
                    }
                    Some(other) => return mismatch("record", other),
                    None => columns.iter_mut().for_each(|c| c.push(None)),
                }
            }
            let children = r
                .fields
                .iter()
                .zip(&columns)
                .map(|(field, column)| build_array(&field.schema, ctx, column))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(fields, children, validity(rows))?)
        }
        other => return exec_err!("the Avro type {other:?} is not supported"),
    })
}

fn build_union(
    union: &apache_avro::schema::UnionSchema,
    ctx: &AvroContext<'_>,
    rows: &[Option<&Value>],
) -> Result<ArrayRef> {
    let variants = union.variants();
    match union_shape(union, ctx)? {
        UnionShape::Single(i) | UnionShape::Nullable(i) => build_array(&variants[i], ctx, rows),
        UnionShape::WidenLong { .. } => {
            let rows: Rows = rows.iter().map(|r| strip(*r)).collect();
            let values = extract(&rows, "int or long", |v| match v {
                Value::Int(i) => Some(i64::from(*i)),
                Value::Long(i) => Some(*i),
                _ => None,
            })?;
            Ok(Arc::new(Int64Array::from(values)))
        }
        UnionShape::WidenDouble { .. } => {
            let rows: Rows = rows.iter().map(|r| strip(*r)).collect();
            let values = extract(&rows, "float or double", |v| match v {
                Value::Float(f) => Some(f64::from(*f)),
                Value::Double(f) => Some(*f),
                _ => None,
            })?;
            Ok(Arc::new(Float64Array::from(values)))
        }
        UnionShape::Struct { members, .. } => {
            let mut columns: Vec<Rows> = vec![Vec::with_capacity(rows.len()); members.len()];
            let mut valid = Vec::with_capacity(rows.len());
            for row in rows {
                let (index, inner) = match row {
                    Some(Value::Union(index, inner)) => (Some(*index as usize), Some(&**inner)),
                    _ => (None, None),
                };
                let position = index.and_then(|i| members.iter().position(|m| *m == i));
                valid.push(position.is_some());
                for (k, column) in columns.iter_mut().enumerate() {
                    column.push(if Some(k) == position { inner } else { None });
                }
            }
            let children = members
                .iter()
                .zip(&columns)
                .map(|(i, column)| build_array(&variants[*i], ctx, column))
                .collect::<Result<Vec<_>>>()?;
            let fields: Fields = children
                .iter()
                .enumerate()
                .map(|(k, c)| Field::new(format!("member{k}"), c.data_type().clone(), true))
                .collect();
            let nulls = if valid.iter().all(|v| *v) {
                None
            } else {
                Some(NullBuffer::from(valid))
            };
            Ok(Arc::new(StructArray::try_new(fields, children, nulls)?))
        }
    }
}

/// A record whose fields are all null, for malformed input in `PERMISSIVE` mode.
pub fn null_record(schema: &Schema, ctx: &AvroContext<'_>) -> Result<Option<Value>> {
    match ctx.resolve(schema)? {
        Schema::Record(r) => Ok(Some(Value::Record(
            r.fields
                .iter()
                .map(|f| (f.name.clone(), Value::Null))
                .collect::<Vec<_>>(),
        ))),
        _ => Ok(None),
    }
}
