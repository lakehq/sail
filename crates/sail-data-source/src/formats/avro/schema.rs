// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{ArrayData, AsArray, RecordBatch, make_array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Date32Type, Fields, Int64Type, Schema, SchemaRef};
use datafusion::arrow_avro::reader::Reader;
use datafusion::arrow_avro::schema::AvroSchema;
use datafusion_common::{
    DataFusionError, Result, exec_datafusion_err, exec_err, internal_datafusion_err,
};
use futures::StreamExt;
use futures::stream::BoxStream;
use sail_common_datafusion::schema_evolution::{StructFieldIndex, StructFieldMatching};
use serde_json::{Value, json};

/// Select the physical Avro representation when Spark would read a decimal
/// as raw bytes, or a plain long as an epoch timestamp in milliseconds.
/// Keeping the writer's fixed size also preserves sign extension and padding.
pub(super) fn reader_schema(
    probe: &Reader<impl std::io::BufRead>,
    target: &Fields,
    matching: StructFieldMatching,
) -> Result<Option<AvroSchema>> {
    let writer = probe.schema();
    let index = StructFieldIndex::new(writer.fields(), matching);
    let mut schema: Option<Value> = None;
    let contains_null = writer
        .flattened_fields()
        .iter()
        .any(|f| f.data_type().is_null());
    for field in target {
        let Some((i, source)) = index.find_matching_field(field)? else {
            continue;
        };
        if matches!(
            field.data_type(),
            DataType::Timestamp(..) | DataType::Date32
        ) && super::interval::interval_type(source).is_some()
        {
            return exec_err!(
                "[AVRO_INCOMPATIBLE_READ_TYPE] Cannot read Avro interval '{}' as {}",
                source.name(),
                field.data_type()
            );
        }
        let logical_type = match (source.data_type(), field.data_type()) {
            (DataType::Decimal128(..), ty) if ty.is_binary() => None,
            (ty, _) if ty.is_nested() && contains_null => None,
            (DataType::Int64, DataType::Timestamp(_, Some(_))) => Some("timestamp-millis"),
            (DataType::Int64, DataType::Timestamp(_, None)) => Some("local-timestamp-millis"),
            _ => continue,
        };
        if schema.is_none() {
            let json = probe
                .avro_header()
                .get("avro.schema")
                .ok_or_else(|| exec_datafusion_err!("Missing Avro writer schema"))?;
            schema = Some(
                serde_json::from_slice(json).map_err(|e| DataFusionError::External(Box::new(e)))?,
            );
        }
        let ty = schema
            .as_mut()
            .and_then(|record| record.get_mut("fields"))
            .and_then(|fields| fields.get_mut(i))
            .and_then(|field| field.get_mut("type"))
            .ok_or_else(|| exec_datafusion_err!("Invalid Avro field at ordinal {i}"))?;
        let ty = match ty {
            Value::Array(variants) => variants
                .iter_mut()
                .find(|v| *v != "null")
                .ok_or_else(|| exec_datafusion_err!("Invalid Avro union at ordinal {i}"))?,
            ty => ty,
        };
        if source.data_type().is_nested() {
            make_nested_nulls_nullable(ty);
        } else if let Some(logical_type) = logical_type {
            *ty = json!({"type": "long", "logicalType": logical_type});
        } else if let Value::Object(attributes) = ty {
            attributes.remove("logicalType");
            attributes.remove("precision");
            attributes.remove("scale");
        }
    }
    Ok(schema.map(|value| AvroSchema::new(value.to_string())))
}

// In arrow-avro a bare null is a non-nullable NullArray, which Arrow
// rejects inside lists and structs. A single-branch reader union lets
// Arrow mark the field nullable, without consuming a tag from the writer.
// The regular schema adapter extracts its only child as the requested VOID.
fn make_nested_nulls_nullable(ty: &mut Value) {
    if ty == "null" || ty["type"] == "null" {
        *ty = json!(["null"]);
    } else if let Value::Array(branches) = ty {
        for branch in branches {
            if branch != "null" && branch["type"] != "null" {
                make_nested_nulls_nullable(branch);
            }
        }
    } else if let Some(fields) = ty.get_mut("fields").and_then(Value::as_array_mut) {
        for field in fields {
            make_nested_nulls_nullable(&mut field["type"]);
        }
    } else if let Some(items) = ty.get_mut("items") {
        make_nested_nulls_nullable(items);
    } else if let Some(values) = ty.get_mut("values") {
        make_nested_nulls_nullable(values);
    }
}

/// Rebind field nullability or reinterpret interval storage. Both changes
/// preserve the physical buffers, including those of nested arrays.
pub(super) fn retype_data(data: ArrayData, ty: &DataType) -> Result<ArrayData> {
    if data.data_type() == ty {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .enumerate()
        .map(|(index, child)| {
            let field = match ty {
                DataType::Struct(fields) => &fields[index],
                DataType::List(item)
                | DataType::LargeList(item)
                | DataType::FixedSizeList(item, _)
                | DataType::Map(item, _) => item,
                _ => {
                    return Err(internal_datafusion_err!(
                        "Unexpected nested Avro data type {ty}"
                    ));
                }
            };
            retype_data(child.clone(), field.data_type())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .data_type(ty.clone())
        .child_data(children)
        .build()?)
}

type BatchStream = BoxStream<'static, Result<RecordBatch>>;

/// Match Spark's physical representation before applying generic Arrow casts.
pub(super) fn adapt_storage(
    source: SchemaRef,
    target: &Schema,
    matching: StructFieldMatching,
    batches: BatchStream,
) -> Result<(SchemaRef, BatchStream)> {
    if !target.flattened_fields().iter().any(|f| {
        matches!(f.data_type(), DataType::Date32)
            || super::interval::storage_type(f.data_type()).is_some()
    }) {
        return Ok((source, batches));
    }
    let index = StructFieldIndex::new(source.fields(), matching);
    let mut fields = source.fields().to_vec();
    let mut changes = vec![];
    for field in target.fields() {
        let Some((i, physical)) = index.find_matching_field(field)? else {
            continue;
        };
        let ty = match (physical.data_type(), field.data_type()) {
            (DataType::Int64 | DataType::Timestamp(..), DataType::Date32) => DataType::Date32,
            (src, dst) if super::interval::storage_type(dst).as_ref() == Some(src) => dst.clone(),
            (src, dst) if src.is_nested() && dst.is_nested() => {
                let inferred = super::interval::inferred_field(physical)?;
                if inferred.data_type().equals_datatype(src) {
                    continue;
                }
                inferred.data_type().clone()
            }
            _ => continue,
        };
        if fields[i].data_type() == &ty {
            continue;
        }
        fields[i] = Arc::new(physical.as_ref().clone().with_data_type(ty));
        changes.push(i);
    }
    if changes.is_empty() {
        return Ok((source, batches));
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, source.metadata().clone()));
    let output = schema.clone();
    let batches = batches
        .map(move |batch| {
            let mut columns = batch?.columns().to_vec();
            for &i in &changes {
                let ty = output.field(i).data_type();
                columns[i] = if matches!(ty, DataType::Date32) {
                    // Spark's legacy LONG -> DATE truncates raw milliseconds
                    // towards zero, regardless of the Avro timestamp unit.
                    let raw = cast(&columns[i], &DataType::Int64)?;
                    let days = raw
                        .as_primitive::<Int64Type>()
                        .unary::<_, Date32Type>(|value| (value / 86_400_000) as i32);
                    Arc::new(days)
                } else {
                    make_array(retype_data(columns[i].to_data(), ty)?)
                };
            }
            Ok(RecordBatch::try_new(output.clone(), columns)?)
        })
        .boxed();
    Ok((schema, batches))
}

/// Check requested fields before the generic Arrow adapter can perform a lossy
/// cast. Missing nullable fields and name resolution still belong to the adapter.
pub(super) fn validate_fields(
    source: &Fields,
    target: &Fields,
    matching: StructFieldMatching,
) -> Result<()> {
    let index = StructFieldIndex::new(source, matching);
    for field in target {
        if let Some((_, physical)) = index.find_matching_field(field)? {
            validate_type(
                field.name(),
                physical.data_type(),
                field.data_type(),
                matching,
            )?;
        }
    }
    Ok(())
}

fn validate_type(
    name: &str,
    source: &DataType,
    target: &DataType,
    matching: StructFieldMatching,
) -> Result<()> {
    use DataType::*;

    if source == target || source.is_null() {
        return Ok(());
    }
    match (source, target) {
        (Struct(actual), Struct(requested)) => validate_fields(actual, requested, matching),
        (List(actual) | LargeList(actual), List(requested) | LargeList(requested))
        | (Map(actual, _), Map(requested, _)) => {
            validate_type(name, actual.data_type(), requested.data_type(), matching)
        }
        (Decimal128(p, s), Decimal128(q, t)) => {
            // Spark SPARK-43380 checks the integer capacity even when the
            // particular values in the file would fit the requested schema.
            if i16::from(*p) - i16::from(*s) > i16::from(*q) - i16::from(*t) {
                return exec_err!(
                    "[AVRO_INCOMPATIBLE_READ_TYPE] Cannot read Avro field '{name}' of type decimal({p},{s}) as DECIMAL({q},{t})"
                );
            }
            Ok(())
        }
        (Int32 | Date32, Int32 | Int64 | Float64 | Date32)
        | (Float32, Float64)
        | (Date32, Timestamp(_, None))
        | (Int64, Timestamp(_, _) | Date32)
        | (Timestamp(_, _), Int64 | Date32)
        | (Timestamp(_, Some(_)), Timestamp(_, Some(_)))
        | (Timestamp(_, None), Timestamp(_, None)) => Ok(()),
        (from, to) if from.is_string() && to.is_string() || from.is_binary() && to.is_binary() => {
            Ok(())
        }
        (Dictionary(_, value), _) => validate_type(name, value, target, matching),
        (
            Boolean | Int32 | Int64 | Float32 | Float64 | Decimal128(..) | Date32 | Timestamp(..)
            | Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView | FixedSizeBinary(_),
            _,
        ) => {
            exec_err!(
                "Cannot convert Avro field '{name}' of type {source} to {target} because schema is incompatible"
            )
        }
        // Keep Arrow-specific types, including unions, on the existing path.
        _ => Ok(()),
    }
}
