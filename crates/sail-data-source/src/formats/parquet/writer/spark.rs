// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayData, RecordBatch, make_array};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use datafusion_common::Result;
use sail_common::geoarrow::extension::{GeoArrowEdges, GeoArrowWkbType};
use sail_common::spec::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_common_datafusion::variant::is_variant_storage_field;
use serde_json::{Value, json};

/// Spark consults the complete logical schema in the footer before falling back
/// to the Parquet schema. Never publish a partial schema or guess the meaning
/// of Arrow types without a corresponding Spark SQL type.
pub(super) fn spark_footer(schema: &Schema) -> Option<(String, Option<SchemaRef>)> {
    if !schema.flattened_fields().into_iter().any(|field| {
        is_variant_storage_field(field)
            || field.extension_type_name() == Some(GeoArrowWkbType::NAME)
            || field
                .metadata()
                .contains_key(SAIL_SPARK_INTERVAL_METADATA_KEY)
            || field.data_type() == &DataType::Null
    }) {
        return None;
    }
    let footer = struct_json(schema.fields())?.to_string();
    let fields = schema
        .fields()
        .iter()
        .map(storage_field)
        .collect::<Fields>();
    let storage = (fields != schema.fields)
        .then(|| Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())));
    Some((footer, storage))
}

fn struct_json(fields: &Fields) -> Option<Value> {
    let fields = fields
        .iter()
        .map(|field| {
            Some(json!({
                "name": field.name(),
                "type": field_json(field)?,
                "nullable": field.is_nullable(),
                "metadata": {}
            }))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(json!({"type": "struct", "fields": fields}))
}

fn field_json(field: &Field) -> Option<Value> {
    use DataType::*;
    if is_variant_storage_field(field) {
        return Some(json!("variant"));
    }
    if field.extension_type_name() == Some(GeoArrowWkbType::NAME) {
        let geo = field.try_extension_type::<GeoArrowWkbType>().ok()?.metadata;
        let crs = geo
            .crs
            .map(|crs| crs.authority_code())
            .unwrap_or_else(|| "SRID:ANY".to_owned());
        return match geo.edges {
            None => Some(json!(format!("geometry({crs})"))),
            Some(GeoArrowEdges::Spherical) => Some(json!(format!("geography({crs}, SPHERICAL)"))),
            _ => None,
        };
    }
    let ty = match field.data_type() {
        Null => "void",
        Boolean => "boolean",
        Int8 => "byte",
        Int16 => "short",
        Int32 => "integer",
        Int64 => "long",
        Float32 => "float",
        Float64 => "double",
        Utf8 | LargeUtf8 | Utf8View => "string",
        Binary | LargeBinary | BinaryView if field.extension_type_name().is_none() => "binary",
        Date32 => "date",
        Timestamp(TimeUnit::Microsecond, None) => "timestamp_ntz",
        Timestamp(TimeUnit::Microsecond, Some(_)) => "timestamp",
        Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) => {
            return Some(json!(format!("decimal({p},{s})")));
        }
        Interval(IntervalUnit::YearMonth) | Duration(TimeUnit::Microsecond) => {
            let raw = field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY)?;
            let interval = SparkIntervalMetadata::from_json(raw).ok()?;
            let start = json!(interval.start_field());
            let end = json!(interval.end_field());
            return Some(json!(if start == end {
                format!("interval {}", start.as_str()?)
            } else {
                format!("interval {} to {}", start.as_str()?, end.as_str()?)
            }));
        }
        Dictionary(_, value) => {
            return field_json(&field.clone().with_data_type(value.as_ref().clone()));
        }
        Struct(fields) => return struct_json(fields),
        List(item)
        | LargeList(item)
        | FixedSizeList(item, _)
        | ListView(item)
        | LargeListView(item) => {
            return Some(json!({
                "type": "array", "elementType": field_json(item)?, "containsNull": item.is_nullable()
            }));
        }
        Map(entries, _) => {
            let Struct(fields) = entries.data_type() else {
                return None;
            };
            let [key, value] = fields.as_ref() else {
                return None;
            };
            return Some(json!({
                "type": "map", "keyType": field_json(key)?, "valueType": field_json(value)?,
                "valueContainsNull": value.is_nullable()
            }));
        }
        _ => return None,
    };
    Some(json!(ty))
}

/// Parquet INTERVAL is a twelve-byte calendar interval. Spark stores a signed
/// count of months instead. Arrow YearMonth already has the exact INT32 layout.
fn storage_type(ty: &DataType) -> DataType {
    use DataType::*;
    match ty {
        Interval(IntervalUnit::YearMonth) => Int32,
        Dictionary(key, value) => Dictionary(key.clone(), Box::new(storage_type(value))),
        Struct(fields) => Struct(fields.iter().map(storage_field).collect()),
        List(item) => List(storage_field(item)),
        LargeList(item) => LargeList(storage_field(item)),
        ListView(item) => ListView(storage_field(item)),
        LargeListView(item) => LargeListView(storage_field(item)),
        FixedSizeList(item, n) => FixedSizeList(storage_field(item), *n),
        Map(entries, sorted) => Map(storage_field(entries), *sorted),
        _ => ty.clone(),
    }
}

fn storage_field(field: &FieldRef) -> FieldRef {
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(storage_type(field.data_type())),
    )
}

fn storage_data(data: ArrayData) -> Result<ArrayData> {
    let ty = storage_type(data.data_type());
    if &ty == data.data_type() {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(storage_data)
        .collect::<Result<Vec<_>>>()?;
    Ok(data
        .into_builder()
        .data_type(ty)
        .child_data(children)
        .build()?)
}

pub(super) fn storage_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Ok(Arc::clone(column))
            } else {
                Ok(make_array(storage_data(column.to_data())?))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}
