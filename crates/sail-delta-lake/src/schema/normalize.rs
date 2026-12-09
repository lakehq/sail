// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use parquet_variant_compute::VariantType;
use sail_common::spec::SPARK_METADATA_JSON_KEY;
use sail_common_datafusion::column_features::SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY;
use sail_common_datafusion::uuid::is_uuid_field;
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::schema::arrow_conversions::unshredded_variant_arrow_type;
use crate::schema::mapping::is_column_mapping_metadata_key;
use crate::spec::ColumnMetadataKey;

/// Normalize Arrow schemas for Delta Lake compatibility by rewriting timestamp
/// fields to UTC microseconds.
pub fn normalize_delta_schema(schema: &SchemaRef) -> SchemaRef {
    let normalized_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| normalize_field(field.as_ref()))
        .collect();

    if fields_differ(schema, &normalized_fields) {
        Arc::new(Schema::new(normalized_fields))
    } else {
        Arc::clone(schema)
    }
}

/// Remove source-table column mapping metadata before deriving a Delta target schema.
pub fn strip_column_mapping_metadata(schema: &SchemaRef) -> SchemaRef {
    let stripped_fields = schema
        .fields()
        .iter()
        .map(|field| strip_column_mapping_field(field.as_ref()))
        .collect::<Vec<_>>();

    if fields_differ(schema, &stripped_fields) {
        Arc::new(Schema::new_with_metadata(
            stripped_fields,
            schema.metadata().clone(),
        ))
    } else {
        Arc::clone(schema)
    }
}

/// Logical schema used when changing a catalog table's Delta location.
pub(crate) fn strip_internal_delta_metadata(schema: &Schema) -> SchemaRef {
    fn strip(field: &Field) -> Field {
        let mut field = field
            .clone()
            .with_data_type(transform_nested_fields(field.data_type(), strip));
        field
            .metadata_mut()
            .remove(ColumnMetadataKey::TypeChanges.as_ref());
        field
    }
    let schema = strip_column_mapping_metadata(&Arc::new(schema.clone()));
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| strip(field))
            .collect::<Vec<_>>(),
    ))
}

fn fields_differ(schema: &Schema, fields: &[Field]) -> bool {
    !schema
        .fields()
        .iter()
        .map(|field| field.as_ref())
        .eq(fields.iter())
}

fn strip_column_mapping_field(field: &Field) -> Field {
    let stripped_type = if is_variant_storage_field(field) {
        field.data_type().clone()
    } else {
        transform_nested_fields(field.data_type(), strip_column_mapping_field)
    };
    let mut stripped_field = if &stripped_type != field.data_type() {
        field.clone().with_data_type(stripped_type)
    } else {
        field.clone()
    };
    let mut metadata = stripped_field.metadata().clone();
    let mut changed = false;
    let previous_len = metadata.len();
    metadata.retain(|key, _| !is_column_mapping_metadata_key(key));
    if metadata.len() != previous_len {
        changed = true;
    }
    if let Some(spark_json) = metadata.get(SPARK_METADATA_JSON_KEY)
        && let Ok(serde_json::Value::Object(mut obj)) =
            serde_json::from_str::<serde_json::Value>(spark_json)
    {
        let obj_len = obj.len();
        obj.retain(|key, _| !is_column_mapping_metadata_key(key));
        if obj.len() != obj_len {
            changed = true;
            if obj.is_empty() {
                metadata.remove(SPARK_METADATA_JSON_KEY);
            } else if let Ok(serialized) = serde_json::to_string(&serde_json::Value::Object(obj)) {
                metadata.insert(SPARK_METADATA_JSON_KEY.to_string(), serialized);
            }
        }
    }
    if changed {
        stripped_field = stripped_field.with_metadata(metadata);
    }
    stripped_field
}

fn transform_nested_fields(data_type: &DataType, transform: fn(&Field) -> Field) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let transformed_fields = fields
                .iter()
                .map(|field| Arc::new(transform(field.as_ref())))
                .collect::<Fields>();
            DataType::Struct(transformed_fields)
        }
        DataType::List(field) => DataType::List(Arc::new(transform(field.as_ref()))),
        DataType::ListView(field) => DataType::ListView(Arc::new(transform(field.as_ref()))),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(Arc::new(transform(field.as_ref())), *size)
        }
        DataType::LargeList(field) => DataType::LargeList(Arc::new(transform(field.as_ref()))),
        DataType::LargeListView(field) => {
            DataType::LargeListView(Arc::new(transform(field.as_ref())))
        }
        DataType::Map(field, sorted) => DataType::Map(Arc::new(transform(field.as_ref())), *sorted),
        DataType::Dictionary(key, value) => {
            let inner = transform(&Field::new("", (**value).clone(), true));
            DataType::Dictionary(key.clone(), Box::new(inner.data_type().clone()))
        }
        _ => data_type.clone(),
    }
}

fn normalize_field(field: &Field) -> Field {
    if let DataType::Dictionary(_, value_type) = field.data_type() {
        let unwrapped = field.clone().with_data_type((**value_type).clone());
        return normalize_field(&unwrapped);
    }
    if is_variant_storage_field(field) {
        let normalized = field
            .clone()
            .with_data_type(unshredded_variant_arrow_type())
            .with_extension_type(VariantType);
        return strip_sail_write_metadata(normalized);
    }
    let normalized_type = match field.data_type() {
        DataType::Timestamp(_, Some(_)) => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::<str>::from("UTC")))
        }
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond,
            None,
        ) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Date64 => DataType::Date32,
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::FixedSizeBinary(_) if !is_uuid_field(field) => DataType::Binary,
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => DataType::List(Arc::new(normalize_field(elem.as_ref()))),
        data_type => transform_nested_fields(data_type, normalize_field),
    };
    let normalized_field = if &normalized_type != field.data_type() {
        field.clone().with_data_type(normalized_type)
    } else {
        field.clone()
    };
    strip_sail_write_metadata(normalized_field)
}

fn strip_sail_write_metadata(mut field: Field) -> Field {
    if field
        .metadata()
        .contains_key(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
    {
        let mut metadata = field.metadata().clone();
        metadata.remove(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY);
        field = field.with_metadata(metadata);
    }
    field
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use sail_common::spec::SPARK_METADATA_JSON_KEY;

    use super::strip_column_mapping_metadata;
    use crate::spec::{ColumnMetadataKey, MetadataValue, StructField};

    #[test]
    fn strip_column_mapping_metadata_removes_nested_spark_json_keys()
    -> Result<(), Box<dyn std::error::Error>> {
        let field = Field::new("v", DataType::Utf8, true).with_metadata(HashMap::from([(
            SPARK_METADATA_JSON_KEY.to_string(),
            serde_json::json!({
                "delta.columnMapping.id": 1,
                "delta.columnMapping.physicalName": "col-abc",
                "comment": "keep me"
            })
            .to_string(),
        )]));
        let schema = Arc::new(Schema::new(vec![field]));
        let stripped = strip_column_mapping_metadata(&schema);
        let delta_field = StructField::try_from(stripped.field(0))?;
        assert!(
            !delta_field
                .metadata()
                .contains_key(ColumnMetadataKey::ColumnMappingId.as_ref())
        );
        assert!(
            !delta_field
                .metadata()
                .contains_key(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
        );
        assert_eq!(
            delta_field.metadata().get("comment"),
            Some(&MetadataValue::String("keep me".to_string()))
        );

        // When only mapping keys were inside SPARK::metadata::json, remove the wrapper key entirely.
        let only_mapping =
            Field::new("id", DataType::Int64, true).with_metadata(HashMap::from([(
                SPARK_METADATA_JSON_KEY.to_string(),
                serde_json::json!({
                    "delta.columnMapping.id": 2,
                    "delta.columnMapping.physicalName": "col-id"
                })
                .to_string(),
            )]));
        let stripped_only =
            strip_column_mapping_metadata(&Arc::new(Schema::new(vec![only_mapping])));
        assert!(
            !stripped_only
                .field(0)
                .metadata()
                .contains_key(SPARK_METADATA_JSON_KEY)
        );
        Ok(())
    }
}
