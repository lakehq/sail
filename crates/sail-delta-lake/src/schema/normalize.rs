// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use sail_common::spec::SPARK_METADATA_JSON_KEY;
pub use sail_common_datafusion::catalog::delta::{
    normalize_delta_arrow_field, normalize_delta_arrow_schema as normalize_delta_schema,
};
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::schema::mapping::is_column_mapping_metadata_key;
use crate::spec::ColumnMetadataKey;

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

/// Logical schema used when syncing or changing a catalog table's Delta location.
pub(crate) fn strip_internal_delta_metadata(schema: &Schema) -> SchemaRef {
    fn strip(field: &Field) -> Field {
        let mut field = field
            .clone()
            .with_data_type(if is_variant_storage_field(field) {
                field.data_type().clone()
            } else {
                transform_nested_fields(field.data_type(), strip)
            });
        field
            .metadata_mut()
            .remove(ColumnMetadataKey::TypeChanges.as_ref());
        if let Some(spark_json) = field.metadata().get(SPARK_METADATA_JSON_KEY)
            && let Ok(serde_json::Value::Object(mut obj)) =
                serde_json::from_str::<serde_json::Value>(spark_json)
            && obj
                .remove(ColumnMetadataKey::TypeChanges.as_ref())
                .is_some()
        {
            let mut metadata = field.metadata().clone();
            if obj.is_empty() {
                metadata.remove(SPARK_METADATA_JSON_KEY);
            } else if let Ok(serialized) = serde_json::to_string(&serde_json::Value::Object(obj)) {
                metadata.insert(SPARK_METADATA_JSON_KEY.to_string(), serialized);
            }
            field = field.with_metadata(metadata);
        }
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
