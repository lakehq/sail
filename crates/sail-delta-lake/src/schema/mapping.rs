// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};

use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::spec::{
    ArrayType, ColumnMappingMode, ColumnMetadataKey, DataType, MapType, MetadataValue, StructField,
    StructType,
};

fn has_column_mapping_annotations(contains_key: impl Fn(&str) -> bool) -> bool {
    contains_key(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
        && contains_key(ColumnMetadataKey::ColumnMappingId.as_ref())
}

/// Resolve the effective column mapping mode from an explicit table property and kernel schema
/// field annotations.
pub(crate) fn effective_column_mapping_mode(
    table_schema: &StructType,
    explicit: Option<ColumnMappingMode>,
) -> ColumnMappingMode {
    if let Some(mode) = explicit {
        return mode;
    }
    if table_schema
        .fields()
        .any(|field| has_column_mapping_annotations(|key| field.metadata().contains_key(key)))
    {
        ColumnMappingMode::Name
    } else {
        ColumnMappingMode::None
    }
}

/// Resolve the effective column mapping mode from an explicit table property and Arrow schema
/// field annotations without re-parsing the JSON schema.
pub(crate) fn effective_column_mapping_mode_arrow(
    table_schema: &datafusion::arrow::datatypes::Schema,
    explicit: Option<ColumnMappingMode>,
) -> ColumnMappingMode {
    if let Some(mode) = explicit {
        return mode;
    }
    if table_schema
        .fields()
        .iter()
        .any(|field| has_column_mapping_annotations(|key| field.metadata().contains_key(key)))
    {
        ColumnMappingMode::Name
    } else {
        ColumnMappingMode::None
    }
}

/// Annotate a logical kernel schema with column mapping metadata (id + physicalName)
/// using a sequential id assignment. Intended only for new table creation (name mode).
pub fn annotate_schema_for_column_mapping(schema: &StructType) -> StructType {
    annotate_schema(schema, new_physical_name)
}

fn new_physical_name(_: &StructField) -> String {
    format!("col-{}", uuid::Uuid::new_v4())
}

/// Existing files have the logical field names in their Parquet schemas.
pub(crate) fn annotate_existing_schema(schema: &StructType) -> StructType {
    annotate_schema(schema, |field| field.name().clone())
}

fn annotate_schema(schema: &StructType, physical_name: fn(&StructField) -> String) -> StructType {
    let counter = AtomicI64::new(1);
    let annotated_fields: Vec<StructField> = schema
        .fields()
        .map(|f| annotate_field(f, &counter, physical_name))
        .collect();
    StructType::try_new(annotated_fields).unwrap_or_else(|_| empty_struct_type())
}

/// Annotate only new fields (compared to `existing`) within `candidate` with
/// column mapping metadata, starting from `start_id` (inclusive).
/// Returns the updated schema and the last used id.
pub fn annotate_new_fields_for_column_mapping(
    existing: &StructType,
    candidate: &StructType,
    start_id: i64,
) -> (StructType, i64) {
    let counter = AtomicI64::new(start_id);
    let merged = merge_struct(existing, candidate, &counter);
    let last = counter.load(Ordering::Relaxed);
    let last_used = if last > start_id {
        last - 1
    } else {
        start_id - 1
    };
    (merged, last_used)
}

fn visit_fields(schema: &StructType, visit: &mut impl FnMut(&StructField)) {
    fn visit_type(data_type: &DataType, visit: &mut impl FnMut(&StructField)) {
        match data_type {
            DataType::Struct(nested) => visit_fields(nested, visit),
            DataType::Array(array) => visit_type(array.element_type(), visit),
            DataType::Map(map) => {
                visit_type(map.key_type(), visit);
                visit_type(map.value_type(), visit);
            }
            _ => {}
        }
    }
    for field in schema.fields() {
        visit(field);
        visit_type(field.data_type(), visit);
    }
}

pub(crate) fn validate_mapped_schema(schema: &StructType) -> crate::spec::DeltaResult<()> {
    let mut error = None;
    visit_fields(schema, &mut |field| {
        let missing = if column_mapping_id(field).is_none() {
            Some("column ID")
        } else if column_mapping_physical_name(field).is_none() {
            Some("physical name")
        } else {
            None
        };
        if let Some(missing) = missing {
            error.get_or_insert_with(|| {
                crate::spec::DeltaError::schema(format!(
                    "Missing {missing} for mapped Delta field '{}'",
                    field.name()
                ))
            });
        }
    });
    error.map_or(Ok(()), Err)
}

/// Compute the maximum `delta.columnMapping.id` present in a logical kernel schema.
pub fn compute_max_column_id(schema: &StructType) -> i64 {
    let mut max_id = 0;
    visit_fields(schema, &mut |field| {
        max_id = max_id.max(column_mapping_id(field).unwrap_or_default());
    });
    max_id
}

fn column_mapping_id(field: &StructField) -> Option<i64> {
    field
        .get_config_value(&ColumnMetadataKey::ColumnMappingId)
        .and_then(|v| match v {
            MetadataValue::Number(n) => Some(*n),
            _ => None,
        })
}

fn column_mapping_physical_name(field: &StructField) -> Option<&str> {
    field
        .get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
        .and_then(|v| match v {
            MetadataValue::String(s) => Some(s.as_str()),
            _ => None,
        })
}

fn strip_parquet_field_id_metadata(metadata: &mut HashMap<String, MetadataValue>) {
    metadata.remove(PARQUET_FIELD_ID_META_KEY);
    metadata.remove(ColumnMetadataKey::ParquetFieldId.as_ref());
}

fn merge_metadata(prev: &StructField, new: &StructField) -> HashMap<String, MetadataValue> {
    let mut merged = prev.metadata().clone();
    strip_parquet_field_id_metadata(&mut merged);

    for (key, value) in new.metadata() {
        let is_column_mapping_key = key == ColumnMetadataKey::ColumnMappingId.as_ref()
            || key == ColumnMetadataKey::ColumnMappingPhysicalName.as_ref();

        if is_column_mapping_key {
            // Preserve existing column mapping metadata if present; otherwise add it.
            merged.entry(key.clone()).or_insert_with(|| value.clone());
        } else if key != PARQUET_FIELD_ID_META_KEY
            && key != ColumnMetadataKey::ParquetFieldId.as_ref()
        {
            // For non-column-mapping keys, prefer the value from the new field (to keep user-added metadata).
            merged.insert(key.clone(), value.clone());
        }
    }

    merged
}

fn annotate_field(
    field: &StructField,
    counter: &AtomicI64,
    physical_name: fn(&StructField) -> String,
) -> StructField {
    let next_id = counter.fetch_add(1, Ordering::Relaxed);

    let mut annotated = field.clone();
    strip_parquet_field_id_metadata(&mut annotated.metadata);
    let annotated = annotated.add_metadata([
        (
            ColumnMetadataKey::ColumnMappingId.as_ref(),
            MetadataValue::Number(next_id),
        ),
        (
            ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
            MetadataValue::String(physical_name(field)),
        ),
    ]);

    let new_data_type = annotate_nested_type(annotated.data_type(), counter, physical_name);
    StructField {
        name: annotated.name().clone(),
        data_type: new_data_type,
        nullable: annotated.is_nullable(),
        metadata: annotated.metadata().clone(),
    }
}

fn annotate_nested_type(
    data_type: &DataType,
    counter: &AtomicI64,
    physical_name: fn(&StructField) -> String,
) -> DataType {
    match data_type {
        DataType::Struct(st) => {
            let fields: Vec<StructField> = st
                .fields()
                .map(|f| annotate_field(f, counter, physical_name))
                .collect();
            let result = StructType::try_new(fields).unwrap_or_else(|_| empty_struct_type());
            DataType::Struct(Box::new(result))
        }
        DataType::Array(at) => {
            let new_elem = annotate_nested_type(at.element_type(), counter, physical_name);
            DataType::Array(Box::new(ArrayType::new(new_elem, at.contains_null())))
        }
        DataType::Map(mt) => {
            let new_key = annotate_nested_type(mt.key_type(), counter, physical_name);
            let new_value = annotate_nested_type(mt.value_type(), counter, physical_name);
            DataType::Map(Box::new(MapType::new(
                new_key,
                new_value,
                mt.value_contains_null(),
            )))
        }
        other => other.clone(),
    }
}

fn merge_types(existing_type: &DataType, new_type: &DataType, counter: &AtomicI64) -> DataType {
    match (existing_type, new_type) {
        (DataType::Struct(prev_st), DataType::Struct(new_st)) => DataType::Struct(Box::new(
            merge_struct(prev_st.as_ref(), new_st.as_ref(), counter),
        )),
        (DataType::Array(prev_arr), DataType::Array(new_arr)) => {
            let merged_elem = merge_types(prev_arr.element_type(), new_arr.element_type(), counter);
            DataType::Array(Box::new(ArrayType::new(
                merged_elem,
                new_arr.contains_null(),
            )))
        }
        (DataType::Map(prev_map), DataType::Map(new_map)) => {
            let new_key = merge_types(prev_map.key_type(), new_map.key_type(), counter);
            let new_value = merge_types(prev_map.value_type(), new_map.value_type(), counter);
            DataType::Map(Box::new(MapType::new(
                new_key,
                new_value,
                new_map.value_contains_null(),
            )))
        }
        (_, _) => new_type.clone(),
    }
}

fn find_matching_field<'a>(
    candidate: &StructField,
    existing_fields: &'a [&StructField],
) -> Option<&'a StructField> {
    if let Some(cid) = column_mapping_id(candidate)
        && let Some(field) = existing_fields
            .iter()
            .copied()
            .find(|f| column_mapping_id(f) == Some(cid))
    {
        return Some(field);
    }

    if let Some(phys) = column_mapping_physical_name(candidate)
        && let Some(field) = existing_fields
            .iter()
            .copied()
            .find(|f| column_mapping_physical_name(f) == Some(phys))
    {
        return Some(field);
    }

    existing_fields
        .iter()
        .copied()
        .find(|f| f.name() == candidate.name())
}

fn merge_struct(existing: &StructType, candidate: &StructType, counter: &AtomicI64) -> StructType {
    let existing_fields: Vec<&StructField> = existing.fields().collect();
    let merged_fields: Vec<StructField> = candidate
        .fields()
        .map(|nf| {
            let prev = find_matching_field(nf, &existing_fields);
            if let Some(prev_field) = prev {
                let merged_dtype = merge_types(prev_field.data_type(), nf.data_type(), counter);
                let merged_metadata = merge_metadata(prev_field, nf);
                StructField {
                    name: nf.name().clone(),
                    data_type: merged_dtype,
                    nullable: nf.is_nullable(),
                    metadata: merged_metadata,
                }
            } else {
                annotate_field(nf, counter, new_physical_name)
            }
        })
        .collect();
    StructType::try_new(merged_fields).unwrap_or_else(|_| empty_struct_type())
}

fn empty_struct_type() -> StructType {
    StructType::try_new(Vec::<StructField>::new())
        .unwrap_or_else(|_| unreachable!("empty struct type is always valid"))
}

#[cfg(test)]
#[expect(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn annotation_strips_transient_parquet_field_ids() {
        let rate = StructField::new("rate", DataType::LONG, true).with_metadata([
            (PARQUET_FIELD_ID_META_KEY, MetadataValue::Number(30)),
            (
                ColumnMetadataKey::ParquetFieldId.as_ref(),
                MetadataValue::Number(30),
            ),
        ]);
        let nested = StructType::try_new(vec![rate]).expect("nested schema");
        let details = StructField::new("details", DataType::Struct(Box::new(nested)), true)
            .with_metadata([(PARQUET_FIELD_ID_META_KEY, MetadataValue::Number(20))]);
        let schema = StructType::try_new(vec![details]).expect("schema");

        let annotated = annotate_schema_for_column_mapping(&schema);
        let details = annotated.field("details").expect("details field");
        let DataType::Struct(nested) = details.data_type() else {
            panic!("details must be a struct");
        };
        let rate = nested.field("rate").expect("rate field");

        for field in [details, rate] {
            assert!(!field.metadata().contains_key(PARQUET_FIELD_ID_META_KEY));
            assert!(
                !field
                    .metadata()
                    .contains_key(ColumnMetadataKey::ParquetFieldId.as_ref())
            );
            assert!(field.metadata().contains_key("delta.columnMapping.id"));
        }
    }
}
