// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};

use datafusion::arrow::error::ArrowError;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::schema::delta_col_eq;
use crate::snapshot::DeltaSnapshot;
use crate::spec::{
    ArrayType, ColumnMappingMode, ColumnMetadataKey, DataType, MapType, MetadataValue, StructField,
    StructType,
};

const COLUMN_MAPPING_METADATA_PREFIX: &str = "delta.columnMapping.";
const PARQUET_FIELD_NESTED_IDS_METADATA_KEY: &str = "parquet.field.nested.ids";

pub(crate) fn is_column_mapping_metadata_key(key: &str) -> bool {
    key.starts_with(COLUMN_MAPPING_METADATA_PREFIX)
        || key == PARQUET_FIELD_ID_META_KEY
        || key == ColumnMetadataKey::ParquetFieldId.as_ref()
        || key == PARQUET_FIELD_NESTED_IDS_METADATA_KEY
}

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
/// using a sequential id assignment. Intended for new table creation (name or id mode).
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

/// Returns the schema retaining only field-level column mapping metadata (`id` and
/// `physicalName`), used by `create_metadata_matches` when comparing catalog-managed
/// schemas while ignoring non-column-mapping field metadata.
pub fn column_mapping_metadata_only(schema: &StructType) -> StructType {
    retain_field_metadata(schema, &|key| {
        key == ColumnMetadataKey::ColumnMappingId.as_ref()
            || key == ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()
    })
}

fn retain_field_metadata(schema: &StructType, keep: &dyn Fn(&str) -> bool) -> StructType {
    fn map_field(field: &StructField, keep: &dyn Fn(&str) -> bool) -> StructField {
        StructField {
            name: field.name().clone(),
            data_type: map_type(field.data_type(), keep),
            nullable: field.is_nullable(),
            metadata: field
                .metadata()
                .iter()
                .filter(|(key, _)| keep(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        }
    }
    fn map_type(data_type: &DataType, keep: &dyn Fn(&str) -> bool) -> DataType {
        match data_type {
            DataType::Struct(st) => DataType::Struct(Box::new(
                StructType::try_new(st.fields().map(|field| map_field(field, keep)))
                    .unwrap_or_else(|_| empty_struct_type()),
            )),
            DataType::Array(at) => DataType::Array(Box::new(ArrayType::new(
                map_type(at.element_type(), keep),
                at.contains_null(),
            ))),
            DataType::Map(mt) => DataType::Map(Box::new(MapType::new(
                map_type(mt.key_type(), keep),
                map_type(mt.value_type(), keep),
                mt.value_contains_null(),
            ))),
            other => other.clone(),
        }
    }
    StructType::try_new(schema.fields().map(|field| map_field(field, keep)))
        .unwrap_or_else(|_| empty_struct_type())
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
        last.saturating_sub(1)
    } else {
        start_id.saturating_sub(1)
    };
    (merged, last_used)
}

/// Annotate a candidate `overwriteSchema = true` schema with column-mapping IDs and physical
/// names, reusing `(id, physicalName)` from `existing` (matched case-insensitively) only when
/// `existing` already possesses column-mapping annotations and the data types match with
/// compatible nullability, without copying non-column-mapping field metadata from `existing`.
pub(crate) fn annotate_schema_for_overwrite(
    existing: &StructType,
    candidate: &StructType,
    start_id: i64,
) -> (StructType, i64) {
    let counter = AtomicI64::new(start_id);
    let annotated = overwrite_struct(existing, candidate, &counter);
    let last = counter.load(Ordering::Relaxed);
    let last_used = if last > start_id {
        last.saturating_sub(1)
    } else {
        start_id.saturating_sub(1)
    };
    (annotated, last_used)
}

/// Where the column mapping of a table definition starts from.
pub enum ColumnMappingBase {
    /// Every column gets a new physical name, and an ID after this one. A new table
    /// starts after zero.
    After(i64),
}

impl ColumnMappingBase {
    /// Returns the base for a table that replaces the table of the snapshot, which is
    /// after the column IDs that the table has used, or `None` if the table has no
    /// column mapping.
    pub fn replacing(snapshot: &DeltaSnapshot) -> Result<Option<Self>, ArrowError> {
        if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
            return Ok(None);
        }
        let current = StructType::try_from(snapshot.schema())?;
        let used = snapshot
            .metadata()
            .configuration()
            .get(MAX_COLUMN_ID_KEY)
            .and_then(|id| id.parse::<i64>().ok())
            .unwrap_or_default()
            .max(compute_max_column_id(&current));
        Ok(Some(Self::After(used)))
    }
}

const COLUMN_MAPPING_MODE_KEY: &str = "delta.columnMapping.mode";
const MAX_COLUMN_ID_KEY: &str = "delta.columnMapping.maxColumnId";

/// Returns the column mapping mode of a table configuration, which is no column mapping
/// if the configuration has no valid mode.
pub fn column_mapping_mode(configuration: &HashMap<String, String>) -> ColumnMappingMode {
    configuration
        .get(COLUMN_MAPPING_MODE_KEY)
        .and_then(|mode| ColumnMappingMode::try_from(mode.as_str()).ok())
        .unwrap_or_default()
}

/// Resolves logical partition column names to physical names under `mode`.
pub(crate) fn resolve_physical_partition_columns(
    schema: &StructType,
    partition_columns: &[String],
    mode: ColumnMappingMode,
) -> datafusion_common::Result<Vec<String>> {
    partition_columns
        .iter()
        .map(|logical_name| {
            let field = schema.field_ignore_case(logical_name).ok_or_else(|| {
                datafusion_common::DataFusionError::Plan(format!(
                    "Partition column '{logical_name}' not found in logical schema"
                ))
            })?;
            Ok(field.physical_name(mode).to_string())
        })
        .collect()
}

/// Assigns the column mapping of a table definition: annotates the schema from the base,
/// and sets the mode and the maximum column ID in the configuration.
pub fn assign_column_mapping(
    schema: &StructType,
    mode: ColumnMappingMode,
    base: ColumnMappingBase,
    configuration: &mut HashMap<String, String>,
) -> crate::spec::DeltaResult<StructType> {
    if matches!(mode, ColumnMappingMode::None) {
        return Err(crate::spec::DeltaError::generic(
            "Column mapping mode must be 'name' or 'id' to assign column mapping",
        ));
    }
    let ColumnMappingBase::After(used) = base;
    if used < 0 {
        return Err(crate::spec::DeltaError::generic(format!(
            "Column mapping base ID must be non-negative, got {used}"
        )));
    }
    let start_id = used
        .checked_add(1)
        .ok_or_else(|| crate::spec::DeltaError::generic("Column mapping ID overflow"))?;
    let mut field_count: usize = 0;
    visit_fields(schema, &mut |_| {
        field_count = field_count.saturating_add(1);
    });
    let field_count_i64 = i64::try_from(field_count)
        .map_err(|_| crate::spec::DeltaError::generic("Column mapping ID overflow"))?;
    if start_id.checked_add(field_count_i64).is_none() {
        return Err(crate::spec::DeltaError::generic(
            "Column mapping ID overflow",
        ));
    }
    let (annotated, max_column_id) =
        annotate_new_fields_for_column_mapping(&empty_struct_type(), schema, start_id);
    configuration.insert(
        COLUMN_MAPPING_MODE_KEY.to_string(),
        mode.as_ref().to_string(),
    );
    configuration.insert(MAX_COLUMN_ID_KEY.to_string(), max_column_id.to_string());
    Ok(annotated)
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
            || key == ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()
            || key == "delta.columnMapping.nested.ids";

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
        .find(|f| delta_col_eq(f.name(), candidate.name()))
}

fn data_type_equals_ignore_case_and_compatible_nullability(
    existing: &DataType,
    candidate: &DataType,
) -> bool {
    match (existing, candidate) {
        (DataType::Primitive(a), DataType::Primitive(b)) => a == b,
        (DataType::Variant(_), DataType::Variant(_)) => true,
        (DataType::Array(a), DataType::Array(b)) => {
            (!a.contains_null() || b.contains_null())
                && data_type_equals_ignore_case_and_compatible_nullability(
                    a.element_type(),
                    b.element_type(),
                )
        }
        (DataType::Map(a), DataType::Map(b)) => {
            (!a.value_contains_null() || b.value_contains_null())
                && data_type_equals_ignore_case_and_compatible_nullability(
                    a.key_type(),
                    b.key_type(),
                )
                && data_type_equals_ignore_case_and_compatible_nullability(
                    a.value_type(),
                    b.value_type(),
                )
        }
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.fields().len() == b.fields().len()
                && a.fields().all(|af| {
                    b.field_ignore_case(af.name()).is_some_and(|bf| {
                        (!af.is_nullable() || bf.is_nullable())
                            && data_type_equals_ignore_case_and_compatible_nullability(
                                af.data_type(),
                                bf.data_type(),
                            )
                    })
                })
        }
        _ => false,
    }
}

fn overwrite_nested_type(
    existing_type: Option<&DataType>,
    new_type: &DataType,
    counter: &AtomicI64,
) -> DataType {
    match (existing_type, new_type) {
        (Some(DataType::Struct(prev_st)), DataType::Struct(new_st)) => DataType::Struct(Box::new(
            overwrite_struct(prev_st.as_ref(), new_st.as_ref(), counter),
        )),
        (_, DataType::Struct(new_st)) => DataType::Struct(Box::new(overwrite_struct(
            &empty_struct_type(),
            new_st.as_ref(),
            counter,
        ))),
        (prev_dt, DataType::Array(new_arr)) => {
            let prev_elem = match prev_dt {
                Some(DataType::Array(pa)) => Some(pa.element_type()),
                _ => None,
            };
            let elem = overwrite_nested_type(prev_elem, new_arr.element_type(), counter);
            DataType::Array(Box::new(ArrayType::new(elem, new_arr.contains_null())))
        }
        (prev_dt, DataType::Map(new_map)) => {
            let (prev_key, prev_val) = match prev_dt {
                Some(DataType::Map(pm)) => (Some(pm.key_type()), Some(pm.value_type())),
                _ => (None, None),
            };
            let new_key = overwrite_nested_type(prev_key, new_map.key_type(), counter);
            let new_val = overwrite_nested_type(prev_val, new_map.value_type(), counter);
            DataType::Map(Box::new(MapType::new(
                new_key,
                new_val,
                new_map.value_contains_null(),
            )))
        }
        (_, other) => other.clone(),
    }
}

fn overwrite_struct(
    existing: &StructType,
    candidate: &StructType,
    counter: &AtomicI64,
) -> StructType {
    let fields: Vec<StructField> = candidate
        .fields()
        .map(|nf| {
            let prev = existing.field_ignore_case(nf.name());
            let mut metadata = nf.metadata().clone();
            strip_parquet_field_id_metadata(&mut metadata);
            metadata.retain(|k, _| !is_column_mapping_metadata_key(k));

            let reuse_pair = prev.and_then(|p| {
                if (!p.is_nullable() || nf.is_nullable())
                    && data_type_equals_ignore_case_and_compatible_nullability(
                        p.data_type(),
                        nf.data_type(),
                    )
                {
                    column_mapping_id(p).zip(column_mapping_physical_name(p).map(str::to_string))
                } else {
                    None
                }
            });

            let reused = reuse_pair.is_some();
            let (assigned_id, assigned_phys) = reuse_pair.unwrap_or_else(|| {
                (
                    counter.fetch_add(1, Ordering::Relaxed),
                    new_physical_name(nf),
                )
            });

            metadata.insert(
                ColumnMetadataKey::ColumnMappingId.as_ref().to_string(),
                MetadataValue::Number(assigned_id),
            );
            metadata.insert(
                ColumnMetadataKey::ColumnMappingPhysicalName
                    .as_ref()
                    .to_string(),
                MetadataValue::String(assigned_phys),
            );
            if reused
                && let Some(prev_field) = prev
                && let Some(nested_ids) =
                    prev_field.metadata().get("delta.columnMapping.nested.ids")
            {
                metadata.insert(
                    "delta.columnMapping.nested.ids".to_string(),
                    nested_ids.clone(),
                );
            }

            let new_data_type =
                overwrite_nested_type(prev.map(StructField::data_type), nf.data_type(), counter);

            StructField {
                name: nf.name().clone(),
                data_type: new_data_type,
                nullable: nf.is_nullable(),
                metadata,
            }
        })
        .collect();
    StructType::try_new(fields).unwrap_or_else(|_| empty_struct_type())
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
    StructType::new_unchecked(Vec::<StructField>::new())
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
