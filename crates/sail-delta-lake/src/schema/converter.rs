// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, LargeListViewArray, ListArray,
    ListViewArray, MapArray, StructArray, new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field, Fields, Schema as ArrowSchema, SchemaRef,
};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::{DataFusionError, Result, exec_err};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use sail_common_datafusion::array::record_batch::{
    StructFieldMatchMode, cast_field_recursively_with_tz,
};
use sail_common_datafusion::schema_evolution::{
    StructFieldMatching, cast_array_with_schema_evolution_relaxed_tz,
};
use sail_common_datafusion::variant::is_variant_storage_field;
use serde::{Deserialize, Serialize};

use super::find_arrow_field_ignore_case;
use crate::spec::{
    ColumnMappingMode, ColumnMetadataKey, DataType, DeltaError as DeltaTableError, DeltaResult,
    MetadataValue, StructField, StructType,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalPartitionColumn {
    pub logical_name: String,
    pub physical_name: String,
}

impl PhysicalPartitionColumn {
    pub fn new(logical_name: impl Into<String>, physical_name: impl Into<String>) -> Self {
        Self {
            logical_name: logical_name.into(),
            physical_name: physical_name.into(),
        }
    }
}

pub fn arrow_schema_from_struct_type(
    schema: &StructType,
    partition_columns: &[String],
    wrap_partitions: bool,
) -> DeltaResult<SchemaRef> {
    let resolved_partitions: Vec<&StructField> = partition_columns
        .iter()
        .map(|partition_col| {
            schema
                .field_ignore_case(partition_col)
                .ok_or_else(|| DeltaTableError::missing_column(partition_col))
        })
        .collect::<DeltaResult<Vec<_>>>()?;

    let mut fields: Vec<Field> = schema
        .fields()
        .filter(|f| !resolved_partitions.iter().any(|p| p.name() == f.name()))
        .map(field_from_struct_field)
        .collect::<Result<Vec<Field>, DeltaTableError>>()?;
    for f in resolved_partitions {
        let field = field_from_struct_field(f)?;
        let corrected = if wrap_partitions {
            wrap_partition_type(field.data_type())
        } else {
            field.data_type().clone()
        };
        fields.push(field.with_data_type(corrected));
    }

    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// Build the physical Arrow schema used for Delta Parquet data files.
///
/// Name mode strips Delta-side field ID metadata, then re-adds each ID under Arrow's
/// `PARQUET:field_id` key so nested IDs reach the Parquet footer.
pub fn get_physical_arrow_schema(
    logical: &StructType,
    mode: ColumnMappingMode,
) -> DeltaResult<ArrowSchema> {
    // Build the stripped Delta physical schema first, then restore IDs only for Parquet.
    let physical_kernel = logical.make_physical(mode);
    let physical_arrow = ArrowSchema::try_from(&physical_kernel)?;
    match mode {
        ColumnMappingMode::Name | ColumnMappingMode::Id => {
            enrich_arrow_with_parquet_field_ids(&physical_arrow, logical)
        }
        ColumnMappingMode::None => Ok(physical_arrow),
    }
}

/// Build a physical schema for metadata and statistics without Parquet footer field IDs.
///
/// This is the Arrow-native equivalent of `StructType::make_physical`. It reads the
/// `delta.columnMapping.physicalName` metadata from each Arrow field and renames the
/// field accordingly.
pub fn make_physical_arrow_schema(logical: &ArrowSchema, mode: ColumnMappingMode) -> ArrowSchema {
    let new_fields: Vec<Field> = logical
        .fields()
        .iter()
        .map(|f| make_physical_arrow_field(f.as_ref(), mode))
        .collect();
    ArrowSchema::new(new_fields).with_metadata(logical.metadata().clone())
}

pub fn attach_column_mapping_metadata(requested: &ArrowSchema, table: &ArrowSchema) -> ArrowSchema {
    let fields = requested
        .fields()
        .iter()
        .map(|requested| {
            find_arrow_field_ignore_case(table.fields(), requested.name())
                .map(|(_, table_field)| attach_field_mapping_metadata(requested, table_field))
                .unwrap_or_else(|| requested.as_ref().clone())
        })
        .collect::<Vec<_>>();
    ArrowSchema::new(fields).with_metadata(requested.metadata().clone())
}

fn attach_field_mapping_metadata(requested: &Field, table: &Field) -> Field {
    let mut metadata = requested.metadata().clone();
    for key in [
        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
        ColumnMetadataKey::ColumnMappingId.as_ref(),
        ColumnMetadataKey::ParquetFieldId.as_ref(),
        PARQUET_FIELD_ID_META_KEY,
    ] {
        if let Some(value) = table.metadata().get(key) {
            metadata.insert(key.to_string(), value.clone());
        }
    }

    if is_variant_storage_field(requested) || is_variant_storage_field(table) {
        return requested.clone().with_metadata(metadata);
    }

    requested
        .clone()
        .with_data_type(attach_data_type_mapping_metadata(
            requested.data_type(),
            table.data_type(),
        ))
        .with_metadata(metadata)
}

fn attach_data_type_mapping_metadata(
    requested: &ArrowDataType,
    table: &ArrowDataType,
) -> ArrowDataType {
    match (requested, table) {
        (ArrowDataType::Dictionary(key, req_val), _) => {
            let inner = attach_data_type_mapping_metadata(req_val, table);
            ArrowDataType::Dictionary(key.clone(), Box::new(inner))
        }
        (_, ArrowDataType::Dictionary(_, tbl_val)) => {
            attach_data_type_mapping_metadata(requested, tbl_val)
        }
        (ArrowDataType::Struct(requested), ArrowDataType::Struct(table)) => {
            let fields = requested
                .iter()
                .map(|requested| {
                    find_arrow_field_ignore_case(table, requested.name())
                        .map(|(_, table_field)| {
                            attach_field_mapping_metadata(requested, table_field)
                        })
                        .unwrap_or_else(|| requested.as_ref().clone())
                })
                .collect::<Vec<_>>();
            ArrowDataType::Struct(fields.into())
        }
        (
            ArrowDataType::List(requested),
            ArrowDataType::List(table)
            | ArrowDataType::LargeList(table)
            | ArrowDataType::FixedSizeList(table, _)
            | ArrowDataType::ListView(table)
            | ArrowDataType::LargeListView(table),
        ) => ArrowDataType::List(Arc::new(attach_field_mapping_metadata(requested, table))),
        (
            ArrowDataType::LargeList(requested),
            ArrowDataType::List(table)
            | ArrowDataType::LargeList(table)
            | ArrowDataType::FixedSizeList(table, _)
            | ArrowDataType::ListView(table)
            | ArrowDataType::LargeListView(table),
        ) => ArrowDataType::LargeList(Arc::new(attach_field_mapping_metadata(requested, table))),
        (
            ArrowDataType::ListView(requested),
            ArrowDataType::List(table)
            | ArrowDataType::LargeList(table)
            | ArrowDataType::FixedSizeList(table, _)
            | ArrowDataType::ListView(table)
            | ArrowDataType::LargeListView(table),
        ) => ArrowDataType::ListView(Arc::new(attach_field_mapping_metadata(requested, table))),
        (
            ArrowDataType::LargeListView(requested),
            ArrowDataType::List(table)
            | ArrowDataType::LargeList(table)
            | ArrowDataType::FixedSizeList(table, _)
            | ArrowDataType::ListView(table)
            | ArrowDataType::LargeListView(table),
        ) => {
            ArrowDataType::LargeListView(Arc::new(attach_field_mapping_metadata(requested, table)))
        }
        (
            ArrowDataType::FixedSizeList(requested, requested_len),
            ArrowDataType::List(table)
            | ArrowDataType::LargeList(table)
            | ArrowDataType::FixedSizeList(table, _)
            | ArrowDataType::ListView(table)
            | ArrowDataType::LargeListView(table),
        ) => ArrowDataType::FixedSizeList(
            Arc::new(attach_field_mapping_metadata(requested, table)),
            *requested_len,
        ),
        (ArrowDataType::Map(requested, sorted), ArrowDataType::Map(table, _)) => {
            let (ArrowDataType::Struct(req_kv), ArrowDataType::Struct(tbl_kv)) =
                (requested.data_type(), table.data_type())
            else {
                return ArrowDataType::Map(requested.clone(), *sorted);
            };
            let ([req_k, req_v], [tbl_k, tbl_v]) = (req_kv.as_ref(), tbl_kv.as_ref()) else {
                return ArrowDataType::Map(requested.clone(), *sorted);
            };
            let new_k = Arc::new(attach_field_mapping_metadata(req_k, tbl_k));
            let new_v = Arc::new(attach_field_mapping_metadata(req_v, tbl_v));
            let new_entries = requested
                .as_ref()
                .clone()
                .with_data_type(ArrowDataType::Struct(vec![new_k, new_v].into()));
            ArrowDataType::Map(Arc::new(new_entries), *sorted)
        }
        _ => requested.clone(),
    }
}

/// Get the physical name of an Arrow field under a given column mapping mode.
///
/// This is the Arrow-native equivalent of `StructField::physical_name`.
pub fn arrow_field_physical_name(field: &Field, mode: ColumnMappingMode) -> &str {
    match mode {
        ColumnMappingMode::None => field.name().as_str(),
        ColumnMappingMode::Id | ColumnMappingMode::Name => field
            .metadata()
            .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
            .map(|s| s.as_str())
            .unwrap_or_else(|| field.name().as_str()),
    }
}

/// Resolve every logical struct field path to its physical Delta column path.
pub fn logical_to_physical_arrow_paths(
    schema: &ArrowSchema,
    mode: ColumnMappingMode,
) -> HashMap<Vec<String>, Vec<String>> {
    fn add_fields(
        fields: &Fields,
        mode: ColumnMappingMode,
        logical_prefix: &[String],
        physical_prefix: &[String],
        paths: &mut HashMap<Vec<String>, Vec<String>>,
    ) {
        for field in fields {
            let mut logical_path = logical_prefix.to_vec();
            logical_path.push(field.name().clone());
            let mut physical_path = physical_prefix.to_vec();
            physical_path.push(arrow_field_physical_name(field, mode).to_string());
            paths.insert(logical_path.clone(), physical_path.clone());
            if !is_variant_storage_field(field.as_ref())
                && let ArrowDataType::Struct(children) = field.data_type()
            {
                add_fields(children, mode, &logical_path, &physical_path, paths);
            }
        }
    }

    let mut paths = HashMap::new();
    add_fields(schema.fields(), mode, &[], &[], &mut paths);
    paths
}

pub fn restore_logical_record_batch(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
    mode: ColumnMappingMode,
) -> Result<RecordBatch> {
    if batch.schema_ref() == target_schema {
        return Ok(batch.clone());
    }

    let matching = match mode {
        ColumnMappingMode::None => StructFieldMatching::Name,
        ColumnMappingMode::Name => StructFieldMatching::PhysicalName,
        ColumnMappingMode::Id => StructFieldMatching::FieldId,
    };
    let source_schema = batch.schema();
    let columns = target_schema
        .fields()
        .iter()
        .map(|target| match source_schema.index_of(target.name()) {
            Ok(index) => cast_array_with_schema_evolution_relaxed_tz(
                batch.column(index),
                target.as_ref(),
                &datafusion_common::format::DEFAULT_CAST_OPTIONS,
                matching,
            ),
            Err(_) if target.is_nullable() || matches!(target.data_type(), ArrowDataType::Null) => {
                Ok(new_null_array(target.data_type(), batch.num_rows()))
            }
            Err(_) => Err(DataFusionError::Plan(format!(
                "missing required column '{}' while restoring Delta logical schema",
                target.name()
            ))),
        })
        .collect::<Result<Vec<_>>>()?;

    if columns.is_empty() {
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(target_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )?)
    } else {
        Ok(RecordBatch::try_new(Arc::clone(target_schema), columns)?)
    }
}

#[cfg(test)]
fn adapt_array_to_physical_field(
    source: &ArrayRef,
    logical_field: &Field,
    physical_field: &Field,
) -> Result<ArrayRef> {
    adapt_array_to_physical_field_with_source_and_tz(
        source,
        None,
        logical_field,
        physical_field,
        None,
    )
}

fn can_skip_logical_alignment(
    source_type: &ArrowDataType,
    source_field: Option<&Field>,
    logical_field: &Field,
) -> bool {
    if source_type != logical_field.data_type()
        || is_variant_storage_field(logical_field)
        || logical_field
            .metadata()
            .contains_key("ARROW:extension:name")
        || source_field.is_some_and(|sf| {
            is_variant_storage_field(sf) || sf.metadata().contains_key("ARROW:extension:name")
        })
    {
        return false;
    }
    fn has_no_special_containers(dt: &ArrowDataType) -> bool {
        match dt {
            ArrowDataType::Dictionary(_, _)
            | ArrowDataType::RunEndEncoded(_, _)
            | ArrowDataType::ListView(_)
            | ArrowDataType::LargeListView(_) => false,
            ArrowDataType::Struct(fields) => fields.iter().all(|f| {
                !is_variant_storage_field(f)
                    && !f.metadata().contains_key("ARROW:extension:name")
                    && has_no_special_containers(f.data_type())
            }),
            ArrowDataType::List(elem)
            | ArrowDataType::LargeList(elem)
            | ArrowDataType::FixedSizeList(elem, _) => {
                !is_variant_storage_field(elem)
                    && !elem.metadata().contains_key("ARROW:extension:name")
                    && has_no_special_containers(elem.data_type())
            }
            ArrowDataType::Map(entries, _) => {
                let ArrowDataType::Struct(kv) = entries.data_type() else {
                    return false;
                };
                kv.iter().all(|f| {
                    !is_variant_storage_field(f)
                        && !f.metadata().contains_key("ARROW:extension:name")
                        && has_no_special_containers(f.data_type())
                })
            }
            _ => true,
        }
    }
    has_no_special_containers(source_type)
}

fn expand_fixed_size_list_nulls(nulls: &NullBuffer, value_len: i32) -> Option<NullBuffer> {
    let width = usize::try_from(value_len).ok().filter(|&w| w > 0)?;
    let mut expanded = Vec::with_capacity(nulls.len().saturating_mul(width));
    for row in 0..nulls.len() {
        let valid = nulls.is_valid(row);
        expanded.extend(std::iter::repeat_n(valid, width));
    }
    Some(NullBuffer::from(expanded))
}

pub(crate) fn adapt_array_to_physical_field_with_source_and_tz(
    source: &ArrayRef,
    source_field: Option<&Field>,
    logical_field: &Field,
    physical_field: &Field,
    session_timezone: Option<&str>,
) -> Result<ArrayRef> {
    if source.data_type() == &ArrowDataType::Null
        && !physical_field.is_nullable()
        && !source.is_empty()
    {
        return exec_err!(
            "required field '{}' contains null values",
            logical_field.name()
        );
    }

    if can_skip_logical_alignment(source.data_type(), source_field, logical_field) {
        return rebind_logical_to_physical_field(source, logical_field, physical_field, None);
    }

    let aligned_logical = cast_field_recursively_with_tz(
        source,
        source_field,
        logical_field,
        StructFieldMatchMode::CaseInsensitiveName,
        session_timezone,
    )?;
    rebind_logical_to_physical_field(&aligned_logical, logical_field, physical_field, None)
}

fn rebind_logical_to_physical_field(
    aligned: &ArrayRef,
    logical_field: &Field,
    physical_field: &Field,
    parent_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    if !physical_field.is_nullable() {
        if aligned.data_type() == &ArrowDataType::Null {
            if (0..aligned.len())
                .any(|index| parent_nulls.is_none_or(|nulls| nulls.is_valid(index)))
            {
                return exec_err!(
                    "required field '{}' contains null values",
                    logical_field.name()
                );
            }
        } else if let Some(logical_nulls) = aligned.logical_nulls()
            && logical_nulls.null_count() > 0
            && (0..aligned.len()).any(|index| {
                parent_nulls.is_none_or(|nulls| nulls.is_valid(index))
                    && logical_nulls.is_null(index)
            })
        {
            return exec_err!(
                "required field '{}' contains null values",
                logical_field.name()
            );
        }
    }

    if aligned.data_type() == &ArrowDataType::Null
        && physical_field.data_type() == &ArrowDataType::Null
    {
        return Ok(new_null_array(physical_field.data_type(), aligned.len()));
    }

    if is_variant_storage_field(logical_field) || is_variant_storage_field(physical_field) {
        if aligned.data_type() == &ArrowDataType::Null {
            return cast_field_recursively_with_tz(
                aligned,
                Some(logical_field),
                physical_field,
                StructFieldMatchMode::CaseInsensitiveName,
                None,
            );
        }
        return Ok(Arc::clone(aligned));
    }

    match (logical_field.data_type(), physical_field.data_type()) {
        (ArrowDataType::Struct(logical_fields), ArrowDataType::Struct(physical_fields)) => {
            let Some(source_struct) = aligned.as_any().downcast_ref::<StructArray>() else {
                return exec_err!("expected struct array for field '{}'", logical_field.name());
            };
            if logical_fields.len() != physical_fields.len()
                || source_struct.num_columns() != physical_fields.len()
            {
                return exec_err!(
                    "cannot adapt struct field '{}': logical field count {} differs from physical field count {}",
                    logical_field.name(),
                    logical_fields.len(),
                    physical_fields.len()
                );
            }
            let combined_nulls = NullBuffer::union(parent_nulls, source_struct.nulls());
            let arrays = logical_fields
                .iter()
                .zip(physical_fields.iter())
                .enumerate()
                .map(|(idx, (logical, physical))| {
                    rebind_logical_to_physical_field(
                        source_struct.column(idx),
                        logical.as_ref(),
                        physical.as_ref(),
                        combined_nulls.as_ref(),
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let struct_nulls = if parent_nulls.is_some_and(|n| n.null_count() > 0)
                && physical_fields.iter().any(|f| !f.is_nullable())
            {
                combined_nulls
            } else {
                source_struct.nulls().cloned()
            };
            Ok(Arc::new(StructArray::try_new_with_length(
                physical_fields.clone(),
                arrays,
                struct_nulls,
                source_struct.len(),
            )?))
        }
        (ArrowDataType::List(logical), ArrowDataType::List(physical)) => {
            let Some(source_list) = aligned.as_any().downcast_ref::<ListArray>() else {
                return exec_err!("expected list array for field '{}'", logical_field.name());
            };
            let values =
                rebind_logical_to_physical_field(source_list.values(), logical, physical, None)?;
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(physical),
                source_list.offsets().clone(),
                values,
                source_list.nulls().cloned(),
            )?))
        }
        (ArrowDataType::LargeList(logical), ArrowDataType::LargeList(physical)) => {
            let Some(source_list) = aligned.as_any().downcast_ref::<LargeListArray>() else {
                return exec_err!(
                    "expected large list array for field '{}'",
                    logical_field.name()
                );
            };
            let values =
                rebind_logical_to_physical_field(source_list.values(), logical, physical, None)?;
            Ok(Arc::new(LargeListArray::try_new(
                Arc::clone(physical),
                source_list.offsets().clone(),
                values,
                source_list.nulls().cloned(),
            )?))
        }
        (ArrowDataType::ListView(logical), ArrowDataType::ListView(physical)) => {
            let Some(source_list) = aligned.as_any().downcast_ref::<ListViewArray>() else {
                return exec_err!(
                    "expected list view array for field '{}'",
                    logical_field.name()
                );
            };
            let values =
                rebind_logical_to_physical_field(source_list.values(), logical, physical, None)?;
            Ok(Arc::new(ListViewArray::try_new(
                Arc::clone(physical),
                source_list.offsets().clone(),
                source_list.sizes().clone(),
                values,
                source_list.nulls().cloned(),
            )?))
        }
        (ArrowDataType::LargeListView(logical), ArrowDataType::LargeListView(physical)) => {
            let Some(source_list) = aligned.as_any().downcast_ref::<LargeListViewArray>() else {
                return exec_err!(
                    "expected large list view array for field '{}'",
                    logical_field.name()
                );
            };
            let values =
                rebind_logical_to_physical_field(source_list.values(), logical, physical, None)?;
            Ok(Arc::new(LargeListViewArray::try_new(
                Arc::clone(physical),
                source_list.offsets().clone(),
                source_list.sizes().clone(),
                values,
                source_list.nulls().cloned(),
            )?))
        }
        (
            ArrowDataType::FixedSizeList(logical, logical_len),
            ArrowDataType::FixedSizeList(physical, physical_len),
        ) => {
            let Some(source_list) = aligned.as_any().downcast_ref::<FixedSizeListArray>() else {
                return exec_err!(
                    "expected fixed-size list array for field '{}'",
                    logical_field.name()
                );
            };
            if logical_len != physical_len || source_list.value_length() != *physical_len {
                return exec_err!(
                    "cannot adapt fixed-size list field '{}' from length {} to {}",
                    logical_field.name(),
                    source_list.value_length(),
                    physical_len
                );
            }
            let combined_list_nulls = NullBuffer::union(parent_nulls, source_list.nulls());
            let expanded_child_nulls = combined_list_nulls
                .as_ref()
                .filter(|n| n.null_count() > 0)
                .and_then(|n| expand_fixed_size_list_nulls(n, *physical_len));
            let values = rebind_logical_to_physical_field(
                source_list.values(),
                logical,
                physical,
                expanded_child_nulls.as_ref(),
            )?;
            let list_nulls =
                if parent_nulls.is_some_and(|n| n.null_count() > 0) && !physical.is_nullable() {
                    combined_list_nulls
                } else {
                    source_list.nulls().cloned()
                };
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(physical),
                *physical_len,
                values,
                list_nulls,
                source_list.len(),
            )?))
        }
        (ArrowDataType::Map(logical, _), ArrowDataType::Map(physical, sorted)) => {
            let Some(source_map) = aligned.as_any().downcast_ref::<MapArray>() else {
                return exec_err!("expected map array for field '{}'", logical_field.name());
            };
            let (ArrowDataType::Struct(logical_entries), ArrowDataType::Struct(physical_entries)) =
                (logical.data_type(), physical.data_type())
            else {
                return exec_err!("map field '{}' has invalid entries", logical_field.name());
            };
            let ([logical_k, logical_v], [physical_k, physical_v]) =
                (logical_entries.as_ref(), physical_entries.as_ref())
            else {
                return exec_err!(
                    "cannot adapt map field '{}': expected 2 key/value entries",
                    logical_field.name()
                );
            };
            if source_map.entries().num_columns() != 2 {
                return exec_err!(
                    "cannot adapt map field '{}': expected 2 entry columns",
                    logical_field.name()
                );
            }
            let new_keys = rebind_logical_to_physical_field(
                source_map.entries().column(0),
                logical_k.as_ref(),
                physical_k.as_ref(),
                source_map.entries().nulls(),
            )?;
            let new_vals = rebind_logical_to_physical_field(
                source_map.entries().column(1),
                logical_v.as_ref(),
                physical_v.as_ref(),
                source_map.entries().nulls(),
            )?;
            let entries = StructArray::try_new_with_length(
                physical_entries.clone(),
                vec![new_keys, new_vals],
                source_map.entries().nulls().cloned(),
                source_map.entries().len(),
            )?;
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(physical),
                source_map.offsets().clone(),
                entries,
                source_map.nulls().cloned(),
                *sorted,
            )?))
        }
        _ if aligned.data_type() == physical_field.data_type() => Ok(Arc::clone(aligned)),
        _ => cast_field_recursively_with_tz(
            aligned,
            Some(logical_field),
            physical_field,
            StructFieldMatchMode::CaseInsensitiveName,
            None,
        ),
    }
}

fn make_physical_arrow_field(field: &Field, mode: ColumnMappingMode) -> Field {
    let physical_name_key = ColumnMetadataKey::ColumnMappingPhysicalName.as_ref();
    let field_id_key = ColumnMetadataKey::ColumnMappingId.as_ref();
    let parquet_field_id_key = ColumnMetadataKey::ParquetFieldId.as_ref();

    let mut meta = field.metadata().clone();

    let name = match mode {
        ColumnMappingMode::None => field.name().clone(),
        ColumnMappingMode::Id | ColumnMappingMode::Name => meta
            .get(physical_name_key)
            .cloned()
            .unwrap_or_else(|| field.name().clone()),
    };

    match mode {
        ColumnMappingMode::Id => {
            if let Some(fid) = meta.get(field_id_key).cloned() {
                meta.insert(parquet_field_id_key.to_string(), fid);
            }
        }
        ColumnMappingMode::Name => {
            meta.remove(field_id_key);
            meta.remove(parquet_field_id_key);
        }
        ColumnMappingMode::None => {
            meta.remove(physical_name_key);
            meta.remove(field_id_key);
            meta.remove(parquet_field_id_key);
        }
    }

    let new_dt = if is_variant_storage_field(field) {
        field.data_type().clone()
    } else {
        make_physical_arrow_data_type(field.data_type(), mode)
    };
    Field::new(name, new_dt, field.is_nullable()).with_metadata(meta)
}

fn make_physical_arrow_data_type(dt: &ArrowDataType, mode: ColumnMappingMode) -> ArrowDataType {
    match dt {
        ArrowDataType::Struct(fields) => {
            let new_fields: Fields = fields
                .iter()
                .map(|f| Arc::new(make_physical_arrow_field(f.as_ref(), mode)))
                .collect();
            ArrowDataType::Struct(new_fields)
        }
        ArrowDataType::List(field) => {
            ArrowDataType::List(Arc::new(field.as_ref().clone().with_data_type(
                if is_variant_storage_field(field.as_ref()) {
                    field.data_type().clone()
                } else {
                    make_physical_arrow_data_type(field.data_type(), mode)
                },
            )))
        }
        ArrowDataType::LargeList(field) => {
            ArrowDataType::LargeList(Arc::new(field.as_ref().clone().with_data_type(
                if is_variant_storage_field(field.as_ref()) {
                    field.data_type().clone()
                } else {
                    make_physical_arrow_data_type(field.data_type(), mode)
                },
            )))
        }
        ArrowDataType::ListView(field) => {
            ArrowDataType::ListView(Arc::new(field.as_ref().clone().with_data_type(
                if is_variant_storage_field(field.as_ref()) {
                    field.data_type().clone()
                } else {
                    make_physical_arrow_data_type(field.data_type(), mode)
                },
            )))
        }
        ArrowDataType::LargeListView(field) => {
            ArrowDataType::LargeListView(Arc::new(field.as_ref().clone().with_data_type(
                if is_variant_storage_field(field.as_ref()) {
                    field.data_type().clone()
                } else {
                    make_physical_arrow_data_type(field.data_type(), mode)
                },
            )))
        }
        ArrowDataType::FixedSizeList(field, len) => ArrowDataType::FixedSizeList(
            Arc::new(field.as_ref().clone().with_data_type(
                if is_variant_storage_field(field.as_ref()) {
                    field.data_type().clone()
                } else {
                    make_physical_arrow_data_type(field.data_type(), mode)
                },
            )),
            *len,
        ),
        ArrowDataType::Dictionary(key, val) => ArrowDataType::Dictionary(
            key.clone(),
            Box::new(make_physical_arrow_data_type(val, mode)),
        ),
        ArrowDataType::Map(entries, sorted) => {
            let ArrowDataType::Struct(fields) = entries.data_type() else {
                return dt.clone();
            };
            let fields: Fields = fields
                .iter()
                .map(|field| {
                    let inner_dt = if is_variant_storage_field(field.as_ref()) {
                        field.data_type().clone()
                    } else {
                        make_physical_arrow_data_type(field.data_type(), mode)
                    };
                    Arc::new(field.as_ref().clone().with_data_type(inner_dt))
                })
                .collect();
            ArrowDataType::Map(
                Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(ArrowDataType::Struct(fields)),
                ),
                *sorted,
            )
        }
        other => other.clone(),
    }
}

/// Build an Arrow schema from an Arrow schema, reordering partition columns to the end
/// and optionally wrapping partition column types in a dictionary type.
pub fn arrow_schema_reorder_partitions(
    schema: &ArrowSchema,
    partition_columns: &[String],
    wrap_partitions: bool,
) -> DeltaResult<SchemaRef> {
    let mut partition_indices = Vec::with_capacity(partition_columns.len());
    let mut partition_fields = Vec::with_capacity(partition_columns.len());
    for col in partition_columns {
        let (idx, f) = find_arrow_field_ignore_case(schema.fields(), col)
            .ok_or_else(|| DeltaTableError::missing_column(col))?;
        let corrected = if wrap_partitions {
            wrap_partition_type(f.data_type())
        } else {
            f.data_type().clone()
        };
        partition_indices.push(idx);
        partition_fields.push(
            Field::new(f.name(), corrected, f.is_nullable()).with_metadata(f.metadata().clone()),
        );
    }

    let mut non_partition_fields: Vec<Field> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(idx, _)| !partition_indices.contains(idx))
        .map(|(_, f)| f.as_ref().clone())
        .collect();

    non_partition_fields.extend(partition_fields);
    Ok(Arc::new(ArrowSchema::new(non_partition_fields)))
}

fn field_from_struct_field(field: &StructField) -> Result<Field, DeltaTableError> {
    let arrow_field: Field = Field::try_from(field)?;
    Ok(arrow_field)
}

fn wrap_partition_type(data_type: &ArrowDataType) -> ArrowDataType {
    match data_type {
        ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Binary
        | ArrowDataType::LargeBinary => {
            datafusion::datasource::physical_plan::wrap_partition_type_in_dict(data_type.clone())
        }
        _ => data_type.clone(),
    }
}

fn enrich_arrow_with_parquet_field_ids(
    physical_arrow: &ArrowSchema,
    logical_kernel: &StructType,
) -> DeltaResult<ArrowSchema> {
    fn enrich_data_type(
        physical: &ArrowDataType,
        logical: &DataType,
    ) -> DeltaResult<ArrowDataType> {
        match (physical, logical) {
            (ArrowDataType::Struct(physical_fields), DataType::Struct(logical_fields)) => {
                let logical_fields = logical_fields.fields().collect::<Vec<_>>();
                if physical_fields.len() != logical_fields.len() {
                    return Err(DeltaTableError::schema(format!(
                        "physical struct field count {} differs from logical field count {}",
                        physical_fields.len(),
                        logical_fields.len()
                    )));
                }
                Ok(ArrowDataType::Struct(
                    physical_fields
                        .iter()
                        .zip(logical_fields)
                        .map(|(physical, logical)| {
                            enrich_field(physical.as_ref(), logical).map(Arc::new)
                        })
                        .collect::<DeltaResult<Fields>>()?,
                ))
            }
            (ArrowDataType::List(physical), DataType::Array(logical)) => Ok(ArrowDataType::List(
                Arc::new(physical.as_ref().clone().with_data_type(enrich_data_type(
                    physical.data_type(),
                    logical.element_type(),
                )?)),
            )),
            (ArrowDataType::LargeList(physical), DataType::Array(logical)) => Ok(
                ArrowDataType::LargeList(Arc::new(physical.as_ref().clone().with_data_type(
                    enrich_data_type(physical.data_type(), logical.element_type())?,
                ))),
            ),
            (ArrowDataType::FixedSizeList(physical, len), DataType::Array(logical)) => {
                Ok(ArrowDataType::FixedSizeList(
                    Arc::new(physical.as_ref().clone().with_data_type(enrich_data_type(
                        physical.data_type(),
                        logical.element_type(),
                    )?)),
                    *len,
                ))
            }
            (ArrowDataType::ListView(physical), DataType::Array(logical)) => Ok(
                ArrowDataType::ListView(Arc::new(physical.as_ref().clone().with_data_type(
                    if is_variant_storage_field(physical.as_ref()) {
                        physical.data_type().clone()
                    } else {
                        enrich_data_type(physical.data_type(), logical.element_type())?
                    },
                ))),
            ),
            (ArrowDataType::LargeListView(physical), DataType::Array(logical)) => Ok(
                ArrowDataType::LargeListView(Arc::new(physical.as_ref().clone().with_data_type(
                    if is_variant_storage_field(physical.as_ref()) {
                        physical.data_type().clone()
                    } else {
                        enrich_data_type(physical.data_type(), logical.element_type())?
                    },
                ))),
            ),
            (ArrowDataType::Map(physical, sorted), DataType::Map(logical)) => {
                let ArrowDataType::Struct(physical_entries) = physical.data_type() else {
                    return Err(DeltaTableError::schema(
                        "physical map entries must be a struct",
                    ));
                };
                let [key_entry, val_entry] = physical_entries.as_ref() else {
                    return Err(DeltaTableError::schema(format!(
                        "physical map must contain key/value entries, got {}",
                        physical_entries.len()
                    )));
                };
                let enrich_entry =
                    |entry: &Field, logical_type: &DataType| -> DeltaResult<Arc<Field>> {
                        let inner = if is_variant_storage_field(entry) {
                            entry.data_type().clone()
                        } else {
                            enrich_data_type(entry.data_type(), logical_type)?
                        };
                        Ok(Arc::new(entry.clone().with_data_type(inner)))
                    };
                let entries: Fields = vec![
                    enrich_entry(key_entry, logical.key_type())?,
                    enrich_entry(val_entry, logical.value_type())?,
                ]
                .into();
                Ok(ArrowDataType::Map(
                    Arc::new(
                        physical
                            .as_ref()
                            .clone()
                            .with_data_type(ArrowDataType::Struct(entries)),
                    ),
                    *sorted,
                ))
            }
            _ => Ok(physical.clone()),
        }
    }

    fn enrich_field(physical: &Field, logical: &StructField) -> DeltaResult<Field> {
        let mut metadata = physical.metadata().clone();
        if let Some(MetadataValue::Number(id)) =
            logical.get_config_value(&ColumnMetadataKey::ColumnMappingId)
        {
            metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
        }
        let inner_dt = if is_variant_storage_field(physical)
            || matches!(logical.data_type(), DataType::Variant(_))
        {
            physical.data_type().clone()
        } else {
            enrich_data_type(physical.data_type(), logical.data_type())?
        };
        Ok(Field::new(physical.name(), inner_dt, physical.is_nullable()).with_metadata(metadata))
    }

    let logical_fields = logical_kernel.fields().collect::<Vec<_>>();
    if physical_arrow.fields().len() != logical_fields.len() {
        return Err(DeltaTableError::schema(format!(
            "physical schema field count {} differs from logical field count {}",
            physical_arrow.fields().len(),
            logical_fields.len()
        )));
    }
    let new_fields = physical_arrow
        .fields()
        .iter()
        .zip(logical_fields)
        .map(|(physical, logical)| enrich_field(physical.as_ref(), logical))
        .collect::<DeltaResult<Vec<_>>>()?;

    Ok(ArrowSchema::new(new_fields))
}

#[cfg(test)]
#[expect(clippy::expect_used, clippy::panic)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Int32Array, Int64Array, NullArray, TimestampMicrosecondArray};
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::datatypes::{Fields, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatchOptions;

    use super::*;
    use crate::spec::{ArrayType, MapType};

    fn mapped_field(name: &str, physical_name: &str, id: i64, data_type: DataType) -> StructField {
        StructField::new(name, data_type, true).with_metadata([
            ("delta.columnMapping.id", MetadataValue::Number(id)),
            (
                "delta.columnMapping.physicalName",
                MetadataValue::String(physical_name.to_string()),
            ),
        ])
    }

    #[test]
    fn explicit_schema_inherits_nested_column_mapping_metadata() {
        let physical_name_key = ColumnMetadataKey::ColumnMappingPhysicalName.as_ref();
        let table_value = Arc::new(
            Field::new("value", ArrowDataType::Int64, true).with_metadata(HashMap::from([(
                physical_name_key.to_string(),
                "col-value".to_string(),
            )])),
        );
        let table_level = Arc::new(
            Field::new(
                "level",
                ArrowDataType::Struct(vec![table_value].into()),
                true,
            )
            .with_metadata(HashMap::from([(
                physical_name_key.to_string(),
                "col-level".to_string(),
            )])),
        );
        let table = ArrowSchema::new(vec![
            Field::new(
                "payload",
                ArrowDataType::Struct(vec![table_level].into()),
                true,
            )
            .with_metadata(HashMap::from([(
                physical_name_key.to_string(),
                "col-payload".to_string(),
            )])),
        ]);
        let requested = ArrowSchema::new(vec![Field::new(
            "payload",
            ArrowDataType::Struct(
                vec![Arc::new(Field::new(
                    "level",
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int64, true))].into(),
                    ),
                    true,
                ))]
                .into(),
            ),
            true,
        )]);

        let attached = attach_column_mapping_metadata(&requested, &table);
        let payload = attached.field_with_name("payload").expect("payload");
        assert_eq!(
            payload
                .metadata()
                .get(physical_name_key)
                .map(String::as_str),
            Some("col-payload")
        );
        let ArrowDataType::Struct(payload_fields) = payload.data_type() else {
            panic!("payload must be struct");
        };
        let level = payload_fields.first().expect("level");
        assert_eq!(
            level.metadata().get(physical_name_key).map(String::as_str),
            Some("col-level")
        );
        let ArrowDataType::Struct(level_fields) = level.data_type() else {
            panic!("level must be struct");
        };
        assert_eq!(
            level_fields[0]
                .metadata()
                .get(physical_name_key)
                .map(String::as_str),
            Some("col-value")
        );
    }

    #[test]
    fn physical_name_schema_enriches_nested_field_ids() {
        let nested = StructType::try_new(vec![mapped_field("rate", "col-rate", 2, DataType::LONG)])
            .expect("nested schema");
        let logical = StructType::try_new(vec![mapped_field(
            "details",
            "col-details",
            1,
            DataType::Struct(Box::new(nested)),
        )])
        .expect("logical schema");

        let physical =
            get_physical_arrow_schema(&logical, ColumnMappingMode::Name).expect("physical schema");
        let details = physical
            .field_with_name("col-details")
            .expect("physical details field");
        let ArrowDataType::Struct(children) = details.data_type() else {
            panic!("details must be a struct");
        };
        let rate = children.first().expect("nested rate field");

        assert_eq!(rate.name(), "col-rate");
        assert_eq!(
            rate.metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("2")
        );
    }

    #[test]
    fn physical_schema_recurses_through_arrays_and_maps() {
        let event =
            StructType::try_new(vec![mapped_field("code", "col-code", 2, DataType::STRING)])
                .expect("event schema");
        let amount = StructType::try_new(vec![mapped_field(
            "amount",
            "col-amount",
            4,
            DataType::LONG,
        )])
        .expect("amount schema");
        let logical = StructType::try_new(vec![
            mapped_field(
                "events",
                "col-events",
                1,
                DataType::Array(Box::new(ArrayType::new(
                    DataType::Struct(Box::new(event)),
                    true,
                ))),
            ),
            mapped_field(
                "lookup",
                "col-lookup",
                3,
                DataType::Map(Box::new(MapType::new(
                    DataType::STRING,
                    DataType::Struct(Box::new(amount)),
                    true,
                ))),
            ),
        ])
        .expect("logical schema");

        let physical =
            get_physical_arrow_schema(&logical, ColumnMappingMode::Name).expect("physical schema");
        let events = physical
            .field_with_name("col-events")
            .expect("events field");
        assert_eq!(
            events.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&"1".to_string())
        );
        let ArrowDataType::List(element) = events.data_type() else {
            panic!("events must be a list");
        };
        let ArrowDataType::Struct(event_fields) = element.data_type() else {
            panic!("events element must be a struct");
        };
        let code = event_fields.first().expect("code field");
        assert_eq!(code.name(), "col-code");
        assert_eq!(
            code.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&"2".to_string())
        );

        let lookup = physical
            .field_with_name("col-lookup")
            .expect("lookup field");
        let ArrowDataType::Map(entries, _) = lookup.data_type() else {
            panic!("lookup must be a map");
        };
        let ArrowDataType::Struct(entries) = entries.data_type() else {
            panic!("map entries must be a struct");
        };
        let value = entries
            .iter()
            .find(|field| field.name() == "value")
            .expect("map value");
        let ArrowDataType::Struct(value_fields) = value.data_type() else {
            panic!("map value must be a struct");
        };
        let amount = value_fields.first().expect("amount field");
        assert_eq!(amount.name(), "col-amount");
        assert_eq!(
            amount.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&"4".to_string())
        );
    }

    #[test]
    fn restore_missing_nullable_column_as_nulls() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(ArrowSchema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(2)),
        )
        .expect("batch");
        let target = Arc::new(ArrowSchema::new(vec![Field::new(
            "optional",
            ArrowDataType::Int64,
            true,
        )]));

        let restored = restore_logical_record_batch(&batch, &target, ColumnMappingMode::Name)
            .expect("restore");

        assert_eq!(restored.column(0).null_count(), 2);
    }

    #[test]
    fn restore_missing_required_column_fails() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(ArrowSchema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .expect("batch");
        let target = Arc::new(ArrowSchema::new(vec![Field::new(
            "required",
            ArrowDataType::Int64,
            false,
        )]));

        let error = restore_logical_record_batch(&batch, &target, ColumnMappingMode::Name)
            .expect_err("missing required column must fail");

        assert!(
            error
                .to_string()
                .contains("missing required column 'required'")
        );
    }

    #[test]
    fn parquet_field_id_enrichment_rejects_field_count_mismatch() {
        let physical = ArrowSchema::new(vec![Field::new("physical", ArrowDataType::Int64, true)]);
        let logical = StructType::try_new([
            StructField::new("first", DataType::LONG, true),
            StructField::new("second", DataType::LONG, true),
        ])
        .expect("logical schema");

        let error = enrich_arrow_with_parquet_field_ids(&physical, &logical)
            .expect_err("field count mismatch must fail");

        assert!(error.to_string().contains("field count"));
    }

    #[test]
    fn physical_adaptation_rejects_required_child_null_under_valid_parent() {
        let logical_child = Arc::new(Field::new("child", ArrowDataType::Int64, true));
        let physical_child = Arc::new(Field::new("col-child", ArrowDataType::Int64, false));
        let source = Arc::new(StructArray::new(
            vec![Arc::clone(&logical_child)].into(),
            vec![Arc::new(Int64Array::from(vec![None]))],
            None,
        )) as ArrayRef;
        let logical = Field::new(
            "parent",
            ArrowDataType::Struct(vec![logical_child].into()),
            true,
        );
        let physical = Field::new(
            "col-parent",
            ArrowDataType::Struct(vec![physical_child].into()),
            true,
        );

        let error = adapt_array_to_physical_field(&source, &logical, &physical)
            .expect_err("required child null must fail");

        assert!(
            error
                .to_string()
                .contains("required field 'child' contains null")
        );
    }

    #[test]
    fn physical_adaptation_rejects_all_null_required_field() {
        let source = Arc::new(NullArray::new(1)) as ArrayRef;
        let logical = Field::new("required", ArrowDataType::Int64, true);
        let physical = Field::new("col-required", ArrowDataType::Int64, false);

        let error = adapt_array_to_physical_field(&source, &logical, &physical)
            .expect_err("required field must reject nulls");

        assert!(
            error
                .to_string()
                .contains("required field 'required' contains null")
        );
    }

    #[test]
    fn physical_adaptation_allows_required_child_under_null_parent() {
        let logical_child = Arc::new(Field::new("child", ArrowDataType::Int64, true));
        let physical_child = Arc::new(Field::new("col-child", ArrowDataType::Int64, false));
        let source = Arc::new(StructArray::new(
            vec![Arc::clone(&logical_child)].into(),
            vec![Arc::new(Int64Array::from(vec![None]))],
            Some(NullBuffer::from(vec![false])),
        )) as ArrayRef;
        let logical = Field::new(
            "parent",
            ArrowDataType::Struct(vec![logical_child].into()),
            true,
        );
        let physical = Field::new(
            "col-parent",
            ArrowDataType::Struct(vec![physical_child].into()),
            true,
        );

        let adapted =
            adapt_array_to_physical_field(&source, &logical, &physical).expect("adaptation");

        assert_eq!(adapted.null_count(), 1);
    }

    #[test]
    fn restore_logical_record_batch_handles_nullable_physical_to_not_null_target() -> Result<()> {
        let source_struct_fields: Fields = vec![
            Field::new(
                "y",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("z", ArrowDataType::Int32, true),
        ]
        .into();
        let target_struct_fields: Fields = vec![
            Field::new(
                "y",
                ArrowDataType::Timestamp(
                    TimeUnit::Microsecond,
                    Some(Arc::from("America/New_York")),
                ),
                false,
            ),
            Field::new("z", ArrowDataType::Int64, false),
        ]
        .into();

        let source_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new(
                "c",
                ArrowDataType::Struct(source_struct_fields.clone()),
                true,
            ),
        ]));
        let target_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("c", ArrowDataType::Struct(target_struct_fields), false),
        ]));

        let clean_batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
                Arc::new(StructArray::try_new(
                    source_struct_fields.clone(),
                    vec![
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![Some(1_000), Some(2_000)])
                                .with_timezone("UTC"),
                        ),
                        Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
                    ],
                    None,
                )?),
            ],
        )?;
        let restored =
            restore_logical_record_batch(&clean_batch, &target_schema, ColumnMappingMode::None)?;
        assert_eq!(restored.schema(), target_schema);

        let dirty_batch = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None])),
                Arc::new(StructArray::try_new(
                    source_struct_fields,
                    vec![
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![Some(1_000), Some(2_000)])
                                .with_timezone("UTC"),
                        ),
                        Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
                    ],
                    None,
                )?),
            ],
        )?;
        assert!(
            restore_logical_record_batch(&dirty_batch, &target_schema, ColumnMappingMode::None)
                .is_err()
        );
        Ok(())
    }
}
