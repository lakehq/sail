// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, StringArray, StructArray, UInt32Array, new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field, FieldRef, Fields, Schema as ArrowSchema,
    SchemaRef as ArrowSchemaRef,
};
use datafusion::arrow::json::LineDelimitedWriter;
use datafusion::arrow::record_batch::RecordBatch;

use crate::datasource::pruning::{arrow_type_contains_binary, is_binary_arrow_type};
use crate::schema::effective_column_mapping_mode;
use crate::snapshot::materialize::parse_partition_values_array;
use crate::spec::fields::{
    FIELD_NAME_PARTITION_VALUES_PARSED, FIELD_NAME_STATS_PARSED, STATS_FIELD_MAX_VALUES,
    STATS_FIELD_MIN_VALUES,
};
use crate::spec::{
    ColumnMappingMode, DeltaError as DeltaTableError, DeltaResult, DomainMetadata, Metadata,
    Protocol, StructField, StructType, TableProperties, add_struct_type, parse_stats_json_array,
    remove_struct_type, stats_schema,
};

pub(crate) struct AddAugmentationConfig {
    write_stats_as_struct: bool,
    write_stats_as_json: bool,
    stats_parsed_schema: Option<ArrowSchemaRef>,
    partition_values_parsed_schema: Option<StructType>,
    column_mapping_mode: ColumnMappingMode,
}

impl AddAugmentationConfig {
    pub(crate) fn from_table_state(
        protocol: &Protocol,
        metadata: &Metadata,
        domain_metadata: &HashMap<String, DomainMetadata>,
    ) -> DeltaResult<Self> {
        let properties = TableProperties::from(metadata.configuration().iter());
        let write_stats_as_struct = properties.checkpoint_write_stats_as_struct.unwrap_or(true);
        let write_stats_as_json = properties.checkpoint_write_stats_as_json.unwrap_or(true);
        let explicit_column_mapping_mode = properties
            .column_mapping_mode
            .unwrap_or(ColumnMappingMode::None);

        let (stats_parsed_schema, partition_values_parsed_schema, column_mapping_mode) =
            if write_stats_as_struct {
                let table_schema = metadata.parse_schema()?;
                let column_mapping_mode =
                    effective_column_mapping_mode(&table_schema, explicit_column_mapping_mode);
                let clustering_columns =
                    crate::transaction::clustering::clustering_columns(protocol, domain_metadata)?;
                let partition_cols = metadata.partition_columns();

                let non_partition_fields: Vec<StructField> = table_schema
                    .fields()
                    .filter(|field| !partition_cols.contains(&field.name().to_string()))
                    .cloned()
                    .collect();
                let non_partition_schema = StructType::try_new(non_partition_fields)?;
                let stats_struct = stats_schema(
                    &non_partition_schema,
                    &properties,
                    column_mapping_mode,
                    &clustering_columns,
                )?
                .make_physical(column_mapping_mode);
                let stats_arrow = Arc::new(ArrowSchema::try_from(&stats_struct)?);

                let partition_schema = if partition_cols.is_empty() {
                    None
                } else {
                    let partition_fields: Vec<StructField> = partition_cols
                        .iter()
                        .map(|col| {
                            table_schema
                                .fields()
                                .find(|field| field.name() == col)
                                .cloned()
                                .ok_or_else(|| DeltaTableError::missing_column(col))
                        })
                        .collect::<DeltaResult<Vec<_>>>()?;
                    Some(StructType::try_new(partition_fields)?)
                };

                (Some(stats_arrow), partition_schema, column_mapping_mode)
            } else {
                (None, None, explicit_column_mapping_mode)
            };

        Ok(Self {
            write_stats_as_struct,
            write_stats_as_json,
            stats_parsed_schema,
            partition_values_parsed_schema,
            column_mapping_mode,
        })
    }

    pub(crate) fn is_noop(&self) -> bool {
        !self.write_stats_as_struct && self.write_stats_as_json
    }

    pub(crate) fn augment_add(&self, batch: RecordBatch) -> DeltaResult<RecordBatch> {
        if self.is_noop() {
            return Ok(batch);
        }
        let schema = batch.schema();
        let (add_idx, add_field) = match schema.column_with_name("add") {
            Some(value) => value,
            None => return Ok(batch),
        };
        let add_struct = batch
            .column(add_idx)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| DeltaTableError::schema("expected add to be a struct column"))?;

        let mut add_fields: Vec<FieldRef> = add_struct.fields().iter().cloned().collect();
        let mut add_cols: Vec<ArrayRef> = add_struct.columns().to_vec();
        let nulls = add_struct.nulls().cloned();

        let stats_idx = add_fields.iter().position(|field| field.name() == "stats");
        if self.write_stats_as_struct {
            let stats_idx =
                stats_idx.ok_or_else(|| DeltaTableError::schema("add.stats field missing"))?;
            let stats_json = add_cols[stats_idx]
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DeltaTableError::schema("add.stats must be Utf8"))?;
            let stats_parsed_schema = self.stats_parsed_schema.as_ref().ok_or_else(|| {
                DeltaTableError::schema(
                    "stats_parsed_schema must be present when writeStatsAsStruct is true",
                )
            })?;
            let stats_parsed = parse_stats_json_array(stats_json, stats_parsed_schema)?;
            add_fields.push(Arc::new(Field::new(
                FIELD_NAME_STATS_PARSED,
                stats_parsed.data_type().clone(),
                true,
            )));
            add_cols.push(Arc::new(stats_parsed));
        }

        if let Some(partition_schema) = &self.partition_values_parsed_schema {
            let pv_idx = add_fields
                .iter()
                .position(|field| field.name() == "partitionValues")
                .ok_or_else(|| DeltaTableError::schema("add.partitionValues field missing"))?;
            let pv_field = add_fields[pv_idx].clone();
            let pv_col = add_cols[pv_idx].clone();
            let inner_batch = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![Arc::new(Field::new(
                    "partitionValues",
                    pv_field.data_type().clone(),
                    pv_field.is_nullable(),
                ))])),
                vec![pv_col],
            )?;
            let partition_values_parsed = parse_partition_values_array(
                &inner_batch,
                partition_schema,
                "partitionValues",
                self.column_mapping_mode,
            )?;
            add_fields.push(Arc::new(Field::new(
                FIELD_NAME_PARTITION_VALUES_PARSED,
                partition_values_parsed.data_type().clone(),
                true,
            )));
            add_cols.push(Arc::new(partition_values_parsed));
        }

        if !self.write_stats_as_json
            && let Some(stats_idx) = stats_idx
        {
            add_fields.remove(stats_idx);
            add_cols.remove(stats_idx);
        }

        let new_add = StructArray::try_new(Fields::from(add_fields), add_cols, nulls)?;
        replace_struct_column(batch, add_idx, add_field, "add", new_add)
    }
}

pub(crate) fn normalize_checkpoint_batch_for_decode(
    batch: &RecordBatch,
) -> DeltaResult<RecordBatch> {
    let batch = normalize_checkpoint_action_for_decode(batch.clone(), "add", add_field_refs()?)?;
    normalize_checkpoint_action_for_decode(batch, "remove", remove_field_refs()?)
}

fn normalize_checkpoint_action_for_decode(
    batch: RecordBatch,
    action_name: &str,
    expected_fields: Vec<FieldRef>,
) -> DeltaResult<RecordBatch> {
    let schema = batch.schema();
    let (action_idx, action_field) = match schema.column_with_name(action_name) {
        Some(value) => value,
        None => return Ok(batch),
    };
    let action_struct = batch
        .column(action_idx)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            DeltaTableError::schema(format!("expected {action_name} to be a struct column"))
        })?;

    if !checkpoint_action_needs_normalization(action_struct, &expected_fields) {
        return Ok(batch);
    }

    let existing: HashMap<&str, ArrayRef> = action_struct
        .fields()
        .iter()
        .zip(action_struct.columns())
        .map(|(field, column)| (field.name().as_str(), Arc::clone(column)))
        .collect();
    let stats_parsed_col = (action_name == "add")
        .then(|| existing.get(FIELD_NAME_STATS_PARSED))
        .flatten();
    let mut action_cols = Vec::with_capacity(expected_fields.len());
    for field in &expected_fields {
        if let Some(column) = existing.get(field.name().as_str()) {
            let normalized =
                normalize_checkpoint_field_for_decode(field, column, action_struct.len())?;
            if field.name() == "stats"
                && normalized.null_count() > 0
                && let Some(stats_parsed) = stats_parsed_col
            {
                action_cols.push(coalesce_stats_json_from_stats_parsed(
                    &normalized,
                    stats_parsed,
                )?);
            } else {
                action_cols.push(normalized);
            }
        } else if field.name() == "stats" {
            let stats_col = match stats_parsed_col {
                Some(stats_parsed) => {
                    let stats_parsed = stats_parsed
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or_else(|| {
                            DeltaTableError::schema("add.stats_parsed must be a struct")
                        })?;
                    stats_parsed_to_json_array(stats_parsed)?
                }
                None => new_null_array(field.data_type(), action_struct.len()),
            };
            action_cols.push(stats_col);
        } else {
            action_cols.push(new_null_array(field.data_type(), action_struct.len()));
        }
    }

    let new_action = StructArray::try_new(
        Fields::from(expected_fields),
        action_cols,
        action_struct.nulls().cloned(),
    )?;
    replace_struct_column(batch, action_idx, action_field, action_name, new_action)
}

fn checkpoint_action_needs_normalization(
    action_struct: &StructArray,
    expected_fields: &[FieldRef],
) -> bool {
    let fields = action_struct.fields();
    if fields.len() != expected_fields.len() {
        return true;
    }
    fields
        .iter()
        .zip(expected_fields)
        .any(|(actual, expected)| {
            actual.name() != expected.name()
                || actual.data_type() != expected.data_type()
                || actual.is_nullable() != expected.is_nullable()
        })
}

fn normalize_checkpoint_field_for_decode(
    expected_field: &Field,
    column: &ArrayRef,
    len: usize,
) -> DeltaResult<ArrayRef> {
    let column = if expected_field.name() == "deletionVector" {
        normalize_deletion_vector_for_decode(expected_field, column, len)
    } else {
        Ok(Arc::clone(column))
    }?;
    if column.data_type() == expected_field.data_type() {
        Ok(column)
    } else {
        Ok(cast(column.as_ref(), expected_field.data_type())?)
    }
}

fn normalize_deletion_vector_for_decode(
    expected_field: &Field,
    column: &ArrayRef,
    len: usize,
) -> DeltaResult<ArrayRef> {
    let ArrowDataType::Struct(expected_fields) = expected_field.data_type() else {
        return Err(DeltaTableError::schema(
            "expected deletionVector schema to be a struct",
        ));
    };
    if matches!(column.data_type(), ArrowDataType::Null) {
        return Ok(new_null_array(expected_field.data_type(), len));
    }
    let deletion_vector = column
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| DeltaTableError::schema("deletionVector must be a struct"))?;

    let existing: HashMap<&str, ArrayRef> = deletion_vector
        .fields()
        .iter()
        .zip(deletion_vector.columns())
        .map(|(field, column)| (field.name().as_str(), Arc::clone(column)))
        .collect();

    let mut columns = Vec::with_capacity(expected_fields.len());
    for field in expected_fields {
        let column = existing
            .get(field.name().as_str())
            .cloned()
            .unwrap_or_else(|| new_null_array(field.data_type(), len));
        if column.data_type() == field.data_type() {
            columns.push(column);
        } else {
            columns.push(cast(column.as_ref(), field.data_type())?);
        }
    }

    Ok(Arc::new(StructArray::try_new(
        expected_fields.clone(),
        columns,
        deletion_vector.nulls().cloned(),
    )?))
}

pub(crate) fn coalesce_stats_json_from_stats_parsed(
    stats_json: &ArrayRef,
    stats_parsed: &ArrayRef,
) -> DeltaResult<ArrayRef> {
    if stats_json.len() != stats_parsed.len() {
        return Err(DeltaTableError::generic(format!(
            "stats_json length ({}) does not match stats_parsed length ({})",
            stats_json.len(),
            stats_parsed.len()
        )));
    }
    if stats_json.null_count() == 0 || stats_parsed.null_count() == stats_parsed.len() {
        return Ok(Arc::clone(stats_json));
    }
    let stats_json_utf8 = cast(stats_json.as_ref(), &ArrowDataType::Utf8)?;
    let stats_json_arr = stats_json_utf8
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DeltaTableError::schema("add.stats must be Utf8"))?;
    let stats_parsed_struct = stats_parsed
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| DeltaTableError::schema("add.stats_parsed must be a struct"))?;

    let merged: ArrayRef = if stats_json_arr.null_count() == stats_json_arr.len() {
        stats_parsed_to_json_array(stats_parsed_struct)?
    } else {
        let mut missing_indices = Vec::new();
        for row in 0..stats_json_arr.len() {
            if stats_json_arr.is_null(row) && !stats_parsed_struct.is_null(row) {
                let idx = u32::try_from(row)
                    .map_err(|_| DeltaTableError::generic("stats batch row index overflows u32"))?;
                missing_indices.push(idx);
            }
        }
        if missing_indices.is_empty() {
            return Ok(Arc::clone(stats_json));
        }

        let index_array = UInt32Array::from(missing_indices);
        let subset = take(stats_parsed.as_ref(), &index_array, None)?;
        let subset_struct = subset
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| DeltaTableError::schema("add.stats_parsed subset must be a struct"))?;
        let encoded_subset = stats_parsed_to_json_array(subset_struct)?;
        let encoded_arr = encoded_subset
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DeltaTableError::schema("encoded stats_parsed subset must be Utf8"))?;

        let mut values = Vec::with_capacity(stats_json_arr.len());
        let mut encoded_iter = encoded_arr.iter();
        for row in 0..stats_json_arr.len() {
            if !stats_json_arr.is_null(row) {
                values.push(Some(stats_json_arr.value(row)));
            } else if !stats_parsed_struct.is_null(row) {
                values.push(encoded_iter.next().flatten());
            } else {
                values.push(None);
            }
        }
        Arc::new(StringArray::from(values))
    };

    if merged.data_type() == stats_json.data_type() {
        Ok(merged)
    } else {
        Ok(cast(merged.as_ref(), stats_json.data_type())?)
    }
}

fn strip_binary_field(
    field: &FieldRef,
    column: &ArrayRef,
    parent_nulls: Option<&NullBuffer>,
) -> DeltaResult<Option<(FieldRef, ArrayRef)>> {
    if is_binary_arrow_type(field.data_type()) || is_binary_arrow_type(column.data_type()) {
        return Ok(None);
    }
    if let Some(child_struct) = column.as_any().downcast_ref::<StructArray>() {
        if !arrow_type_contains_binary(child_struct.data_type()) {
            return Ok(Some((Arc::clone(field), Arc::clone(column))));
        }
        let Some(stripped) = strip_binary_fields_from_struct(child_struct, parent_nulls)? else {
            return Ok(None);
        };
        let mut rebuilt_field = field
            .as_ref()
            .clone()
            .with_data_type(stripped.data_type().clone());
        if stripped.null_count() > 0 {
            rebuilt_field = rebuilt_field.with_nullable(true);
        }
        return Ok(Some((Arc::new(rebuilt_field), Arc::new(stripped))));
    }
    Ok(Some((Arc::clone(field), Arc::clone(column))))
}

fn strip_binary_fields_from_struct(
    struct_array: &StructArray,
    parent_nulls: Option<&NullBuffer>,
) -> DeltaResult<Option<StructArray>> {
    let effective_nulls = NullBuffer::union(parent_nulls, struct_array.nulls());
    let mut out_fields: Vec<FieldRef> = Vec::with_capacity(struct_array.fields().len());
    let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(struct_array.columns().len());

    for (field, column) in struct_array.fields().iter().zip(struct_array.columns()) {
        if let Some((out_field, out_col)) =
            strip_binary_field(field, column, effective_nulls.as_ref())?
        {
            out_fields.push(out_field);
            out_cols.push(out_col);
        }
    }

    if out_fields.is_empty() {
        return Ok(None);
    }

    Ok(Some(StructArray::try_new(
        Fields::from(out_fields),
        out_cols,
        effective_nulls,
    )?))
}

fn strip_binary_bounds_for_json(
    stats_parsed: &StructArray,
) -> DeltaResult<(Vec<FieldRef>, Vec<ArrayRef>)> {
    let mut out_fields = Vec::with_capacity(stats_parsed.fields().len());
    let mut out_cols = Vec::with_capacity(stats_parsed.columns().len());

    for (field, column) in stats_parsed.fields().iter().zip(stats_parsed.columns()) {
        let is_min_or_max = matches!(
            field.name().as_str(),
            STATS_FIELD_MIN_VALUES | STATS_FIELD_MAX_VALUES
        );
        if !is_min_or_max {
            out_fields.push(Arc::clone(field));
            out_cols.push(Arc::clone(column));
            continue;
        }
        if let Some((out_field, out_col)) = strip_binary_field(field, column, stats_parsed.nulls())?
        {
            out_fields.push(out_field);
            out_cols.push(out_col);
        }
    }

    Ok((out_fields, out_cols))
}

fn stats_parsed_to_json_array(stats_parsed: &StructArray) -> DeltaResult<ArrayRef> {
    let (fields, columns) = strip_binary_bounds_for_json(stats_parsed)?;
    if fields.is_empty() {
        return Ok(Arc::new(StringArray::from(
            (0..stats_parsed.len())
                .map(|row| (!stats_parsed.is_null(row)).then(|| "{}".to_string()))
                .collect::<Vec<_>>(),
        )));
    }
    let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns)?;
    let mut buffer = Vec::new();
    {
        let mut writer = LineDelimitedWriter::new(&mut buffer);
        writer.write(&batch).map_err(DeltaTableError::generic_err)?;
        writer.finish().map_err(DeltaTableError::generic_err)?;
    }
    let text = String::from_utf8(buffer).map_err(DeltaTableError::generic_err)?;
    let mut lines = text.lines();
    let mut values = Vec::with_capacity(stats_parsed.len());
    for row in 0..stats_parsed.len() {
        let line = lines.next().ok_or_else(|| {
            DeltaTableError::generic("stats JSON writer produced fewer rows than expected")
        })?;
        if stats_parsed.is_null(row) {
            values.push(None);
        } else {
            values.push(Some(line.to_string()));
        }
    }
    if lines.next().is_some() {
        return Err(DeltaTableError::generic(
            "stats JSON writer produced more rows than expected",
        ));
    }
    Ok(Arc::new(StringArray::from(values)))
}

fn add_field_refs() -> DeltaResult<Vec<FieldRef>> {
    struct_field_refs(add_struct_type(), "add")
}

fn remove_field_refs() -> DeltaResult<Vec<FieldRef>> {
    struct_field_refs(remove_struct_type(), "remove")
}

fn struct_field_refs(schema: StructType, action_name: &str) -> DeltaResult<Vec<FieldRef>> {
    schema
        .fields()
        .map(|field| {
            Field::try_from(field)
                .map(|field| Arc::new(field) as FieldRef)
                .map_err(|err| {
                    DeltaTableError::schema(format!(
                        "{action_name} schema should convert to Arrow for checkpoint decode: {err}"
                    ))
                })
        })
        .collect()
}

fn replace_struct_column(
    batch: RecordBatch,
    column_idx: usize,
    original_field: &Field,
    column_name: &str,
    new_struct: StructArray,
) -> DeltaResult<RecordBatch> {
    let schema = batch.schema();
    let mut out_fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    out_fields[column_idx] = Arc::new(Field::new(
        column_name,
        new_struct.data_type().clone(),
        original_field.is_nullable(),
    ));
    let mut out_cols = batch.columns().to_vec();
    out_cols[column_idx] = Arc::new(new_struct);
    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(out_fields)),
        out_cols,
    )?)
}
