// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, new_empty_array};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};

use super::files::{
    ReadableField, data_file_fields, data_file_struct_array, readable_fields,
    readable_metrics_scalar, readable_metrics_type, unified_partition_type,
};
use crate::spec::{ManifestEntry, ManifestStatus, StructType, TableMetadata};

pub(crate) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let partition_type = unified_partition_type(metadata, false)?;
    let readable = readable_fields(metadata)?;
    let file_fields: Fields = data_file_fields(&partition_type)?.into();
    Ok(Arc::new(ArrowSchema::new(vec![
        Field::new("status", DataType::Int32, false),
        Field::new("snapshot_id", DataType::Int64, true),
        Field::new("sequence_number", DataType::Int64, true),
        Field::new("file_sequence_number", DataType::Int64, true),
        Field::new("data_file", DataType::Struct(file_fields), false),
        Field::new("readable_metrics", readable_metrics_type(&readable)?, true),
    ])))
}

pub(crate) struct EntriesProjection<'a> {
    metadata: &'a TableMetadata,
    schema: SchemaRef,
    partition_type: StructType,
    data_file_fields: Fields,
    readable_fields: Vec<ReadableField>,
}

impl<'a> EntriesProjection<'a> {
    pub(crate) fn try_new(metadata: &'a TableMetadata, projection: &[usize]) -> Result<Self> {
        let full_schema = schema(metadata)?;
        let projected_schema = Arc::new(full_schema.project(projection)?);
        let partition_type = unified_partition_type(metadata, false)?;
        let data_file_fields = if projected_schema
            .fields()
            .iter()
            .any(|field| field.name() == "data_file")
        {
            data_file_fields(&partition_type)?.into()
        } else {
            Fields::empty()
        };
        let readable_fields = if projected_schema
            .fields()
            .iter()
            .any(|field| field.name() == "readable_metrics")
        {
            readable_fields(metadata)?
        } else {
            vec![]
        };
        Ok(Self {
            metadata,
            schema: projected_schema,
            partition_type,
            data_file_fields,
            readable_fields,
        })
    }

    pub(crate) fn batch(&self, entries: &[ManifestEntry]) -> Result<RecordBatch> {
        if entries.is_empty() {
            let columns = self
                .schema
                .fields()
                .iter()
                .map(|field| new_empty_array(field.data_type()))
                .collect();
            return RecordBatch::try_new(self.schema.clone(), columns).map_err(Into::into);
        }

        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let array: ArrayRef = match field.name().as_str() {
                "status" => Arc::new(Int32Array::from_iter_values(entries.iter().map(|entry| {
                    match entry.status {
                        ManifestStatus::Existing => 0,
                        ManifestStatus::Added => 1,
                        ManifestStatus::Deleted => 2,
                    }
                }))),
                "snapshot_id" => Arc::new(Int64Array::from_iter(
                    entries.iter().map(|entry| entry.snapshot_id),
                )),
                "sequence_number" => Arc::new(Int64Array::from_iter(
                    entries.iter().map(|entry| entry.sequence_number),
                )),
                "file_sequence_number" => Arc::new(Int64Array::from_iter(
                    entries.iter().map(|entry| entry.file_sequence_number),
                )),
                "data_file" => {
                    let files = entries
                        .iter()
                        .map(|entry| &entry.data_file)
                        .collect::<Vec<_>>();
                    data_file_struct_array(
                        self.metadata,
                        &files,
                        &self.partition_type,
                        &self.data_file_fields,
                    )?
                }
                "readable_metrics" => {
                    let scalars = entries
                        .iter()
                        .map(|entry| {
                            readable_metrics_scalar(&entry.data_file, &self.readable_fields)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    ScalarValue::iter_to_array(scalars)?
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unknown Iceberg entries metadata column: {other}"
                    )));
                }
            };
            columns.push(array);
        }

        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &datafusion::arrow::array::RecordBatchOptions::new()
                .with_row_count(Some(entries.len())),
        )
        .map_err(Into::into)
    }
}
