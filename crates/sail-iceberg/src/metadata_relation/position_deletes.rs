// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray, new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, exec_err, not_impl_err};
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use futures::stream::{BoxStream, StreamExt};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ProjectionMask};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use sail_common_datafusion::schema_evolution::{
    StructFieldMatching, cast_array_with_schema_evolution,
};

use super::files::{partition_value, unified_partition_type};
use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::io::StoreContext;
use crate::spec::{DataFile, DataFileFormat, FormatVersion, StructType, TableMetadata, Type};

const POS_DELETE_FILE_PATH_COL: &str = "file_path";
const POS_DELETE_POS_COL: &str = "pos";
const POS_DELETE_ROW_COL: &str = "row";
const POS_DELETE_FILE_PATH_FIELD_ID_STR: &str = "2147483546";
const POS_DELETE_POS_FIELD_ID_STR: &str = "2147483545";
const POS_DELETE_ROW_FIELD_ID_STR: &str = "2147483544";

fn find_pos_delete_column(schema: &ArrowSchema, name: &str, field_id: &str) -> Option<usize> {
    schema
        .fields()
        .iter()
        .position(|field| {
            field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .is_some_and(|id| id == field_id)
        })
        .or_else(|| {
            schema
                .fields()
                .iter()
                .position(|field| field.name() == name)
        })
}

pub(crate) fn schema(metadata: &TableMetadata) -> Result<SchemaRef> {
    let current_schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    let partition_type = unified_partition_type(metadata, false)?;

    let mut fields = vec![
        Field::new(POS_DELETE_FILE_PATH_COL, DataType::Utf8, false),
        Field::new(POS_DELETE_POS_COL, DataType::Int64, false),
    ];

    if !current_schema.fields().is_empty() {
        fields.push(Field::new(
            POS_DELETE_ROW_COL,
            iceberg_type_to_arrow(&Type::Struct(current_schema.as_struct().clone()))?,
            true,
        ));
    }

    if !partition_type.fields().is_empty() {
        fields.push(Field::new(
            "partition",
            iceberg_type_to_arrow(&Type::Struct(partition_type))?,
            false,
        ));
    }

    fields.push(Field::new("spec_id", DataType::Int32, false));
    fields.push(Field::new("delete_file_path", DataType::Utf8, false));

    if metadata.format_version >= FormatVersion::V3 {
        fields.push(Field::new("content_offset", DataType::Int64, true));
        fields.push(Field::new("content_size_in_bytes", DataType::Int64, true));
    }

    Ok(Arc::new(ArrowSchema::new(fields)))
}

pub(crate) struct PositionDeletesProjection<'a> {
    metadata: &'a TableMetadata,
    schema: SchemaRef,
    partition_type: StructType,
}

impl<'a> PositionDeletesProjection<'a> {
    pub(crate) fn try_new(metadata: &'a TableMetadata, projection: &[usize]) -> Result<Self> {
        let full_schema = schema(metadata)?;
        let projected_schema = Arc::new(full_schema.project(projection)?);
        let partition_type = unified_partition_type(metadata, false)?;
        Ok(Self {
            metadata,
            schema: projected_schema,
            partition_type,
        })
    }

    pub(crate) async fn read_file<'b>(
        &'b self,
        store_ctx: &StoreContext,
        file: &'b DataFile,
        batch_size: usize,
        limit: usize,
    ) -> Result<BoxStream<'b, Result<RecordBatch>>> {
        if limit == 0 {
            return Ok(futures::stream::empty().boxed());
        }
        if file.is_deletion_vector() {
            self.read_deletion_vector_file(store_ctx, file, batch_size, limit)
                .await
        } else if file.file_format == DataFileFormat::Parquet {
            self.read_parquet_delete_file(store_ctx, file, batch_size, limit)
                .await
        } else {
            not_impl_err!(
                "Unsupported Iceberg position delete file format {:?} for '{}'",
                file.file_format,
                file.file_path
            )
        }
    }

    async fn read_deletion_vector_file<'b>(
        &'b self,
        store_ctx: &StoreContext,
        file: &'b DataFile,
        batch_size: usize,
        limit: usize,
    ) -> Result<BoxStream<'b, Result<RecordBatch>>> {
        file.validate_deletion_vector()
            .map_err(DataFusionError::Execution)?;
        let referenced_data_file = file.referenced_data_file.as_deref().ok_or_else(|| {
            exec_datafusion_err!(
                "Iceberg deletion vector '{}' is missing referenced_data_file",
                file.file_path
            )
        })?;
        let offset = file
            .content_offset
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "Iceberg deletion vector '{}' has invalid content_offset",
                    file.file_path
                )
            })?;
        let size = file
            .content_size_in_bytes
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "Iceberg deletion vector '{}' has invalid content_size_in_bytes",
                    file.file_path
                )
            })?;
        let end = offset.checked_add(size).ok_or_else(|| {
            exec_datafusion_err!(
                "Iceberg deletion vector '{}' range overflow",
                file.file_path
            )
        })?;

        let bitmap = crate::io::deletion_vector::read_deletion_vector(
            store_ctx,
            &file.file_path,
            offset..end,
            file.record_count,
        )
        .await?;

        Ok(async_stream::try_stream! {
            let mut positions = Vec::with_capacity(batch_size.min(limit));
            for pos in bitmap.iter().take(limit) {
                let pos = i64::try_from(pos).map_err(|_| {
                    exec_datafusion_err!("Iceberg deletion vector position {pos} exceeds int64")
                })?;
                positions.push(pos);
                if positions.len() >= batch_size {
                    yield self.build_dv_batch(file, referenced_data_file, &positions)?;
                    positions.clear();
                }
            }
            if !positions.is_empty() {
                yield self.build_dv_batch(file, referenced_data_file, &positions)?;
            }
        }
        .boxed())
    }

    fn build_dv_batch(
        &self,
        file: &DataFile,
        referenced_data_file: &str,
        positions: &[i64],
    ) -> Result<RecordBatch> {
        let num_rows = positions.len();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let array: ArrayRef = match field.name().as_str() {
                POS_DELETE_FILE_PATH_COL => {
                    Arc::new(StringArray::from(vec![referenced_data_file; num_rows]))
                }
                POS_DELETE_POS_COL => Arc::new(Int64Array::from(positions.to_vec())),
                POS_DELETE_ROW_COL => new_null_array(field.data_type(), num_rows),
                "partition" => {
                    let part = partition_value(self.metadata, file, &self.partition_type)?;
                    part.to_array_of_size(num_rows)?
                }
                "spec_id" => Arc::new(Int32Array::from(vec![file.partition_spec_id; num_rows])),
                "delete_file_path" => {
                    Arc::new(StringArray::from(vec![file.file_path.as_str(); num_rows]))
                }
                "content_offset" => Arc::new(Int64Array::from(vec![file.content_offset; num_rows])),
                "content_size_in_bytes" => {
                    Arc::new(Int64Array::from(vec![file.content_size_in_bytes; num_rows]))
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "Unknown Iceberg position_deletes metadata column: {other}"
                    )));
                }
            };
            columns.push(array);
        }
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )
        .map_err(Into::into)
    }

    async fn read_parquet_delete_file<'b>(
        &'b self,
        store_ctx: &StoreContext,
        file: &'b DataFile,
        batch_size: usize,
        limit: usize,
    ) -> Result<BoxStream<'b, Result<RecordBatch>>> {
        let (store, path) = store_ctx.resolve(&file.file_path)?;
        let reader =
            ObjectStoreParquetReader::new(Arc::clone(store), path, file.file_size_in_bytes, None);
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        let file_schema = builder.schema();
        let mut projected = Vec::new();
        for field in self.schema.fields() {
            let root_idx = match field.name().as_str() {
                POS_DELETE_FILE_PATH_COL => find_pos_delete_column(
                    file_schema,
                    POS_DELETE_FILE_PATH_COL,
                    POS_DELETE_FILE_PATH_FIELD_ID_STR,
                ),
                POS_DELETE_POS_COL => find_pos_delete_column(
                    file_schema,
                    POS_DELETE_POS_COL,
                    POS_DELETE_POS_FIELD_ID_STR,
                ),
                POS_DELETE_ROW_COL => find_pos_delete_column(
                    file_schema,
                    POS_DELETE_ROW_COL,
                    POS_DELETE_ROW_FIELD_ID_STR,
                ),
                _ => None,
            };
            if let Some(idx) = root_idx
                && !projected.contains(&idx)
            {
                projected.push(idx);
            }
        }
        let mask = ProjectionMask::roots(builder.parquet_schema(), projected);
        let builder = builder.with_projection(mask).with_batch_size(batch_size);
        let builder = if limit < usize::MAX {
            builder.with_limit(limit)
        } else {
            builder
        };
        let stream = builder.build()?;
        Ok(stream
            .map(move |batch| {
                let batch = batch?;
                let batch_schema = batch.schema();
                let num_rows = batch.num_rows();
                let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
                for field in self.schema.fields() {
                    let array: ArrayRef = match field.name().as_str() {
                        POS_DELETE_FILE_PATH_COL => {
                            let idx = find_pos_delete_column(
                                &batch_schema,
                                POS_DELETE_FILE_PATH_COL,
                                POS_DELETE_FILE_PATH_FIELD_ID_STR,
                            )
                            .ok_or_else(|| {
                                exec_datafusion_err!(
                                    "Position delete file '{}' is missing '{}' column",
                                    file.file_path,
                                    POS_DELETE_FILE_PATH_COL
                                )
                            })?;
                            let col = batch.column(idx);
                            if col.data_type() == field.data_type() {
                                Arc::clone(col)
                            } else {
                                cast(col, field.data_type())?
                            }
                        }
                        POS_DELETE_POS_COL => {
                            let idx = find_pos_delete_column(
                                &batch_schema,
                                POS_DELETE_POS_COL,
                                POS_DELETE_POS_FIELD_ID_STR,
                            )
                            .ok_or_else(|| {
                                exec_datafusion_err!(
                                    "Position delete file '{}' is missing '{}' column",
                                    file.file_path,
                                    POS_DELETE_POS_COL
                                )
                            })?;
                            let col = batch.column(idx);
                            if col.data_type() == field.data_type() {
                                Arc::clone(col)
                            } else {
                                cast(col, field.data_type())?
                            }
                        }
                        POS_DELETE_ROW_COL => {
                            if let Some(idx) = find_pos_delete_column(
                                &batch_schema,
                                POS_DELETE_ROW_COL,
                                POS_DELETE_ROW_FIELD_ID_STR,
                            ) {
                                cast_array_with_schema_evolution(
                                    batch.column(idx),
                                    field,
                                    &DEFAULT_CAST_OPTIONS,
                                    StructFieldMatching::FieldId,
                                )?
                            } else {
                                new_null_array(field.data_type(), num_rows)
                            }
                        }
                        "partition" => {
                            let part = partition_value(self.metadata, file, &self.partition_type)?;
                            part.to_array_of_size(num_rows)?
                        }
                        "spec_id" => {
                            Arc::new(Int32Array::from(vec![file.partition_spec_id; num_rows]))
                        }
                        "delete_file_path" => {
                            Arc::new(StringArray::from(vec![file.file_path.as_str(); num_rows]))
                        }
                        // A v3 table can still reference v2 Parquet deletes without a DV blob.
                        "content_offset" | "content_size_in_bytes" => {
                            new_null_array(field.data_type(), num_rows)
                        }
                        other => {
                            return exec_err!(
                                "Unknown Iceberg position_deletes metadata column: {other}"
                            );
                        }
                    };
                    columns.push(array);
                }
                RecordBatch::try_new_with_options(
                    self.schema.clone(),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(num_rows)),
                )
                .map_err(Into::into)
            })
            .boxed())
    }
}
