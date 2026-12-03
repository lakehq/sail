// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::MetadataVersion;
use datafusion::arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use datafusion::physical_plan::metrics::Time;
use datafusion_common::{Result, not_impl_err};
use object_store::path::Path;
use sail_common_datafusion::data_type::{contains_dictionary, without_dictionaries};

use crate::listing::partition_write::has_valid_array_layout;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::partition::check_partition_column;
use crate::listing::writer::stream::{ByteStreamSink, SharedByteBuffer};
use crate::listing::writer::task::{FileWriteMetrics, TaskFactoryBuilder};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter, coerce_batch_to_schema};

pub(crate) fn check_arrow_columns(
    schema: &SchemaRef,
    partition_columns: &[String],
) -> Result<SchemaRef> {
    let mut file_fields = Vec::new();
    for field in schema.fields() {
        if partition_columns.contains(field.name()) {
            check_partition_column(field, "Arrow")?;
        } else {
            if !has_valid_array_layout(field.data_type()) {
                return not_impl_err!(
                    "Arrow write does not support the data type {} of column {}",
                    field.data_type(),
                    field.name()
                );
            }
            file_fields.push(arrow_ipc_field(field));
        }
    }
    let normalized = Arc::new(Schema::new_with_metadata(
        file_fields,
        schema.metadata().clone(),
    ));
    let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)?;
    let _ = FileWriter::try_new_with_options(Vec::new(), &normalized, options)?;
    Ok(normalized)
}

fn arrow_ipc_field(field: &Field) -> Field {
    let data_type = field.data_type();
    if contains_dictionary(data_type) {
        let plain = without_dictionaries(data_type);
        if can_cast_types(data_type, &plain) {
            let nullable = if matches!(plain, DataType::RunEndEncoded(_, _)) {
                false
            } else {
                field.is_nullable()
            };
            return field.clone().with_data_type(plain).with_nullable(nullable);
        }
    }
    field.clone()
}

pub(crate) struct ArrowFileWriter {
    sink: ByteStreamSink,
    writer: FileWriter<SharedByteBuffer>,
    schema: SchemaRef,
    rows: u64,
    elapsed_compute: Time,
}

impl FormatFileWriter for ArrowFileWriter {
    fn rows(&self) -> u64 {
        self.rows
    }

    fn memory_size(&self) -> usize {
        self.sink.memory_size()
    }

    async fn write(&mut self, batch: &RecordBatch) -> Result<bool> {
        {
            let _timer = self.elapsed_compute.timer();
            let coerced = coerce_batch_to_schema(batch, &self.schema)?;
            self.writer.write(&coerced)?;
        }
        self.rows += batch.num_rows() as u64;
        self.sink.flush_chunk_if_ready().await
    }

    async fn reaches_size(&mut self, limit: u64) -> Result<bool> {
        Ok(self.sink.reaches_size(limit))
    }

    async fn flush(&mut self) -> Result<()> {
        self.sink.flush().await
    }

    async fn close(mut self) -> Result<StagedFile> {
        {
            let _timer = self.elapsed_compute.timer();
            self.writer.finish()?;
        }
        self.sink.close(self.rows).await
    }
}

pub(crate) struct ArrowFileFactory {
    schema: SchemaRef,
    elapsed_compute: Time,
}

impl FormatFileFactory for ArrowFileFactory {
    type Writer = ArrowFileWriter;

    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer> {
        let sink = ByteStreamSink::uncompressed(upload, location);
        let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)?;
        let writer = FileWriter::try_new_with_options(sink.staging_buf(), &self.schema, options)?;
        Ok(ArrowFileWriter {
            sink,
            writer,
            schema: Arc::clone(&self.schema),
            rows: 0,
            elapsed_compute: self.elapsed_compute.clone(),
        })
    }

    fn elapsed_compute(&self) -> &Time {
        &self.elapsed_compute
    }

    fn empty_file_schema_error(&self, partitioned: bool) -> Option<&'static str> {
        if partitioned {
            Some("Arrow write does not support data whose columns are all partition columns")
        } else {
            Some("Arrow write does not support data without columns")
        }
    }
}

pub(crate) struct ArrowTaskBuilder;

impl TaskFactoryBuilder for ArrowTaskBuilder {
    type Factory = ArrowFileFactory;

    fn format_name(&self) -> &'static str {
        "Arrow"
    }

    fn build(
        self,
        _input_schema: &SchemaRef,
        file_schema: SchemaRef,
        _skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory> {
        let schema = check_arrow_columns(&file_schema, &[])?;
        Ok(ArrowFileFactory {
            schema,
            elapsed_compute: metrics.elapsed_compute.clone(),
        })
    }
}
