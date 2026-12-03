// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::{RecordBatch, new_empty_array};
use datafusion::arrow::datatypes::{FieldRef, SchemaRef};
use datafusion::arrow::json::LineDelimitedWriter;
use datafusion::arrow::json::writer::{EncoderOptions, make_encoder};
use datafusion::physical_plan::metrics::Time;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, not_impl_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use object_store::path::Path;

use crate::listing::partition_write::has_valid_array_layout;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::partition::check_partition_column;
use crate::listing::writer::stream::{ByteStreamSink, INITIAL_SCRATCH_BYTES, clear_scratch};
use crate::listing::writer::task::{FileWriteMetrics, TaskFactoryBuilder};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter};

pub(crate) fn check_json_columns(schema: &SchemaRef, partition_columns: &[String]) -> Result<()> {
    let options = EncoderOptions::default();
    for field in schema.fields() {
        if partition_columns.contains(field.name()) {
            check_partition_column(field, "JSON")?;
        } else {
            check_json_file_column(field, &options)?;
        }
    }
    Ok(())
}

fn check_json_file_column(field: &FieldRef, options: &EncoderOptions) -> Result<()> {
    let data_type = field.data_type();
    if !has_valid_array_layout(data_type) {
        return not_impl_err!(
            "JSON write does not support the data type {data_type} of column {}",
            field.name()
        );
    }
    let empty = new_empty_array(data_type);
    make_encoder(field, empty.as_ref(), options)?;
    Ok(())
}

pub(crate) struct JsonFileWriter {
    sink: ByteStreamSink,
    scratch: Vec<u8>,
    rows: u64,
    elapsed_compute: Time,
}

impl FormatFileWriter for JsonFileWriter {
    fn rows(&self) -> u64 {
        self.rows
    }

    fn memory_size(&self) -> usize {
        self.sink.memory_size() + self.scratch.capacity()
    }

    async fn write(&mut self, batch: &RecordBatch) -> Result<bool> {
        {
            let _timer = self.elapsed_compute.timer();
            self.scratch.clear();
            let mut writer = LineDelimitedWriter::new(&mut self.scratch);
            writer.write(batch)?;
            writer.finish()?;
        }
        let flushed = self.sink.write_bytes(&self.scratch).await?;
        clear_scratch(&mut self.scratch);
        self.rows += batch.num_rows() as u64;
        Ok(flushed)
    }

    async fn reaches_size(&mut self, limit: u64) -> Result<bool> {
        Ok(self.sink.reaches_size(limit))
    }

    async fn flush(&mut self) -> Result<()> {
        self.sink.flush().await
    }

    async fn close(self) -> Result<StagedFile> {
        self.sink.close(self.rows).await
    }
}

pub(crate) struct JsonFileFactory {
    compression: FileCompressionType,
    elapsed_compute: Time,
}

impl FormatFileFactory for JsonFileFactory {
    type Writer = JsonFileWriter;

    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer> {
        let sink = ByteStreamSink::try_new(upload, location, self.compression, None)?;
        Ok(JsonFileWriter {
            sink,
            scratch: Vec::with_capacity(INITIAL_SCRATCH_BYTES),
            rows: 0,
            elapsed_compute: self.elapsed_compute.clone(),
        })
    }

    fn elapsed_compute(&self) -> &Time {
        &self.elapsed_compute
    }

    fn empty_file_schema_error(&self, _partitioned: bool) -> Option<&'static str> {
        None
    }
}

pub(crate) struct JsonTaskBuilder {
    compression: CompressionTypeVariant,
}

impl JsonTaskBuilder {
    pub(crate) fn new(compression: CompressionTypeVariant) -> Self {
        Self { compression }
    }
}

impl TaskFactoryBuilder for JsonTaskBuilder {
    type Factory = JsonFileFactory;

    fn format_name(&self) -> &'static str {
        "JSON"
    }

    fn build(
        self,
        _input_schema: &SchemaRef,
        file_schema: SchemaRef,
        _skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory> {
        let options = EncoderOptions::default();
        for field in file_schema.fields() {
            check_json_file_column(field, &options)?;
        }
        Ok(JsonFileFactory {
            compression: FileCompressionType::from(self.compression),
            elapsed_compute: metrics.elapsed_compute.clone(),
        })
    }
}
