// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, new_empty_array};
use datafusion::arrow::csv::WriterBuilder;
use datafusion::arrow::datatypes::{Field, SchemaRef};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::physical_plan::metrics::Time;
use datafusion_common::config::CsvOptions;
use datafusion_common::file_options::csv_writer::CsvWriterOptions;
use datafusion_common::{Result, not_impl_err, plan_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use object_store::path::Path;

use crate::listing::partition_write::has_valid_array_layout;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::partition::check_partition_column;
use crate::listing::writer::stream::{ByteStreamSink, INITIAL_SCRATCH_BYTES, clear_scratch};
use crate::listing::writer::task::{FileWriteMetrics, TaskFactoryBuilder};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter};

pub(crate) fn check_csv_columns(
    schema: &SchemaRef,
    partition_columns: &[String],
    options: &CsvOptions,
) -> Result<()> {
    let _ = CsvWriterOptions::try_from(options)?;
    for field in schema.fields() {
        if partition_columns.contains(field.name()) {
            check_partition_column(field, "CSV")?;
        } else {
            check_csv_file_column(field)?;
        }
    }
    Ok(())
}

fn check_csv_file_column(field: &Field) -> Result<()> {
    let data_type = field.data_type();
    if !has_valid_array_layout(data_type) {
        return not_impl_err!(
            "CSV write does not support the data type {data_type} of column {}",
            field.name()
        );
    }
    if data_type.is_nested() {
        return plan_err!(
            "CSV write does not support nested column {} of type {data_type}",
            field.name()
        );
    }
    ArrayFormatter::try_new(&new_empty_array(data_type), &FormatOptions::default())?;
    Ok(())
}

pub(crate) struct CsvFileWriter {
    sink: ByteStreamSink,
    writer_options: WriterBuilder,
    has_header: bool,
    wrote_header: bool,
    schema: SchemaRef,
    scratch: Vec<u8>,
    rows: u64,
    elapsed_compute: Time,
}

impl FormatFileWriter for CsvFileWriter {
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
            let mut writer = self
                .writer_options
                .clone()
                .with_header(self.has_header && !self.wrote_header)
                .build(&mut self.scratch);
            writer.write(batch)?;
        }
        self.wrote_header = true;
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

    async fn close(mut self) -> Result<StagedFile> {
        if self.has_header && !self.wrote_header && !self.schema.fields().is_empty() {
            {
                let _timer = self.elapsed_compute.timer();
                self.scratch.clear();
                let empty = RecordBatch::new_empty(Arc::clone(&self.schema));
                let mut writer = self
                    .writer_options
                    .clone()
                    .with_header(true)
                    .build(&mut self.scratch);
                writer.write(&empty)?;
            }
            self.sink.write_bytes(&self.scratch).await?;
            self.scratch.clear();
        }
        self.sink.close(self.rows).await
    }
}

pub(crate) struct CsvFileFactory {
    writer_options: WriterBuilder,
    has_header: bool,
    compression: FileCompressionType,
    compression_level: Option<u32>,
    schema: SchemaRef,
    elapsed_compute: Time,
}

impl FormatFileFactory for CsvFileFactory {
    type Writer = CsvFileWriter;

    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer> {
        let sink =
            ByteStreamSink::try_new(upload, location, self.compression, self.compression_level)?;
        Ok(CsvFileWriter {
            sink,
            writer_options: self.writer_options.clone(),
            has_header: self.has_header,
            wrote_header: false,
            schema: Arc::clone(&self.schema),
            scratch: Vec::with_capacity(INITIAL_SCRATCH_BYTES),
            rows: 0,
            elapsed_compute: self.elapsed_compute.clone(),
        })
    }

    fn elapsed_compute(&self) -> &Time {
        &self.elapsed_compute
    }

    fn empty_file_schema_error(&self, partitioned: bool) -> Option<&'static str> {
        if partitioned {
            Some("CSV write does not support data whose columns are all partition columns")
        } else {
            Some("CSV write does not support data without columns")
        }
    }
}

pub(crate) struct CsvTaskBuilder {
    options: CsvOptions,
}

impl CsvTaskBuilder {
    pub(crate) fn new(options: CsvOptions) -> Self {
        Self { options }
    }
}

impl TaskFactoryBuilder for CsvTaskBuilder {
    type Factory = CsvFileFactory;

    fn format_name(&self) -> &'static str {
        "CSV"
    }

    fn build(
        self,
        _input_schema: &SchemaRef,
        file_schema: SchemaRef,
        _skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory> {
        for field in file_schema.fields() {
            check_csv_file_column(field)?;
        }
        let has_header = self.options.has_header.unwrap_or(false);
        let csv_opts = CsvWriterOptions::try_from(&self.options)?;
        Ok(CsvFileFactory {
            writer_options: csv_opts.writer_options,
            has_header,
            compression: FileCompressionType::from(csv_opts.compression),
            compression_level: csv_opts.compression_level,
            schema: file_schema,
            elapsed_compute: metrics.elapsed_compute.clone(),
        })
    }
}
