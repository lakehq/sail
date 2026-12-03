// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Int8Type, Int16Type, Int32Type, Int64Type, SchemaRef, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use datafusion::physical_plan::metrics::Time;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, internal_err, plan_err};
use datafusion_datasource::file_compression_type::FileCompressionType;
use object_store::path::Path;

use crate::listing::partition_write::has_valid_array_layout;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::partition::check_partition_column;
use crate::listing::writer::stream::{ByteStreamSink, INITIAL_SCRATCH_BYTES, clear_scratch};
use crate::listing::writer::task::{FileWriteMetrics, TaskFactoryBuilder};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter};

pub(crate) fn check_text_columns(schema: &SchemaRef, partition_columns: &[String]) -> Result<()> {
    let mut file_fields = Vec::new();
    for field in schema.fields() {
        if partition_columns.contains(field.name()) {
            check_partition_column(field, "Text")?;
        } else {
            file_fields.push(field);
        }
    }
    if file_fields.len() != 1 {
        return plan_err!(
            "Text data source supports only a single column, and you have {} columns.",
            file_fields.len()
        );
    }
    let data_type = file_fields[0].data_type();
    if !has_valid_array_layout(data_type) || !is_supported_text_type(data_type) {
        return plan_err!("Text data source does not support {data_type} data type.");
    }
    Ok(())
}

fn is_supported_text_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => true,
        DataType::FixedSizeBinary(len) => *len >= 0,
        DataType::Dictionary(key, value) => {
            key.is_dictionary_key_type() && is_supported_text_type(value)
        }
        DataType::RunEndEncoded(run_ends, value) => {
            !run_ends.is_nullable()
                && run_ends.data_type().is_run_ends_type()
                && is_supported_text_type(value.data_type())
        }
        _ => false,
    }
}

fn text_row_bytes(column: &dyn Array, row: usize) -> Result<Option<&[u8]>> {
    if column.is_null(row) {
        return Ok(None);
    }
    match column.data_type() {
        DataType::Null => Ok(None),
        DataType::Utf8 => Ok(Some(column.as_string::<i32>().value(row).as_bytes())),
        DataType::LargeUtf8 => Ok(Some(column.as_string::<i64>().value(row).as_bytes())),
        DataType::Utf8View => Ok(Some(column.as_string_view().value(row).as_bytes())),
        DataType::Binary => Ok(Some(column.as_binary::<i32>().value(row))),
        DataType::LargeBinary => Ok(Some(column.as_binary::<i64>().value(row))),
        DataType::BinaryView => Ok(Some(column.as_binary_view().value(row))),
        DataType::FixedSizeBinary(_) => Ok(Some(column.as_fixed_size_binary().value(row))),
        DataType::Dictionary(key_type, _) => {
            macro_rules! dict_lookup {
                ($ty:ty) => {{
                    let dict = column.as_dictionary::<$ty>();
                    (dict.key(row), dict.values())
                }};
            }
            let (key, values) = match key_type.as_ref() {
                DataType::Int8 => dict_lookup!(Int8Type),
                DataType::Int16 => dict_lookup!(Int16Type),
                DataType::Int32 => dict_lookup!(Int32Type),
                DataType::Int64 => dict_lookup!(Int64Type),
                DataType::UInt8 => dict_lookup!(UInt8Type),
                DataType::UInt16 => dict_lookup!(UInt16Type),
                DataType::UInt32 => dict_lookup!(UInt32Type),
                DataType::UInt64 => dict_lookup!(UInt64Type),
                other => return internal_err!("unsupported dictionary key type {other}"),
            };
            match key {
                Some(index) => text_row_bytes(values.as_ref(), index),
                None => Ok(None),
            }
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => {
                let run = column.as_run::<Int16Type>();
                text_row_bytes(run.values().as_ref(), run.get_physical_index(row))
            }
            DataType::Int32 => {
                let run = column.as_run::<Int32Type>();
                text_row_bytes(run.values().as_ref(), run.get_physical_index(row))
            }
            DataType::Int64 => {
                let run = column.as_run::<Int64Type>();
                text_row_bytes(run.values().as_ref(), run.get_physical_index(row))
            }
            other => internal_err!("unsupported run-ends type {other}"),
        },
        other => internal_err!("Text data source does not support {other} data type."),
    }
}

pub(crate) struct TextFileWriter {
    sink: ByteStreamSink,
    line_sep: u8,
    scratch: Vec<u8>,
    rows: u64,
    elapsed_compute: Time,
}

impl FormatFileWriter for TextFileWriter {
    fn rows(&self) -> u64 {
        self.rows
    }

    fn memory_size(&self) -> usize {
        self.sink.memory_size() + self.scratch.capacity()
    }

    async fn write(&mut self, batch: &RecordBatch) -> Result<bool> {
        if batch.num_columns() != 1 {
            return internal_err!(
                "Text data source supports only a single column, and you have {} columns.",
                batch.num_columns()
            );
        }
        {
            let _timer = self.elapsed_compute.timer();
            self.scratch.clear();
            let column = batch.column(0).as_ref();
            for row in 0..batch.num_rows() {
                if let Some(bytes) = text_row_bytes(column, row)? {
                    self.scratch.extend_from_slice(bytes);
                }
                self.scratch.push(self.line_sep);
            }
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

pub(crate) struct TextFileFactory {
    line_sep: u8,
    compression: FileCompressionType,
    elapsed_compute: Time,
}

impl FormatFileFactory for TextFileFactory {
    type Writer = TextFileWriter;

    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer> {
        let sink = ByteStreamSink::try_new(upload, location, self.compression, None)?;
        Ok(TextFileWriter {
            sink,
            line_sep: self.line_sep,
            scratch: Vec::with_capacity(INITIAL_SCRATCH_BYTES),
            rows: 0,
            elapsed_compute: self.elapsed_compute.clone(),
        })
    }

    fn elapsed_compute(&self) -> &Time {
        &self.elapsed_compute
    }

    fn empty_file_schema_error(&self, _partitioned: bool) -> Option<&'static str> {
        Some("Text data source supports only a single column, and you have 0 columns.")
    }
}

pub(crate) struct TextTaskBuilder {
    line_sep: u8,
    compression: CompressionTypeVariant,
}

impl TextTaskBuilder {
    pub(crate) fn new(line_sep: u8, compression: CompressionTypeVariant) -> Self {
        Self {
            line_sep,
            compression,
        }
    }
}

impl TaskFactoryBuilder for TextTaskBuilder {
    type Factory = TextFileFactory;

    fn format_name(&self) -> &'static str {
        "Text"
    }

    fn build(
        self,
        _input_schema: &SchemaRef,
        file_schema: SchemaRef,
        _skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory> {
        check_text_columns(&file_schema, &[])?;
        Ok(TextFileFactory {
            line_sep: self.line_sep,
            compression: FileCompressionType::from(self.compression),
            elapsed_compute: metrics.elapsed_compute.clone(),
        })
    }
}
