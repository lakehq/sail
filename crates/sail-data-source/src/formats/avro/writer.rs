// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow_avro::errors::AvroError;
use datafusion::arrow_avro::writer::format::AvroOcfFormat;
use datafusion::arrow_avro::writer::{Writer, WriterBuilder};
use datafusion::physical_plan::metrics::Time;
use datafusion_common::{DataFusionError, Result, not_impl_err};
use object_store::path::Path;

use crate::listing::partition_write::has_valid_array_layout;
use crate::listing::staging::{StagedFile, StagedUpload};
use crate::listing::writer::partition::check_partition_column;
use crate::listing::writer::stream::{ByteStreamSink, SharedByteBuffer};
use crate::listing::writer::task::{FileWriteMetrics, TaskFactoryBuilder};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter, coerce_batch_to_schema};

const AVRO_ENUM_SYMBOLS_METADATA_KEY: &str = "avro.enum.symbols";

fn avro_err(err: AvroError) -> DataFusionError {
    match err {
        AvroError::NYI(msg) => DataFusionError::NotImplemented(msg),
        other => DataFusionError::from(ArrowError::AvroError(other.to_string())),
    }
}

pub(crate) fn check_avro_columns(
    schema: &SchemaRef,
    partition_columns: &[String],
) -> Result<SchemaRef> {
    let mut file_fields = Vec::new();
    for field in schema.fields() {
        if partition_columns.contains(field.name()) {
            check_partition_column(field, "Avro")?;
        } else {
            if !has_valid_array_layout(field.data_type()) {
                return not_impl_err!(
                    "Avro write does not support the data type {} of column {}",
                    field.data_type(),
                    field.name()
                );
            }
            file_fields.push(avro_file_field(field));
        }
    }
    let normalized = Arc::new(Schema::new_with_metadata(
        file_fields,
        schema.metadata().clone(),
    ));
    if !normalized.fields().is_empty() {
        let _ = WriterBuilder::new(normalized.as_ref().clone())
            .build::<_, AvroOcfFormat>(Vec::new())
            .map_err(avro_err)?;
    }
    Ok(normalized)
}

fn avro_file_field(field: &Field) -> Field {
    let candidate = unwrap_avro_field(field);
    if candidate.data_type() != field.data_type()
        && !can_cast_types(field.data_type(), candidate.data_type())
    {
        return field.clone();
    }
    candidate
}

fn unwrap_avro_field(field: &Field) -> Field {
    match field.data_type() {
        DataType::Dictionary(_, value)
            if !field
                .metadata()
                .contains_key(AVRO_ENUM_SYMBOLS_METADATA_KEY) =>
        {
            unwrap_avro_field(&field.clone().with_data_type(value.as_ref().clone()))
        }
        DataType::RunEndEncoded(_, inner) => {
            let unwrapped = unwrap_avro_field(inner.as_ref());
            let nullable = field.is_nullable() || unwrapped.is_nullable();
            unwrapped
                .with_name(field.name())
                .with_nullable(nullable)
                .with_metadata(field.metadata().clone())
        }
        DataType::Struct(fields) => {
            let new_fields: Fields = fields.iter().map(|f| unwrap_avro_field(f)).collect();
            field.clone().with_data_type(DataType::Struct(new_fields))
        }
        DataType::List(item) => field
            .clone()
            .with_data_type(DataType::List(Arc::new(unwrap_avro_field(item)))),
        DataType::LargeList(item) => field
            .clone()
            .with_data_type(DataType::LargeList(Arc::new(unwrap_avro_field(item)))),
        DataType::ListView(item) => field
            .clone()
            .with_data_type(DataType::ListView(Arc::new(unwrap_avro_field(item)))),
        DataType::LargeListView(item) => field
            .clone()
            .with_data_type(DataType::LargeListView(Arc::new(unwrap_avro_field(item)))),
        DataType::FixedSizeList(item, size) => field.clone().with_data_type(
            DataType::FixedSizeList(Arc::new(unwrap_avro_field(item)), *size),
        ),
        DataType::Map(entries, sorted) => field
            .clone()
            .with_data_type(DataType::Map(Arc::new(unwrap_avro_field(entries)), *sorted)),
        _ => field.clone(),
    }
}

pub(crate) struct AvroFileWriter {
    sink: ByteStreamSink,
    writer: Writer<SharedByteBuffer, AvroOcfFormat>,
    schema: SchemaRef,
    rows: u64,
    elapsed_compute: Time,
}

impl FormatFileWriter for AvroFileWriter {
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
            self.writer.write(&coerced).map_err(avro_err)?;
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
            self.writer.finish().map_err(avro_err)?;
        }
        self.sink.close(self.rows).await
    }
}

pub(crate) struct AvroFileFactory {
    schema: SchemaRef,
    elapsed_compute: Time,
}

impl FormatFileFactory for AvroFileFactory {
    type Writer = AvroFileWriter;

    fn create_writer(&self, upload: StagedUpload, location: Path) -> Result<Self::Writer> {
        let sink = ByteStreamSink::uncompressed(upload, location);
        let writer = WriterBuilder::new(self.schema.as_ref().clone())
            .build::<_, AvroOcfFormat>(sink.staging_buf())
            .map_err(avro_err)?;
        Ok(AvroFileWriter {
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
            Some("Avro write does not support data whose columns are all partition columns")
        } else {
            Some("Avro write does not support data without columns")
        }
    }
}

pub(crate) struct AvroTaskBuilder;

impl TaskFactoryBuilder for AvroTaskBuilder {
    type Factory = AvroFileFactory;

    fn format_name(&self) -> &'static str {
        "Avro"
    }

    fn build(
        self,
        _input_schema: &SchemaRef,
        file_schema: SchemaRef,
        _skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory> {
        let schema = check_avro_columns(&file_schema, &[])?;
        Ok(AvroFileFactory {
            schema,
            elapsed_compute: metrics.elapsed_compute.clone(),
        })
    }
}
