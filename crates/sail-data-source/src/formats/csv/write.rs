// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow::csv::WriterBuilder;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::file_format::csv::{CsvFormat, CsvSink};
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion_common::config::CsvOptions;
use datafusion_common::file_options::csv_writer::CsvWriterOptions;
use datafusion_common::{DataFusionError, Result, internal_datafusion_err, not_impl_err};
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::write::BatchSerializer;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::orchestration::spawn_writer_tasks_and_join;
use object_store::ObjectStore;
use sail_common_datafusion::array::encoding::invoke_lifted_array;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::formats::temporal::{
    FileTemporalOptions, ResolvedWriteTemporalOptions, SparkTemporalKind,
    format_spark_temporal_primitive_array,
};
use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::options::r#gen::CsvWriteOptions;

#[derive(Debug, Clone)]
pub struct CsvWriteFormat {
    pub(super) options: CsvWriteOptions,
}

#[async_trait]
impl WriteFormat for CsvWriteFormat {
    async fn sink(
        &self,
        ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let temporal_options = self.options.temporal_options();
        temporal_options.validate_for_write()?;
        let mut options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        let format = CsvFormat::default().with_options(options.clone());
        input.sink.file_extension = if let Some(file_compression_type) = format.compression_type() {
            format.get_ext_with_compression(&file_compression_type)?
        } else {
            format.get_ext()
        };
        if input.sink.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for CSV");
        }
        let has_header = options
            .has_header
            .unwrap_or_else(|| ctx.config_options().catalog.has_header);
        let newlines_in_values = options
            .newlines_in_values
            .unwrap_or_else(|| ctx.config_options().catalog.newlines_in_values);
        options.has_header = Some(has_header);
        options.newlines_in_values = Some(newlines_in_values);

        let writer_options = CsvWriterOptions::try_from(&options)?;
        let sink = Arc::new(
            SparkCsvSink::new(Arc::new(CsvSink::new(input.sink, writer_options)))
                .with_temporal_options(temporal_options),
        );
        Ok(Arc::new(DataSinkExec::new(
            input.input,
            sink,
            input.sort_order,
        )))
    }

    fn catalog_write_options(&self) -> Vec<(String, String)> {
        let quote = self
            .options
            .quote
            .unwrap_or(CsvOptions::default().quote as char);
        let escape = self
            .options
            .escape
            .map(|c| c.to_string())
            .unwrap_or_default();
        let compression = crate::listing::catalog_commit::resolve_write_compression(
            self.options
                .clone()
                .into_table_options()
                .map(|o| o.compression),
            &self.options.compression,
        );
        vec![
            ("delimiter".to_string(), self.options.delimiter.to_string()),
            ("quote".to_string(), quote.to_string()),
            ("escape".to_string(), escape),
            ("header".to_string(), self.options.header.to_string()),
            ("nullValue".to_string(), self.options.null_value.clone()),
            ("lineSep".to_string(), "\n".to_string()),
            ("comment".to_string(), String::new()),
            ("compression".to_string(), compression),
        ]
    }
}

/// Stateless [`DataSink`] wrapper around DataFusion's [`CsvSink`] that formats Spark temporal
/// columns (`Timestamp`, `Date32`, `Date64`, `Time32`, `Time64`, including `Dictionary` and
/// `RunEndEncoded` wrappers) using Spark 4.x ISO defaults and table/write format options.
#[derive(Debug)]
pub struct SparkCsvSink {
    inner: Arc<CsvSink>,
    temporal_options: FileTemporalOptions,
}

impl SparkCsvSink {
    pub fn new(inner: Arc<CsvSink>) -> Self {
        Self {
            inner,
            temporal_options: FileTemporalOptions::default(),
        }
    }

    pub fn with_temporal_options(mut self, temporal_options: FileTemporalOptions) -> Self {
        self.temporal_options = temporal_options;
        self
    }

    pub fn inner(&self) -> &Arc<CsvSink> {
        &self.inner
    }

    pub fn temporal_options(&self) -> &FileTemporalOptions {
        &self.temporal_options
    }
}

impl DisplayAs for SparkCsvSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_as(t, f)
    }
}

#[async_trait]
impl FileSink for SparkCsvSink {
    fn config(&self) -> &FileSinkConfig {
        self.inner.config()
    }

    async fn spawn_writer_tasks_and_join(
        &self,
        context: &Arc<TaskContext>,
        demux_task: SpawnedTask<Result<()>>,
        file_stream_rx: DemuxedStreamReceiver,
        object_store: Arc<dyn ObjectStore>,
    ) -> Result<u64> {
        let temporal_opts = Arc::new(
            self.temporal_options
                .resolve_for_write(context.session_config().options())?,
        );
        let writer_options = self.inner.writer_options();
        let builder = writer_options.writer_options.clone();
        let header = builder.header();
        let serializer = Arc::new(SparkCsvSerializer {
            builder,
            header,
            temporal_opts,
        }) as Arc<dyn BatchSerializer>;
        spawn_writer_tasks_and_join(
            context,
            serializer,
            writer_options.compression.into(),
            writer_options.compression_level,
            object_store,
            demux_task,
            file_stream_rx,
        )
        .await
    }
}

#[async_trait]
impl DataSink for SparkCsvSink {
    fn schema(&self) -> &SchemaRef {
        self.inner.config().output_schema()
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        FileSink::write_all(self, data, context).await
    }
}

struct SparkCsvSerializer {
    builder: WriterBuilder,
    header: bool,
    temporal_opts: Arc<ResolvedWriteTemporalOptions>,
}

impl BatchSerializer for SparkCsvSerializer {
    fn serialize(&self, batch: RecordBatch, initial: bool) -> Result<Bytes> {
        let batch = format_temporal_csv_batch(batch, &self.temporal_opts)?;
        let mut buffer = Vec::with_capacity(4096);
        let header = self.header && initial;
        let mut writer = self.builder.clone().with_header(header).build(&mut buffer);
        writer.write(&batch)?;
        drop(writer);
        Ok(Bytes::from(buffer))
    }
}

fn column_needs_spark_temporal_format(data_type: &DataType) -> bool {
    SparkTemporalKind::from_data_type(unwrap_dictionary_and_ree(data_type)).is_some()
}

fn format_temporal_csv_batch(
    batch: RecordBatch,
    opts: &ResolvedWriteTemporalOptions,
) -> Result<RecordBatch> {
    if !batch
        .schema()
        .fields()
        .iter()
        .any(|f| column_needs_spark_temporal_format(f.data_type()))
    {
        return Ok(batch);
    }

    let num_rows = batch.num_rows();
    let schema = batch.schema();
    let mut new_fields = Vec::with_capacity(schema.fields().len());
    let mut new_columns = Vec::with_capacity(batch.num_columns());

    for (field, col) in schema.fields().iter().zip(batch.columns()) {
        if column_needs_spark_temporal_format(field.data_type()) {
            let formatted = format_temporal_csv_column(col, opts)?;
            let nullable = field.is_nullable() || formatted.null_count() > 0;
            new_fields.push(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(formatted.data_type().clone())
                    .with_nullable(nullable),
            ));
            new_columns.push(formatted);
        } else {
            new_fields.push(Arc::clone(field));
            new_columns.push(Arc::clone(col));
        }
    }

    let new_schema = Arc::new(Schema::new_with_metadata(
        new_fields,
        schema.metadata().clone(),
    ));
    Ok(RecordBatch::try_new_with_options(
        new_schema,
        new_columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )?)
}

fn format_temporal_csv_column(
    array: &ArrayRef,
    opts: &ResolvedWriteTemporalOptions,
) -> Result<ArrayRef> {
    invoke_lifted_array(array, |leaf| {
        let kind = SparkTemporalKind::from_data_type(leaf.data_type()).ok_or_else(|| {
            internal_datafusion_err!(
                "Expected Spark temporal column for CSV formatting, got {}",
                leaf.data_type()
            )
        })?;
        let formatted = format_spark_temporal_primitive_array(leaf.as_ref(), kind, opts)?;
        Ok(Arc::new(formatted) as ArrayRef)
    })
}
