// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, RunArray, StringArray,
    StringBuilder, downcast_dictionary_array, downcast_run_array,
};
use arrow::compute::take;
use arrow::csv::WriterBuilder;
use arrow::datatypes::{
    ArrowNativeType, ArrowPrimitiveType, DataType, Date32Type, Date64Type, RunEndIndexType, Schema,
    SchemaRef, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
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
use datafusion_common::{
    DataFusionError, Result, internal_datafusion_err, internal_err, not_impl_err,
};
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::write::BatchSerializer;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::orchestration::spawn_writer_tasks_and_join;
use object_store::ObjectStore;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;

use crate::formats::json::write::{SparkTemporalWriteKind, write_spark_temporal_value};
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
        let sink = Arc::new(SparkCsvSink::new(Arc::new(CsvSink::new(
            input.sink,
            writer_options,
        ))));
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

/// Stateless [`DataSink`] wrapper around DataFusion's [`CsvSink`] that formats all 4 Spark
/// temporal types (`Timestamp(_, Some(_))`, `Timestamp(_, None)`, `Date32`, `Date64`, including
/// `Dictionary` and `RunEndEncoded` wrappers) using the task's [`SparkSessionTimeZone`] inside
/// [`FileSink::spawn_writer_tasks_and_join`].
#[derive(Debug)]
pub struct SparkCsvSink {
    inner: Arc<CsvSink>,
}

impl SparkCsvSink {
    pub fn new(inner: Arc<CsvSink>) -> Self {
        Self { inner }
    }

    pub fn inner(&self) -> &Arc<CsvSink> {
        &self.inner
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
        let (_, session_tz, _) = SparkSessionTimeZone::resolve(context.session_config().options())?;
        let writer_options = self.inner.writer_options();
        let builder = writer_options.writer_options.clone();
        let header = builder.header();
        let serializer = Arc::new(SparkCsvSerializer {
            builder,
            header,
            session_tz,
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
    session_tz: SparkTimeZone,
}

impl BatchSerializer for SparkCsvSerializer {
    fn serialize(&self, batch: RecordBatch, initial: bool) -> Result<Bytes> {
        let batch = format_temporal_csv_batch(batch, self.session_tz)?;
        let mut buffer = Vec::with_capacity(4096);
        let header = self.header && initial;
        let mut writer = self.builder.clone().with_header(header).build(&mut buffer);
        writer.write(&batch)?;
        drop(writer);
        Ok(Bytes::from(buffer))
    }
}

fn column_needs_spark_temporal_format(data_type: &DataType) -> bool {
    SparkTemporalWriteKind::from_data_type(unwrap_dictionary_and_ree(data_type)).is_some()
}

fn format_temporal_csv_batch(batch: RecordBatch, session_tz: SparkTimeZone) -> Result<RecordBatch> {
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
            let formatted = format_temporal_csv_column(col, session_tz)?;
            let nullable = field.is_nullable() || formatted.null_count() > 0;
            new_fields.push(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Utf8)
                    .with_nullable(nullable),
            ));
            new_columns.push(Arc::new(formatted) as ArrayRef);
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

fn format_primitive_temporal_array<T>(
    array: &ArrayRef,
    kind: SparkTemporalWriteKind,
    session_tz: SparkTimeZone,
) -> Result<StringArray>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i64>,
{
    let arr = array.as_primitive_opt::<T>().ok_or_else(|| {
        internal_datafusion_err!(
            "Expected {} array for CSV temporal formatting, got {}",
            std::any::type_name::<T>(),
            array.data_type()
        )
    })?;
    let mut builder = StringBuilder::with_capacity(arr.len(), arr.len().saturating_mul(28));
    let mut scratch = String::with_capacity(36);
    let mut cached_span = None;
    for value in arr.iter() {
        match value {
            None => builder.append_null(),
            Some(v) => {
                scratch.clear();
                write_spark_temporal_value(
                    kind,
                    v.into(),
                    session_tz,
                    &mut cached_span,
                    &mut scratch,
                )?;
                builder.append_value(&scratch);
            }
        }
    }
    Ok(builder.finish())
}

fn expand_formatted_run_array<R: RunEndIndexType>(
    run_array: &RunArray<R>,
    formatted_values: &StringArray,
) -> Result<StringArray> {
    let len = run_array.len();
    if len == 0 {
        return Ok(StringArray::from(Vec::<Option<&str>>::new()));
    }
    let mut builder = StringBuilder::with_capacity(len, len.saturating_mul(24));
    let run_ends = run_array.run_ends();
    let offset = run_ends.offset();
    let mut logical_idx = 0usize;
    let mut phys_idx = run_ends.get_start_physical_index();
    while logical_idx < len {
        let raw_end = run_ends.values().get(phys_idx).ok_or_else(|| {
            internal_datafusion_err!(
                "RunEndEncoded physical index {phys_idx} out of bounds for {} runs",
                run_ends.values().len()
            )
        })?;
        let end = raw_end.as_usize().saturating_sub(offset).min(len);
        let count = end.saturating_sub(logical_idx);
        if phys_idx >= formatted_values.len() {
            return internal_err!(
                "RunEndEncoded value index {phys_idx} out of bounds for {} values",
                formatted_values.len()
            );
        }
        if formatted_values.is_null(phys_idx) {
            for _ in 0..count {
                builder.append_null();
            }
        } else {
            let val = formatted_values.value(phys_idx);
            for _ in 0..count {
                builder.append_value(val);
            }
        }
        logical_idx = end;
        phys_idx += 1;
    }
    Ok(builder.finish())
}

fn format_temporal_csv_column(array: &ArrayRef, session_tz: SparkTimeZone) -> Result<StringArray> {
    match array.data_type() {
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            array => {
                if array.is_empty() {
                    return Ok(StringArray::from(Vec::<Option<&str>>::new()));
                }
                let formatted_values = format_temporal_csv_column(array.values(), session_tz)?;
                let expanded = take(&formatted_values, array.keys(), None)?;
                let strings = expanded.as_string_opt::<i32>().ok_or_else(|| {
                    internal_datafusion_err!(
                        "Expected Utf8 array after taking Dictionary temporal values, got {}",
                        expanded.data_type()
                    )
                })?;
                Ok(strings.clone())
            }
            other => internal_err!("Expected Dictionary temporal column, got {other}"),
        },
        DataType::RunEndEncoded(_, _) => downcast_run_array! {
            array => {
                let formatted_values = format_temporal_csv_column(array.values(), session_tz)?;
                expand_formatted_run_array(array, &formatted_values)
            }
            other => internal_err!("Expected RunEndEncoded temporal column, got {other}"),
        },
        data_type => {
            let kind = SparkTemporalWriteKind::from_data_type(data_type).ok_or_else(|| {
                internal_datafusion_err!(
                    "Expected Spark temporal column for CSV formatting, got {data_type}"
                )
            })?;
            match kind {
                SparkTemporalWriteKind::TimestampLtz(TimeUnit::Second)
                | SparkTemporalWriteKind::TimestampNtz(TimeUnit::Second) => {
                    format_primitive_temporal_array::<TimestampSecondType>(array, kind, session_tz)
                }
                SparkTemporalWriteKind::TimestampLtz(TimeUnit::Millisecond)
                | SparkTemporalWriteKind::TimestampNtz(TimeUnit::Millisecond) => {
                    format_primitive_temporal_array::<TimestampMillisecondType>(
                        array, kind, session_tz,
                    )
                }
                SparkTemporalWriteKind::TimestampLtz(TimeUnit::Microsecond)
                | SparkTemporalWriteKind::TimestampNtz(TimeUnit::Microsecond) => {
                    format_primitive_temporal_array::<TimestampMicrosecondType>(
                        array, kind, session_tz,
                    )
                }
                SparkTemporalWriteKind::TimestampLtz(TimeUnit::Nanosecond)
                | SparkTemporalWriteKind::TimestampNtz(TimeUnit::Nanosecond) => {
                    format_primitive_temporal_array::<TimestampNanosecondType>(
                        array, kind, session_tz,
                    )
                }
                SparkTemporalWriteKind::Date32 => {
                    format_primitive_temporal_array::<Date32Type>(array, kind, session_tz)
                }
                SparkTemporalWriteKind::Date64 => {
                    format_primitive_temporal_array::<Date64Type>(array, kind, session_tz)
                }
            }
        }
    }
}
