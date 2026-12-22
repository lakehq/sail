// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StringArray};
use arrow::datatypes::{FieldRef, SchemaRef};
use arrow::error::ArrowError;
use arrow::json::writer::{
    Encoder, EncoderFactory, EncoderOptions, LineDelimited, NullableEncoder, WriterBuilder,
};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::file_format::json::{JsonFormat, JsonSink};
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion_common::file_options::json_writer::JsonWriterOptions;
use datafusion_common::{DataFusionError, Result, not_impl_err};
use datafusion_datasource::file_format::FileFormat;
use datafusion_datasource::file_sink_config::{FileSink, FileSinkConfig};
use datafusion_datasource::write::BatchSerializer;
use datafusion_datasource::write::demux::DemuxedStreamReceiver;
use datafusion_datasource::write::orchestration::spawn_writer_tasks_and_join;
use object_store::ObjectStore;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;

use crate::formats::temporal::{SparkTemporalKind, format_spark_temporal_primitive_array};
use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::options::r#gen::JsonWriteOptions;

#[derive(Debug, Clone)]
pub struct JsonWriteFormat {
    pub(super) options: JsonWriteOptions,
}

#[async_trait]
impl WriteFormat for JsonWriteFormat {
    async fn sink(
        &self,
        _ctx: &dyn Session,
        mut input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let options = self
            .options
            .clone()
            .into_table_options()
            .map_err(DataFusionError::from)?;
        let format = JsonFormat::default().with_options(options.clone());
        input.sink.file_extension = if let Some(file_compression_type) = format.compression_type() {
            format.get_ext_with_compression(&file_compression_type)?
        } else {
            format.get_ext()
        };
        if input.sink.insert_op != InsertOp::Append {
            return not_impl_err!("Overwrites are not implemented yet for Json");
        }
        let writer_options = JsonWriterOptions::try_from(&options)?;
        let sink = Arc::new(SparkJsonSink::new(Arc::new(JsonSink::new(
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
        let compression = crate::listing::catalog_commit::resolve_write_compression(
            self.options
                .clone()
                .into_table_options()
                .map(|o| o.compression),
            &self.options.compression,
        );
        vec![("compression".to_string(), compression)]
    }
}

/// Stateless [`DataSink`] wrapper around DataFusion's [`JsonSink`] that formats all 4 Spark
/// temporal types (`Timestamp(_, Some(_))`, `Timestamp(_, None)`, `Date32`, `Date64`) using the
/// task's [`SparkSessionTimeZone`] inside [`FileSink::spawn_writer_tasks_and_join`].
#[derive(Debug)]
pub struct SparkJsonSink {
    inner: Arc<JsonSink>,
}

impl SparkJsonSink {
    pub fn new(inner: Arc<JsonSink>) -> Self {
        Self { inner }
    }

    pub fn inner(&self) -> &Arc<JsonSink> {
        &self.inner
    }
}

impl DisplayAs for SparkJsonSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt_as(t, f)
    }
}

#[async_trait]
impl FileSink for SparkJsonSink {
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
        let serializer = Arc::new(SparkJsonSerializer { session_tz }) as Arc<dyn BatchSerializer>;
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
impl DataSink for SparkJsonSink {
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

struct SparkJsonSerializer {
    session_tz: SparkTimeZone,
}

impl BatchSerializer for SparkJsonSerializer {
    fn serialize(&self, batch: RecordBatch, _initial: bool) -> Result<Bytes> {
        let mut buffer = Vec::with_capacity(4096);
        let mut writer = WriterBuilder::new()
            .with_encoder_factory(Arc::new(SparkTimestampEncoderFactory {
                session_tz: self.session_tz,
            }))
            .build::<_, LineDelimited>(&mut buffer);
        writer.write(&batch)?;
        writer.finish()?;
        Ok(Bytes::from(buffer))
    }
}

#[derive(Debug)]
struct SparkTimestampEncoderFactory {
    session_tz: SparkTimeZone,
}

impl EncoderFactory for SparkTimestampEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        _field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> std::result::Result<Option<NullableEncoder<'a>>, ArrowError> {
        // Dispatch on `array.data_type()` (not `field.data_type()`) because Arrow's
        // `DictionaryEncoder` and `RunEndEncodedEncoder` invoke `make_encoder` on inner values
        // while still passing the outer encoded `field`.
        let Some(kind) = SparkTemporalKind::from_data_type(array.data_type()) else {
            return Ok(None);
        };
        // Format fallibly here so any temporal conversion error fails the batch cleanly
        // rather than silently writing corrupted output inside Arrow's infallible `Encoder::encode`.
        let formatted = format_spark_temporal_primitive_array(array, kind, self.session_tz)?;
        let nulls = formatted.nulls().cloned();
        Ok(Some(NullableEncoder::new(
            Box::new(SparkFormattedTemporalEncoder { values: formatted }) as Box<dyn Encoder + 'a>,
            nulls,
        )))
    }
}

struct SparkFormattedTemporalEncoder {
    values: StringArray,
}

impl Encoder for SparkFormattedTemporalEncoder {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        if idx < self.values.len() {
            out.push(b'"');
            out.extend_from_slice(self.values.value(idx).as_bytes());
            out.push(b'"');
        }
    }
}
