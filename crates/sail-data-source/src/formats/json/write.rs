// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array, RecordBatch};
use arrow::datatypes::{FieldRef, SchemaRef};
use arrow::error::ArrowError;
use arrow::json::writer::{
    EncoderFactory, EncoderOptions, LineDelimited, NullableEncoder, WriterBuilder,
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

use crate::formats::temporal::{
    FileTemporalOptions, ResolvedWriteTemporalOptions, SparkTemporalKind,
    make_json_temporal_encoder,
};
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
        let temporal_options = self.options.temporal_options();
        temporal_options.validate_for_write()?;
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
        let sink = Arc::new(
            SparkJsonSink::new(Arc::new(JsonSink::new(input.sink, writer_options)))
                .with_temporal_options(temporal_options),
        );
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

/// Stateless [`DataSink`] wrapper around DataFusion's [`JsonSink`] that formats Spark temporal
/// values (`Timestamp`, `Date32`, `Date64`, `Time32`, `Time64`, including nested containers and
/// `Dictionary`/`RunEndEncoded` wrappers) directly into the JSON output buffer (`K5.3`).
#[derive(Debug)]
pub struct SparkJsonSink {
    inner: Arc<JsonSink>,
    temporal_options: FileTemporalOptions,
}

impl SparkJsonSink {
    pub fn new(inner: Arc<JsonSink>) -> Self {
        Self {
            inner,
            temporal_options: FileTemporalOptions::default(),
        }
    }

    pub fn with_temporal_options(mut self, temporal_options: FileTemporalOptions) -> Self {
        self.temporal_options = temporal_options;
        self
    }

    pub fn inner(&self) -> &Arc<JsonSink> {
        &self.inner
    }

    pub fn temporal_options(&self) -> &FileTemporalOptions {
        &self.temporal_options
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
        let temporal_opts = Arc::new(
            self.temporal_options
                .resolve_for_write(context.session_config().options())?,
        );
        let writer_options = self.inner.writer_options();
        let serializer =
            Arc::new(SparkJsonSerializer { temporal_opts }) as Arc<dyn BatchSerializer>;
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
    temporal_opts: Arc<ResolvedWriteTemporalOptions>,
}

impl BatchSerializer for SparkJsonSerializer {
    fn serialize(&self, batch: RecordBatch, _initial: bool) -> Result<Bytes> {
        let mut buffer = Vec::with_capacity(4096);
        let first_error = Arc::new(OnceLock::new());
        let mut writer = WriterBuilder::new()
            .with_encoder_factory(Arc::new(SparkTimestampEncoderFactory {
                temporal_opts: Arc::clone(&self.temporal_opts),
                first_error: Arc::clone(&first_error),
            }))
            .build::<_, LineDelimited>(&mut buffer);
        writer.write(&batch)?;
        writer.finish()?;
        drop(writer);
        match Arc::try_unwrap(first_error) {
            Ok(lock) => {
                if let Some(err) = lock.into_inner() {
                    return Err(DataFusionError::from(err));
                }
            }
            Err(arc) => {
                if let Some(err) = arc.get() {
                    return Err(DataFusionError::Execution(err.to_string()));
                }
            }
        }
        Ok(Bytes::from(buffer))
    }
}

#[derive(Debug)]
struct SparkTimestampEncoderFactory {
    temporal_opts: Arc<ResolvedWriteTemporalOptions>,
    first_error: Arc<OnceLock<ArrowError>>,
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
        make_json_temporal_encoder(array, kind, &self.temporal_opts, &self.first_error).map(Some)
    }
}
