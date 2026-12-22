// SPDX-License-Identifier: Apache-2.0

// Adapted from DataFusion's JSON file source, with Spark-compatible STRING coercion.

use std::fmt;
use std::io::BufReader;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, apply_expression_roots};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{Decoder, DecoderDeserializer, deserialize_stream};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema, as_file_source};
use datafusion_datasource_json::utils::{ChannelReader, JsonArrayToNdjsonReader};
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::{GetOptions, GetResultPayload, ObjectStore};
use tokio_stream::wrappers::ReceiverStream;

use super::coerce::{
    CoercingJsonReader, coerce_ndjson_stream, json_reader_builder, schema_contains_string,
};

const CHANNEL_BUFFER_SIZE: usize = 128;
const JSON_CONVERTER_BUFFER_SIZE: usize = 2 * 1024 * 1024;

struct JsonArrayStream {
    inner: ReceiverStream<std::result::Result<RecordBatch, ArrowError>>,
    _read_task: SpawnedTask<()>,
    _parse_task: SpawnedTask<()>,
}

impl Stream for JsonArrayStream {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// JSON [`FileSource`] that reads objects and arrays in `STRING` fields as raw JSON text.
#[derive(Clone)]
pub struct JsonSource {
    table_schema: TableSchema,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
    newline_delimited: bool,
}

impl JsonSource {
    pub fn new(table_schema: impl Into<TableSchema>) -> Self {
        let table_schema = table_schema.into();
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
            newline_delimited: true,
        }
    }

    pub fn with_newline_delimited(mut self, newline_delimited: bool) -> Self {
        self.newline_delimited = newline_delimited;
        self
    }

    pub fn is_newline_delimited(&self) -> bool {
        self.newline_delimited
    }

    fn batch_size(&self) -> Result<usize> {
        self.batch_size.ok_or_else(|| {
            DataFusionError::Internal(
                "batch_size must be set before creating a JSON file opener".to_string(),
            )
        })
    }
}

impl From<JsonSource> for Arc<dyn FileSource> {
    fn from(source: JsonSource) -> Self {
        as_file_source(source)
    }
}

impl FileSource for JsonSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let file_schema = self.table_schema.file_schema();
        let projected_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);

        let opener = Arc::new(JsonOpener {
            batch_size: self.batch_size()?,
            projected_schema,
            file_compression_type: base_config.file_compression_type,
            object_store,
            newline_delimited: self.newline_delimited,
        }) as Arc<dyn FileOpener>;

        ProjectionOpener::try_new(
            self.projection.clone(),
            opener,
            self.table_schema.file_schema(),
        )
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        let mut conf = self.clone();
        conf.batch_size = Some(batch_size);
        Arc::new(conf)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let new_projection = self.projection.source.try_merge(projection)?;
        source.projection = SplitProjection::new(self.table_schema.file_schema(), &new_projection);
        Ok(Some(Arc::new(source)))
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        "json"
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn supports_repartitioning(&self) -> bool {
        self.newline_delimited
    }

    fn fmt_extra(&self, format: DisplayFormatType, output: &mut fmt::Formatter) -> fmt::Result {
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(output, ", newline_delimited={}", self.newline_delimited)
            }
            DisplayFormatType::TreeRender => Ok(()),
        }
    }
}

struct JsonOpener {
    batch_size: usize,
    projected_schema: SchemaRef,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
    newline_delimited: bool,
}

impl JsonOpener {
    fn reader_builder(&self) -> ReaderBuilder {
        if schema_contains_string(self.projected_schema.as_ref()) {
            json_reader_builder(Arc::clone(&self.projected_schema), self.batch_size)
        } else {
            ReaderBuilder::new(Arc::clone(&self.projected_schema)).with_batch_size(self.batch_size)
        }
    }
}

impl FileOpener for JsonOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let store = Arc::clone(&self.object_store);
        let schema = Arc::clone(&self.projected_schema);
        let batch_size = self.batch_size;
        let file_compression_type = self.file_compression_type.to_owned();
        let newline_delimited = self.newline_delimited;
        let builder = self.reader_builder();

        if !newline_delimited && partitioned_file.range.is_some() {
            return Err(DataFusionError::NotImplemented(
                "JSON array format does not support range-based file scanning. \
                 Disable repartition_file_scans or use newline-delimited JSON format."
                    .to_string(),
            ));
        }

        Ok(Box::pin(async move {
            let file_size = partitioned_file.object_meta.size;
            let location = &partitioned_file.object_meta.location;

            if let Some(file_range) = partitioned_file.range.as_ref() {
                let raw_start: u64 = file_range.start.try_into().map_err(|_| {
                    exec_datafusion_err!(
                        "Expected start range to fit in u64, got {}",
                        file_range.start
                    )
                })?;
                let raw_end: u64 = file_range.end.try_into().map_err(|_| {
                    exec_datafusion_err!("Expected end range to fit in u64, got {}", file_range.end)
                })?;

                let aligned_stream = AlignedBoundaryStream::new(
                    Arc::clone(&store),
                    location.clone(),
                    raw_start,
                    raw_end,
                    file_size,
                    b'\n',
                )
                .await?
                .map_err(DataFusionError::from);

                let decoder = builder.build_decoder()?;
                let input = file_compression_type
                    .convert_stream(aligned_stream.boxed())?
                    .fuse();
                let input = coerce_ndjson_stream(schema, input.boxed());
                let stream =
                    deserialize_stream(input, DecoderDeserializer::new(JsonDecoder::new(decoder)));
                return Ok(stream.map_err(Into::into).boxed());
            }

            let result = store.get_opts(location, GetOptions::default()).await?;

            match result.payload {
                #[cfg(not(target_arch = "wasm32"))]
                GetResultPayload::File(file, _) => {
                    let bytes = file_compression_type.convert_read(file)?;
                    if newline_delimited {
                        let reader =
                            CoercingJsonReader::new(BufReader::new(bytes), Arc::clone(&schema));
                        let arrow_reader = ReaderBuilder::new(schema)
                            .with_batch_size(batch_size)
                            .with_coerce_primitive(true)
                            .build(reader)?;
                        Ok(futures::stream::iter(arrow_reader)
                            .map(|r| r.map_err(Into::into))
                            .boxed())
                    } else {
                        let ndjson_reader = JsonArrayToNdjsonReader::with_capacity(
                            bytes,
                            JSON_CONVERTER_BUFFER_SIZE,
                        );
                        let reader = CoercingJsonReader::new(ndjson_reader, Arc::clone(&schema));
                        let arrow_reader = ReaderBuilder::new(schema)
                            .with_batch_size(batch_size)
                            .with_coerce_primitive(true)
                            .build(reader)?;
                        Ok(futures::stream::iter(arrow_reader)
                            .map(|r| r.map_err(Into::into))
                            .boxed())
                    }
                }
                GetResultPayload::Stream(s) => {
                    if newline_delimited {
                        let s = s.map_err(DataFusionError::from);
                        let decoder = builder.build_decoder()?;
                        let input = file_compression_type.convert_stream(s.boxed())?.fuse();
                        let input = coerce_ndjson_stream(schema, input.boxed());
                        let stream = deserialize_stream(
                            input,
                            DecoderDeserializer::new(JsonDecoder::new(decoder)),
                        );
                        Ok(stream.map_err(Into::into).boxed())
                    } else {
                        let s = s.map_err(DataFusionError::from);
                        let decompressed_stream =
                            file_compression_type.convert_stream(s.boxed())?;
                        let (byte_tx, byte_rx) =
                            tokio::sync::mpsc::channel::<Bytes>(CHANNEL_BUFFER_SIZE);
                        let (result_tx, result_rx) = tokio::sync::mpsc::channel(2);
                        let error_tx = result_tx.clone();

                        let read_task = SpawnedTask::spawn(async move {
                            tokio::pin!(decompressed_stream);
                            while let Some(chunk) = decompressed_stream.next().await {
                                match chunk {
                                    Ok(bytes) => {
                                        if byte_tx.send(bytes).await.is_err() {
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        let _ = error_tx
                                            .send(Err(ArrowError::ExternalError(Box::new(e))))
                                            .await;
                                        break;
                                    }
                                }
                            }
                        });

                        let parse_schema = Arc::clone(&schema);
                        let parse_task = SpawnedTask::spawn_blocking(move || {
                            let channel_reader = ChannelReader::new(byte_rx);
                            let mut ndjson_reader = JsonArrayToNdjsonReader::with_capacity(
                                channel_reader,
                                JSON_CONVERTER_BUFFER_SIZE,
                            );
                            let reader =
                                CoercingJsonReader::new(&mut ndjson_reader, parse_schema.clone());

                            match ReaderBuilder::new(parse_schema)
                                .with_batch_size(batch_size)
                                .with_coerce_primitive(true)
                                .build(reader)
                            {
                                Ok(arrow_reader) => {
                                    for batch_result in arrow_reader {
                                        if result_tx.blocking_send(batch_result).is_err() {
                                            break;
                                        }
                                    }
                                }
                                Err(e) => {
                                    let _ = result_tx.blocking_send(Err(e));
                                }
                            }

                            if let Err(e) = ndjson_reader.validate_complete() {
                                let _ = result_tx
                                    .blocking_send(Err(ArrowError::JsonError(e.to_string())));
                            }
                        });

                        let stream = JsonArrayStream {
                            inner: ReceiverStream::new(result_rx),
                            _read_task: read_task,
                            _parse_task: parse_task,
                        };

                        Ok(stream.map(|r| r.map_err(Into::into)).boxed())
                    }
                }
            }
        }))
    }
}

#[derive(Debug)]
struct JsonDecoder {
    inner: datafusion::arrow::json::reader::Decoder,
}

impl JsonDecoder {
    fn new(decoder: datafusion::arrow::json::reader::Decoder) -> Self {
        Self { inner: decoder }
    }
}

impl Decoder for JsonDecoder {
    fn decode(&mut self, buf: &[u8]) -> std::result::Result<usize, ArrowError> {
        self.inner.decode(buf)
    }

    fn flush(&mut self) -> std::result::Result<Option<RecordBatch>, ArrowError> {
        self.inner.flush()
    }

    fn can_flush_early(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::{PartitionedFile, TableSchema};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};

    use super::*;

    #[tokio::test]
    async fn json_source_reads_objects_and_arrays_as_strings() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let store = Arc::new(InMemory::new());
        let path = Path::from("events.json");
        store
            .put(
                &path,
                PutPayload::from(concat!(
                    "{\"id\": 1, \"payload\": {\"state\": \"WAITING\"}}\n",
                    "{\"id\": 2, \"payload\": \"plain text\"}\n",
                    "{\"id\": 3, \"payload\": [1, 2]}\n",
                    "{\"id\": 4, \"payload\": null}\n",
                )),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let ctx = SessionContext::new();
        let url = ObjectStoreUrl::parse("memory://")?;
        ctx.register_object_store(url.as_ref(), store);

        let source = JsonSource::new(TableSchema::from(Arc::clone(&schema)));
        let config = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file(PartitionedFile::new(path.to_string(), 0))
            .build();
        let plan = DataSourceExec::from_data_source(config);
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        let payload = batches[0].column(1).as_string::<i32>();
        assert_eq!(payload.value(0), "{\"state\": \"WAITING\"}");
        assert_eq!(payload.value(1), "plain text");
        assert_eq!(payload.value(2), "[1, 2]");
        assert!(payload.is_null(3));
        Ok(())
    }

    #[tokio::test]
    async fn json_source_keeps_typed_columns_and_plain_strings() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let dir = tempfile::tempdir().map_err(|e| DataFusionError::External(Box::new(e)))?;
        let file_path = dir.path().join("events.json");
        std::fs::write(
            &file_path,
            concat!(
                "{\"id\": 1, \"payload\": \"alpha\"}\n",
                "{\"id\": 2, \"payload\": \"beta\"}\n",
            ),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let ctx = SessionContext::new();
        let url = ObjectStoreUrl::parse("file://")?;
        ctx.register_object_store(
            url.as_ref(),
            Arc::new(object_store::local::LocalFileSystem::new()),
        );

        let source = JsonSource::new(TableSchema::from(Arc::clone(&schema)));
        let config = FileScanConfigBuilder::new(url, Arc::new(source))
            .with_file(PartitionedFile::new(
                file_path.to_string_lossy().into_owned(),
                0,
            ))
            .build();
        let plan = DataSourceExec::from_data_source(config);
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            2
        );
        let ids = batches[0]
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int32Type>();
        let payload = batches[0].column(1).as_string::<i32>();
        assert_eq!(ids.value(0), 1);
        assert_eq!(payload.value(0), "alpha");
        assert_eq!(ids.value(1), 2);
        assert_eq!(payload.value(1), "beta");
        Ok(())
    }
}
