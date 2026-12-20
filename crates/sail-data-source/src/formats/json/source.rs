// SPDX-License-Identifier: Apache-2.0

use std::io::BufReader;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::array::{
    ArrayRef, Int64Builder, NullBufferBuilder, RecordBatch, StringBuilder, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::arrow::json::reader::{
    ArrayDecoder, DecoderContext, DecoderFactory, Tape, TapeElement,
};
use datafusion::common::runtime::SpawnedTask;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExprs;
use datafusion::physical_plan::{PhysicalExpr, apply_expression_roots};
use datafusion_common::error::{DataFusionError, Result};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{exec_datafusion_err, internal_datafusion_err};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{DecoderDeserializer, deserialize_stream};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema, as_file_source};
use datafusion_datasource_json::file_format::JsonDecoder;
use datafusion_datasource_json::utils::{ChannelReader, JsonArrayToNdjsonReader};
use futures::{Stream, StreamExt, TryStreamExt};
use object_store::{GetOptions, GetResultPayload, ObjectStore};
use tokio_stream::wrappers::ReceiverStream;

pub(crate) const SAIL_JSON_TEMPORAL_METADATA_KEY: &str = "sail.json.temporal";
pub(crate) const SAIL_JSON_TEMPORAL_LTZ: &str = "ltz";
pub(crate) const SAIL_JSON_TEMPORAL_LTZ_STRICT: &str = "ltz_strict";
pub(crate) const SAIL_JSON_TEMPORAL_STRING: &str = "str";
pub(crate) const SAIL_JSON_TEMPORAL_STRING_STRICT: &str = "str_strict";

pub(crate) fn json_temporal_ltz_fields() -> Fields {
    Fields::from(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("epoch_s", DataType::Int64, true),
    ])
}

pub(crate) fn json_temporal_ltz_data_type() -> DataType {
    DataType::Struct(json_temporal_ltz_fields())
}

pub(crate) fn is_json_temporal_ltz_field(field: &Field) -> bool {
    matches!(
        field
            .metadata()
            .get(SAIL_JSON_TEMPORAL_METADATA_KEY)
            .map(String::as_str),
        Some(SAIL_JSON_TEMPORAL_LTZ | SAIL_JSON_TEMPORAL_LTZ_STRICT)
    )
}

#[derive(Debug)]
struct SailJsonDecoderFactory;

impl DecoderFactory for SailJsonDecoderFactory {
    fn make_default_decoder(
        &self,
        _ctx: &DecoderContext,
        field: &FieldRef,
        _is_nullable: bool,
    ) -> std::result::Result<Option<Box<dyn ArrayDecoder>>, ArrowError> {
        match field
            .metadata()
            .get(SAIL_JSON_TEMPORAL_METADATA_KEY)
            .map(String::as_str)
        {
            Some(SAIL_JSON_TEMPORAL_LTZ) => Ok(Some(Box::new(JsonTimestampLtzDecoder {
                fields: json_temporal_ltz_fields(),
                strict: false,
            }))),
            Some(SAIL_JSON_TEMPORAL_LTZ_STRICT) => Ok(Some(Box::new(JsonTimestampLtzDecoder {
                fields: json_temporal_ltz_fields(),
                strict: true,
            }))),
            Some(SAIL_JSON_TEMPORAL_STRING) => {
                Ok(Some(Box::new(JsonTemporalStringDecoder { strict: false })))
            }
            Some(SAIL_JSON_TEMPORAL_STRING_STRICT) => {
                Ok(Some(Box::new(JsonTemporalStringDecoder { strict: true })))
            }
            _ => Ok(None),
        }
    }
}

/// Decodes Spark JSON `DATE`, `TIMESTAMP_NTZ`, and `TIME` fields as `Utf8`:
/// - Non-empty JSON strings are passed through to Sail's temporal UDFs.
/// - `null` (and absent object fields) decode to `NULL`.
/// - Empty JSON strings `""` and non-string JSON tokens decode to `NULL` in `PERMISSIVE` mode
///   (`strict == false`) and return a JSON parse error in `FAILFAST` / `DROPMALFORMED` mode
///   (`strict == true`), matching Spark 4.3 `JacksonParser`.
struct JsonTemporalStringDecoder {
    strict: bool,
}

impl ArrayDecoder for JsonTemporalStringDecoder {
    fn decode(
        &mut self,
        tape: &Tape<'_>,
        pos: &[u32],
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let mut builder = StringBuilder::with_capacity(pos.len(), pos.len().saturating_mul(16));
        for &p in pos {
            match tape.get(p) {
                TapeElement::Null => builder.append_null(),
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    if s.is_empty() {
                        if self.strict {
                            return Err(tape.error(p, "non-empty temporal string"));
                        }
                        builder.append_null();
                    } else {
                        builder.append_value(s);
                    }
                }
                _ if self.strict => return Err(tape.error(p, "string")),
                _ => builder.append_null(),
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

/// Decodes Spark JSON `TIMESTAMP_LTZ` fields into `Struct<s: Utf8, epoch_s: Int64>`:
/// - Non-empty JSON strings populate `s` (for parsing with `timestampFormat` + `timeZone`).
/// - Integer JSON numbers (`VALUE_NUMBER_INT` fitting in `i64`) populate `epoch_s` (epoch seconds,
///   matching Spark 4.3 `JacksonParser.scala:380-381`).
/// - `null` (and absent object fields) decode to `NULL`.
/// - Float JSON tokens (`1.5`, `1.0`, `1e6`), out-of-range integers, empty strings `""`,
///   booleans, arrays, and objects decode to `NULL` in `PERMISSIVE` mode (`strict == false`) and
///   return a JSON parse error in `FAILFAST` / `DROPMALFORMED` mode (`strict == true`).
struct JsonTimestampLtzDecoder {
    fields: Fields,
    strict: bool,
}

impl ArrayDecoder for JsonTimestampLtzDecoder {
    fn decode(
        &mut self,
        tape: &Tape<'_>,
        pos: &[u32],
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let len = pos.len();
        let mut s_builder = StringBuilder::with_capacity(len, len.saturating_mul(16));
        let mut epoch_builder = Int64Builder::with_capacity(len);
        let mut nulls = NullBufferBuilder::new(len);

        for &p in pos {
            match tape.get(p) {
                TapeElement::Null => {
                    s_builder.append_null();
                    epoch_builder.append_null();
                    nulls.append_null();
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    if s.is_empty() {
                        if self.strict {
                            return Err(tape.error(p, "non-empty timestamp string"));
                        }
                        s_builder.append_null();
                        epoch_builder.append_null();
                        nulls.append_null();
                    } else {
                        s_builder.append_value(s);
                        epoch_builder.append_null();
                        nulls.append_non_null();
                    }
                }
                TapeElement::Number(idx) => {
                    let num_str = tape.get_string(idx);
                    if let Ok(epoch_s) = num_str.parse::<i64>() {
                        s_builder.append_null();
                        epoch_builder.append_value(epoch_s);
                        nulls.append_non_null();
                    } else if self.strict {
                        return Err(tape.error(p, "timestamp string or 64-bit integer"));
                    } else {
                        s_builder.append_null();
                        epoch_builder.append_null();
                        nulls.append_null();
                    }
                }
                TapeElement::I32(v) => {
                    s_builder.append_null();
                    epoch_builder.append_value(i64::from(v));
                    nulls.append_non_null();
                }
                TapeElement::I64(high) => match tape.get(p.saturating_add(1)) {
                    TapeElement::I32(low) => {
                        let v = (i64::from(high) << 32) | i64::from(low as u32);
                        s_builder.append_null();
                        epoch_builder.append_value(v);
                        nulls.append_non_null();
                    }
                    _ if self.strict => {
                        return Err(tape.error(p, "timestamp string or 64-bit integer"));
                    }
                    _ => {
                        s_builder.append_null();
                        epoch_builder.append_null();
                        nulls.append_null();
                    }
                },
                _ if self.strict => {
                    return Err(tape.error(p, "timestamp string or 64-bit integer"));
                }
                _ => {
                    s_builder.append_null();
                    epoch_builder.append_null();
                    nulls.append_null();
                }
            }
        }

        let array = StructArray::try_new_with_length(
            self.fields.clone(),
            vec![
                Arc::new(s_builder.finish()),
                Arc::new(epoch_builder.finish()),
            ],
            nulls.finish(),
            len,
        )?;
        Ok(Arc::new(array))
    }
}

fn json_reader_builder(schema: SchemaRef, batch_size: usize) -> ReaderBuilder {
    ReaderBuilder::new(schema)
        .with_batch_size(batch_size)
        .with_decoder_factory(Arc::new(SailJsonDecoderFactory))
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-json/src/source.rs#L1-L547

/// Channel buffer size for streaming JSON array processing.
/// With ~128KB average chunk size, 128 chunks ≈ 16MB buffer.
const CHANNEL_BUFFER_SIZE: usize = 128;

/// Buffer size for JsonArrayToNdjsonReader (2MB each, 4MB total for input+output)
const JSON_CONVERTER_BUFFER_SIZE: usize = 2 * 1024 * 1024;

/// A stream wrapper that holds SpawnedTask handles to keep them alive
/// until the stream is fully consumed or dropped.
///
/// This ensures cancel-safety: when the stream is dropped, the tasks
/// are properly aborted via SpawnedTask's Drop implementation.
struct JsonArrayStream {
    inner: ReceiverStream<std::result::Result<RecordBatch, ArrowError>>,
    /// Task that reads from object store and sends bytes to channel.
    /// Kept alive until stream is consumed or dropped.
    _read_task: SpawnedTask<()>,
    /// Task that parses JSON and sends RecordBatches.
    /// Kept alive until stream is consumed or dropped.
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

/// A [`FileOpener`] that opens a JSON file and yields a [`FileOpenFuture`]
pub struct JsonOpener {
    batch_size: usize,
    projected_schema: SchemaRef,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
    /// When `true` (default), expects newline-delimited JSON (NDJSON).
    /// When `false`, expects JSON array format `[{...}, {...}]`.
    newline_delimited: bool,
}

impl JsonOpener {
    /// Returns a [`JsonOpener`]
    pub fn new(
        batch_size: usize,
        projected_schema: SchemaRef,
        file_compression_type: FileCompressionType,
        object_store: Arc<dyn ObjectStore>,
        newline_delimited: bool,
    ) -> Self {
        Self {
            batch_size,
            projected_schema,
            file_compression_type,
            object_store,
            newline_delimited,
        }
    }
}

/// JsonSource holds the extra configuration that is necessary for [`JsonOpener`]
#[derive(Clone)]
pub struct JsonSource {
    table_schema: TableSchema,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
    /// When `true` (default), expects newline-delimited JSON (NDJSON).
    /// When `false`, expects JSON array format `[{...}, {...}]`.
    newline_delimited: bool,
}

impl JsonSource {
    /// Initialize a JsonSource with the provided schema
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

    /// Set whether to read as newline-delimited JSON.
    ///
    /// When `true` (default), expects newline-delimited format.
    /// When `false`, expects JSON array format `[{...}, {...}]`.
    pub fn with_newline_delimited(mut self, newline_delimited: bool) -> Self {
        self.newline_delimited = newline_delimited;
        self
    }

    /// Returns whether this source reads newline-delimited JSON.
    pub fn is_newline_delimited(&self) -> bool {
        self.newline_delimited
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
        // Get the projected file schema for JsonOpener
        let file_schema = self.table_schema.file_schema();
        let projected_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);
        let batch_size = self.batch_size.ok_or_else(|| {
            internal_datafusion_err!("Batch size must set before creating opener")
        })?;

        let mut opener = Arc::new(JsonOpener {
            batch_size,
            projected_schema,
            file_compression_type: base_config.file_compression_type,
            object_store,
            newline_delimited: self.newline_delimited,
        }) as Arc<dyn FileOpener>;

        // Wrap with ProjectionOpener
        opener = ProjectionOpener::try_new(
            self.projection.clone(),
            Arc::clone(&opener),
            self.table_schema.file_schema(),
        )?;

        Ok(opener)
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
        let split_projection =
            SplitProjection::new(self.table_schema.file_schema(), &new_projection);
        source.projection = split_projection;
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
}

impl FileOpener for JsonOpener {
    /// Open a partitioned JSON file.
    ///
    /// If `file_meta.range` is `None`, the entire file is opened.
    /// Else `file_meta.range` is `Some(FileRange{start, end})`, which corresponds to the byte range [start, end) within the file.
    ///
    /// Note: `start` or `end` might be in the middle of some lines. In such cases, the following rules
    /// are applied to determine which lines to read:
    /// 1. The first line of the partition is the line in which the index of the first character >= `start`.
    /// 2. The last line of the partition is the line in which the byte at position `end - 1` resides.
    ///
    /// Note: JSON array format does not support range-based scanning.
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let store = Arc::clone(&self.object_store);
        let schema = Arc::clone(&self.projected_schema);
        let batch_size = self.batch_size;
        let file_compression_type = self.file_compression_type.to_owned();
        let newline_delimited = self.newline_delimited;

        // JSON array format requires reading the complete file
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

                let decoder = json_reader_builder(schema, batch_size).build_decoder()?;
                let input = file_compression_type
                    .convert_stream(aligned_stream.boxed())?
                    .fuse();
                let stream =
                    deserialize_stream(input, DecoderDeserializer::new(JsonDecoder::new(decoder)));
                return Ok(stream.map_err(Into::into).boxed());
            }

            // No range specified — read the entire file
            let options = GetOptions::default();
            let result = store.get_opts(location, options).await?;

            match result.payload {
                #[cfg(not(target_arch = "wasm32"))]
                GetResultPayload::File(file, _) => {
                    let bytes = file_compression_type.convert_read(file)?;

                    if newline_delimited {
                        // NDJSON: use BufReader directly
                        let reader = BufReader::new(bytes);
                        let arrow_reader = json_reader_builder(schema, batch_size).build(reader)?;

                        Ok(futures::stream::iter(arrow_reader)
                            .map(|r| r.map_err(Into::into))
                            .boxed())
                    } else {
                        // JSON array format: wrap with streaming converter
                        let ndjson_reader = JsonArrayToNdjsonReader::with_capacity(
                            bytes,
                            JSON_CONVERTER_BUFFER_SIZE,
                        );
                        let arrow_reader =
                            json_reader_builder(schema, batch_size).build(ndjson_reader)?;

                        Ok(futures::stream::iter(arrow_reader)
                            .map(|r| r.map_err(Into::into))
                            .boxed())
                    }
                }
                GetResultPayload::Stream(s) => {
                    if newline_delimited {
                        // Newline-delimited JSON (NDJSON) streaming reader
                        let s = s.map_err(DataFusionError::from);
                        let decoder = json_reader_builder(schema, batch_size).build_decoder()?;
                        let input = file_compression_type.convert_stream(s.boxed())?.fuse();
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
                            tokio::sync::mpsc::channel::<bytes::Bytes>(CHANNEL_BUFFER_SIZE);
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

                        let parse_task = SpawnedTask::spawn_blocking(move || {
                            let channel_reader = ChannelReader::new(byte_rx);
                            let mut ndjson_reader = JsonArrayToNdjsonReader::with_capacity(
                                channel_reader,
                                JSON_CONVERTER_BUFFER_SIZE,
                            );

                            match json_reader_builder(schema, batch_size).build(&mut ndjson_reader)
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
// SPDX-SnippetEnd
