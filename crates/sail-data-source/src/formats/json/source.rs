// SPDX-License-Identifier: Apache-2.0

//! Execution plan for reading JSON files (line-delimited and array formats)

use std::io::BufReader;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{Array, ArrayRef, PrimitiveBuilder, RecordBatch, StringArray};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Date64Type, FieldRef, SchemaRef, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow::error::ArrowError;
use arrow::json::ReaderBuilder;
use arrow::json::reader::{ArrayDecoder, DecoderContext, DecoderFactory, Tape, TapeElement};
use datafusion::common::runtime::SpawnedTask;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_common::error::{DataFusionError, Result};
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::TreeNodeRecursion;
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
use sail_common::datetime::calendar::{MILLIS_PER_DAY, ticks_per_second};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseError, TimestampParseOptions, parse_date_string,
    parse_iso_timestamp_ticks_with_cache,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::session::time_zone::QueryStartTimestamp;
use tokio_stream::wrappers::ReceiverStream;

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-json/src/source.rs

/// Channel buffer size for streaming JSON array processing.
/// With ~128KB average chunk size, 128 chunks ≈ 16MB buffer.
const CHANNEL_BUFFER_SIZE: usize = 128;

/// Buffer size for JsonArrayToNdjsonReader (2MB each, 4MB total for input+output)
const JSON_CONVERTER_BUFFER_SIZE: usize = 2 * 1024 * 1024;

// ============================================================================
// JsonArrayStream - Custom stream wrapper to hold SpawnedTask handles
// ============================================================================

/// A stream wrapper that holds SpawnedTask handles to keep them alive
/// until the stream is fully consumed or dropped.
///
/// This ensures cancel-safety: when the stream is dropped, the tasks
/// are properly aborted via SpawnedTask's Drop implementation.
struct JsonArrayStream {
    inner: ReceiverStream<std::result::Result<RecordBatch, arrow::error::ArrowError>>,
    /// Task that reads from object store and sends bytes to channel.
    /// Kept alive until stream is consumed or dropped.
    _read_task: SpawnedTask<()>,
    /// Task that parses JSON and sends RecordBatches.
    /// Kept alive until stream is consumed or dropped.
    _parse_task: SpawnedTask<()>,
}

impl Stream for JsonArrayStream {
    type Item = std::result::Result<RecordBatch, arrow::error::ArrowError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}
// ============================================================================
// JsonOpener and JsonSource
// ============================================================================

/// A [`FileOpener`] that opens a JSON file and yields a [`FileOpenFuture`]
pub struct JsonOpener {
    batch_size: usize,
    projected_schema: SchemaRef,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
    /// When `true` (default), expects newline-delimited JSON (NDJSON).
    /// When `false`, expects JSON array format `[{...}, {...}]`.
    newline_delimited: bool,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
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
            session_tz: SparkTimeZone::UTC,
            query_start_utc_micros: QueryStartTimestamp::now().utc_micros(),
        }
    }

    fn make_reader_builder(
        schema: SchemaRef,
        batch_size: usize,
        session_tz: SparkTimeZone,
        query_start_utc_micros: i64,
    ) -> ReaderBuilder {
        ReaderBuilder::new(schema)
            .with_batch_size(batch_size)
            // Spark defaults to PERMISSIVE mode for JSON reads (`JacksonParser.scala` +
            // `FailureSafeParser.scala`), producing NULL for fields whose JSON token does not
            // match the declared column type while preserving the rest of the row.
            .with_ignore_type_conflicts(true)
            .with_decoder_factory(Arc::new(SparkTimestampDecoderFactory::new(
                session_tz,
                query_start_utc_micros,
            )))
    }
}

/// JsonSource holds the extra configuration that is necessary for [`JsonOpener`]
#[derive(Debug, Clone)]
pub struct JsonSource {
    table_schema: TableSchema,
    batch_size: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    projection: SplitProjection,
    /// When `true` (default), expects newline-delimited JSON (NDJSON).
    /// When `false`, expects JSON array format `[{...}, {...}]`.
    newline_delimited: bool,
    session_timezone: Option<Arc<str>>,
    query_start: Option<QueryStartTimestamp>,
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
            session_timezone: None,
            query_start: None,
        }
    }

    /// Set the batch size for reading JSON records.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = Some(batch_size);
        self
    }

    /// Set whether to read as newline-delimited JSON.
    ///
    /// When `true` (default), expects newline-delimited format.
    /// When `false`, expects JSON array format `[{...}, {...}]`.
    pub fn with_newline_delimited(mut self, newline_delimited: bool) -> Self {
        self.newline_delimited = newline_delimited;
        self
    }

    /// Set the Spark session time zone used for parsing timezone-aware timestamps.
    pub fn with_session_timezone(mut self, tz: Option<Arc<str>>) -> Self {
        self.session_timezone = tz;
        self
    }

    /// Set the query start timestamp used for time-only strings.
    pub fn with_query_start(mut self, query_start: Option<QueryStartTimestamp>) -> Self {
        self.query_start = query_start;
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
            DataFusionError::Internal("Batch size must be set before creating opener".to_string())
        })?;
        let session_tz = match self.session_timezone.as_deref() {
            Some(tz) => SparkTimeZone::parse(tz)
                .map_err(|e| DataFusionError::Configuration(e.to_string()))?,
            None => SparkTimeZone::UTC,
        };
        let query_start_utc_micros = self
            .query_start
            .unwrap_or_else(QueryStartTimestamp::now)
            .utc_micros();

        let mut opener = Arc::new(JsonOpener {
            batch_size,
            projected_schema,
            file_compression_type: base_config.file_compression_type,
            object_store,
            newline_delimited: self.newline_delimited,
            session_tz,
            query_start_utc_micros,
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
        let session_tz = self.session_tz;
        let query_start_utc_micros = self.query_start_utc_micros;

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

                let decoder = Self::make_reader_builder(
                    schema,
                    batch_size,
                    session_tz,
                    query_start_utc_micros,
                )
                .build_decoder()?;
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
                        let arrow_reader = Self::make_reader_builder(
                            schema,
                            batch_size,
                            session_tz,
                            query_start_utc_micros,
                        )
                        .build(reader)?;

                        Ok(futures::stream::iter(arrow_reader)
                            .map(|r| r.map_err(Into::into))
                            .boxed())
                    } else {
                        // JSON array format: wrap with streaming converter
                        let ndjson_reader = JsonArrayToNdjsonReader::with_capacity(
                            bytes,
                            JSON_CONVERTER_BUFFER_SIZE,
                        );
                        let arrow_reader = Self::make_reader_builder(
                            schema,
                            batch_size,
                            session_tz,
                            query_start_utc_micros,
                        )
                        .build(ndjson_reader)?;

                        Ok(futures::stream::iter(arrow_reader)
                            .map(|r| r.map_err(Into::into))
                            .boxed())
                    }
                }
                GetResultPayload::Stream(s) => {
                    if newline_delimited {
                        // Newline-delimited JSON (NDJSON) streaming reader
                        let s = s.map_err(DataFusionError::from);
                        let decoder = Self::make_reader_builder(
                            schema,
                            batch_size,
                            session_tz,
                            query_start_utc_micros,
                        )
                        .build_decoder()?;
                        let input = file_compression_type.convert_stream(s.boxed())?.fuse();
                        let stream = deserialize_stream(
                            input,
                            DecoderDeserializer::new(JsonDecoder::new(decoder)),
                        );
                        Ok(stream.map_err(Into::into).boxed())
                    } else {
                        // JSON array format: streaming conversion with channel-based byte transfer
                        //
                        // Architecture:
                        // 1. Async task reads from object store stream, decompresses, sends to channel
                        // 2. Blocking task receives bytes, converts JSON array to NDJSON, parses to Arrow
                        // 3. RecordBatches are sent back via another channel
                        //
                        // Memory budget (~32MB):
                        // - sync_channel: CHANNEL_BUFFER_SIZE chunks (~16MB)
                        // - JsonArrayToNdjsonReader: 2 × JSON_CONVERTER_BUFFER_SIZE (~4MB)
                        // - Arrow JsonReader internal buffer (~8MB)
                        // - Miscellaneous (~4MB)

                        let s = s.map_err(DataFusionError::from);
                        let decompressed_stream =
                            file_compression_type.convert_stream(s.boxed())?;

                        // Channel for bytes: async producer -> blocking consumer
                        // Uses tokio::sync::mpsc so the async send never blocks a
                        // tokio worker thread; the consumer calls blocking_recv()
                        // inside spawn_blocking.
                        let (byte_tx, byte_rx) =
                            tokio::sync::mpsc::channel::<bytes::Bytes>(CHANNEL_BUFFER_SIZE);

                        // Channel for results: sync producer -> async consumer
                        let (result_tx, result_rx) = tokio::sync::mpsc::channel(2);
                        let error_tx = result_tx.clone();

                        // Async task: read from object store stream and send bytes to channel
                        // Store the SpawnedTask to keep it alive until stream is dropped
                        let read_task = SpawnedTask::spawn(async move {
                            tokio::pin!(decompressed_stream);
                            while let Some(chunk) = decompressed_stream.next().await {
                                match chunk {
                                    Ok(bytes) => {
                                        if byte_tx.send(bytes).await.is_err() {
                                            break; // Consumer dropped
                                        }
                                    }
                                    Err(e) => {
                                        let _ = error_tx
                                            .send(Err(arrow::error::ArrowError::ExternalError(
                                                Box::new(e),
                                            )))
                                            .await;
                                        break;
                                    }
                                }
                            }
                            // byte_tx dropped here, signals EOF to ChannelReader
                        });

                        // Blocking task: receive bytes from channel and parse JSON
                        // Store the SpawnedTask to keep it alive until stream is dropped
                        let parse_task = SpawnedTask::spawn_blocking(move || {
                            let channel_reader = ChannelReader::new(byte_rx);
                            let mut ndjson_reader = JsonArrayToNdjsonReader::with_capacity(
                                channel_reader,
                                JSON_CONVERTER_BUFFER_SIZE,
                            );

                            match Self::make_reader_builder(
                                schema,
                                batch_size,
                                session_tz,
                                query_start_utc_micros,
                            )
                            .build(&mut ndjson_reader)
                            {
                                Ok(arrow_reader) => {
                                    for batch_result in arrow_reader {
                                        if result_tx.blocking_send(batch_result).is_err() {
                                            break; // Receiver dropped
                                        }
                                    }
                                }
                                Err(e) => {
                                    let _ = result_tx.blocking_send(Err(e));
                                }
                            }

                            // Validate the JSON array was properly formed
                            if let Err(e) = ndjson_reader.validate_complete() {
                                let _ = result_tx.blocking_send(Err(
                                    arrow::error::ArrowError::JsonError(e.to_string()),
                                ));
                            }
                            // result_tx dropped here, closes the stream
                        });

                        // Wrap in JsonArrayStream to keep tasks alive until stream is consumed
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

#[derive(Debug, Clone, Copy)]
enum SparkTemporalParseKind {
    TimestampLtz(TimeUnit),
    TimestampNtz(TimeUnit),
    Date32,
    Date64,
}

impl SparkTemporalParseKind {
    fn from_data_type(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Timestamp(unit, Some(_)) => Some(Self::TimestampLtz(*unit)),
            DataType::Timestamp(unit, None) => Some(Self::TimestampNtz(*unit)),
            DataType::Date32 => Some(Self::Date32),
            DataType::Date64 => Some(Self::Date64),
            _ => None,
        }
    }
}

#[inline]
fn timestamp_parse_options(
    is_ltz: bool,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
) -> TimestampParseOptions {
    if is_ltz {
        TimestampParseOptions {
            allow_tz_for_ntz: false,
            allow_just_time: true,
            just_time_date_days: session_tz.current_date_days(query_start_utc_micros),
            now_utc_micros: Some(query_start_utc_micros),
        }
    } else {
        TimestampParseOptions {
            allow_tz_for_ntz: false,
            allow_just_time: false,
            just_time_date_days: None,
            now_utc_micros: None,
        }
    }
}

fn format_parse_error(s: &str, data_type: &DataType, err: TimestampParseError) -> String {
    match err {
        TimestampParseError::Overflow => {
            format!("timestamp \"{s}\" overflows {data_type}")
        }
        TimestampParseError::InvalidTimeZone(tz) => {
            format!("invalid timezone \"{tz}\" in \"{s}\" for {data_type}")
        }
        TimestampParseError::InvalidSyntax => {
            format!("failed to parse \"{s}\" as {data_type}")
        }
    }
}

#[inline]
fn parse_date64_str(s: &str) -> Option<i64> {
    parse_date_string(s).and_then(|days| i64::from(days).checked_mul(MILLIS_PER_DAY))
}

#[derive(Debug, Clone)]
struct SparkTimestampDecoderFactory {
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
}

impl SparkTimestampDecoderFactory {
    fn new(session_tz: SparkTimeZone, query_start_utc_micros: i64) -> Self {
        Self {
            session_tz,
            query_start_utc_micros,
        }
    }
}

impl DecoderFactory for SparkTimestampDecoderFactory {
    fn make_default_decoder(
        &self,
        ctx: &DecoderContext,
        field: &FieldRef,
        _is_nullable: bool,
    ) -> std::result::Result<Option<Box<dyn ArrayDecoder>>, ArrowError> {
        let Some(kind) = SparkTemporalParseKind::from_data_type(field.data_type()) else {
            return Ok(None);
        };
        let session_tz = match kind {
            SparkTemporalParseKind::TimestampLtz(_) => self.session_tz,
            SparkTemporalParseKind::TimestampNtz(_)
            | SparkTemporalParseKind::Date32
            | SparkTemporalParseKind::Date64 => SparkTimeZone::UTC,
        };
        Ok(Some(Box::new(SparkTimestampDecoder {
            data_type: field.data_type().clone(),
            kind,
            session_tz,
            query_start_utc_micros: self.query_start_utc_micros,
            ignore_type_conflicts: ctx.ignore_type_conflicts(),
            parse_cache: TimestampParseCache::default(),
        })))
    }
}

struct SparkTimestampDecoder {
    data_type: DataType,
    kind: SparkTemporalParseKind,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
    ignore_type_conflicts: bool,
    parse_cache: TimestampParseCache,
}

impl SparkTimestampDecoder {
    fn decode_timestamp_typed<P: ArrowTimestampType>(
        &mut self,
        tape: &Tape<'_>,
        pos: &[u32],
        is_ltz: bool,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let mut builder =
            PrimitiveBuilder::<P>::with_capacity(pos.len()).with_data_type(self.data_type.clone());
        let opts = timestamp_parse_options(is_ltz, self.session_tz, self.query_start_utc_micros);
        let tps = ticks_per_second(P::UNIT);
        for &p in pos {
            let value = match tape.get(p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    parse_iso_timestamp_ticks_with_cache(
                        s,
                        P::UNIT,
                        is_ltz,
                        &self.session_tz,
                        opts,
                        &mut self.parse_cache,
                    )
                    .map_err(|e| ArrowError::JsonError(format_parse_error(s, &self.data_type, e)))
                }
                // Per Spark `JacksonParser.scala:377, 381-425`, JSON integer epoch seconds apply
                // strictly to `Timestamp(_, Some(_))` (LTZ); NTZ accepts strings only.
                TapeElement::Number(idx) if is_ltz => {
                    let s = tape.get_string(idx);
                    s.parse::<i64>()
                        .ok()
                        .and_then(|secs| secs.checked_mul(tps))
                        .ok_or_else(|| {
                            ArrowError::JsonError(format!(
                                "failed to parse {s} as {}",
                                self.data_type
                            ))
                        })
                }
                TapeElement::I32(v) if is_ltz => i64::from(v).checked_mul(tps).ok_or_else(|| {
                    ArrowError::JsonError(format!("failed to parse {v} as {}", self.data_type))
                }),
                TapeElement::I64(high) if is_ltz => {
                    match p.checked_add(1).map(|next| tape.get(next)) {
                        Some(TapeElement::I32(low)) => {
                            let secs = (i64::from(high) << 32) | i64::from(low as u32);
                            secs.checked_mul(tps).ok_or_else(|| {
                                ArrowError::JsonError(format!(
                                    "failed to parse {secs} as {}",
                                    self.data_type
                                ))
                            })
                        }
                        _ => Err(tape.error(p, "timestamp")),
                    }
                }
                _ => Err(tape.error(
                    p,
                    if is_ltz {
                        "timestamp"
                    } else {
                        "timestamp string"
                    },
                )),
            };

            match value {
                Ok(v) => builder.append_value(v),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }
        Ok(Arc::new(builder.finish()))
    }

    fn decode_date32(
        &self,
        tape: &Tape<'_>,
        pos: &[u32],
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(pos.len());
        for &p in pos {
            let value = match tape.get(p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    parse_date_string(s).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse \"{s}\" as Date32"))
                    })
                }
                _ => Err(tape.error(p, "date string")),
            };
            match value {
                Ok(v) => builder.append_value(v),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }
        Ok(Arc::new(builder.finish()))
    }

    fn decode_date64(
        &self,
        tape: &Tape<'_>,
        pos: &[u32],
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let mut builder = PrimitiveBuilder::<Date64Type>::with_capacity(pos.len());
        for &p in pos {
            let value = match tape.get(p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    parse_date64_str(s).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse \"{s}\" as Date64"))
                    })
                }
                _ => Err(tape.error(p, "date string")),
            };
            match value {
                Ok(v) => builder.append_value(v),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

impl ArrayDecoder for SparkTimestampDecoder {
    fn decode(
        &mut self,
        tape: &Tape<'_>,
        pos: &[u32],
    ) -> std::result::Result<ArrayRef, ArrowError> {
        match self.kind {
            SparkTemporalParseKind::TimestampLtz(TimeUnit::Second) => {
                self.decode_timestamp_typed::<TimestampSecondType>(tape, pos, true)
            }
            SparkTemporalParseKind::TimestampLtz(TimeUnit::Millisecond) => {
                self.decode_timestamp_typed::<TimestampMillisecondType>(tape, pos, true)
            }
            SparkTemporalParseKind::TimestampLtz(TimeUnit::Microsecond) => {
                self.decode_timestamp_typed::<TimestampMicrosecondType>(tape, pos, true)
            }
            SparkTemporalParseKind::TimestampLtz(TimeUnit::Nanosecond) => {
                self.decode_timestamp_typed::<TimestampNanosecondType>(tape, pos, true)
            }
            SparkTemporalParseKind::TimestampNtz(TimeUnit::Second) => {
                self.decode_timestamp_typed::<TimestampSecondType>(tape, pos, false)
            }
            SparkTemporalParseKind::TimestampNtz(TimeUnit::Millisecond) => {
                self.decode_timestamp_typed::<TimestampMillisecondType>(tape, pos, false)
            }
            SparkTemporalParseKind::TimestampNtz(TimeUnit::Microsecond) => {
                self.decode_timestamp_typed::<TimestampMicrosecondType>(tape, pos, false)
            }
            SparkTemporalParseKind::TimestampNtz(TimeUnit::Nanosecond) => {
                self.decode_timestamp_typed::<TimestampNanosecondType>(tape, pos, false)
            }
            SparkTemporalParseKind::Date32 => self.decode_date32(tape, pos),
            SparkTemporalParseKind::Date64 => self.decode_date64(tape, pos),
        }
    }
}

fn parse_timestamp_string_array_typed<P: ArrowTimestampType>(
    strings: &StringArray,
    target_type: &DataType,
    is_ltz: bool,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
    parse_cache: &mut TimestampParseCache,
) -> std::result::Result<ArrayRef, ArrowError> {
    let mut builder =
        PrimitiveBuilder::<P>::with_capacity(strings.len()).with_data_type(target_type.clone());
    let opts = timestamp_parse_options(is_ltz, session_tz, query_start_utc_micros);
    for value in strings.iter() {
        match value {
            None => builder.append_null(),
            Some(s) => {
                let ticks = parse_iso_timestamp_ticks_with_cache(
                    s,
                    P::UNIT,
                    is_ltz,
                    &session_tz,
                    opts,
                    parse_cache,
                )
                .map_err(|e| ArrowError::ParseError(format_parse_error(s, target_type, e)))?;
                builder.append_value(ticks);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Parses a UTF-8 string array into one of the 4 Spark temporal Arrow types
/// (`Timestamp(_, Some(_))`, `Timestamp(_, None)`, `Date32`, or `Date64`).
/// Shared by CSV and JSON readers for 1-to-1 temporal parsing symmetry.
pub(crate) fn parse_spark_temporal_string_array(
    strings: &StringArray,
    target_type: &DataType,
    session_tz: SparkTimeZone,
    query_start_utc_micros: i64,
    parse_cache: &mut TimestampParseCache,
) -> std::result::Result<ArrayRef, ArrowError> {
    let Some(kind) = SparkTemporalParseKind::from_data_type(target_type) else {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Expected Spark temporal type, got {target_type}"
        )));
    };
    match kind {
        SparkTemporalParseKind::TimestampLtz(TimeUnit::Second) => {
            parse_timestamp_string_array_typed::<TimestampSecondType>(
                strings,
                target_type,
                true,
                session_tz,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampLtz(TimeUnit::Millisecond) => {
            parse_timestamp_string_array_typed::<TimestampMillisecondType>(
                strings,
                target_type,
                true,
                session_tz,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampLtz(TimeUnit::Microsecond) => {
            parse_timestamp_string_array_typed::<TimestampMicrosecondType>(
                strings,
                target_type,
                true,
                session_tz,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampLtz(TimeUnit::Nanosecond) => {
            parse_timestamp_string_array_typed::<TimestampNanosecondType>(
                strings,
                target_type,
                true,
                session_tz,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampNtz(TimeUnit::Second) => {
            parse_timestamp_string_array_typed::<TimestampSecondType>(
                strings,
                target_type,
                false,
                SparkTimeZone::UTC,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampNtz(TimeUnit::Millisecond) => {
            parse_timestamp_string_array_typed::<TimestampMillisecondType>(
                strings,
                target_type,
                false,
                SparkTimeZone::UTC,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampNtz(TimeUnit::Microsecond) => {
            parse_timestamp_string_array_typed::<TimestampMicrosecondType>(
                strings,
                target_type,
                false,
                SparkTimeZone::UTC,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::TimestampNtz(TimeUnit::Nanosecond) => {
            parse_timestamp_string_array_typed::<TimestampNanosecondType>(
                strings,
                target_type,
                false,
                SparkTimeZone::UTC,
                query_start_utc_micros,
                parse_cache,
            )
        }
        SparkTemporalParseKind::Date32 => {
            let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(strings.len());
            for value in strings.iter() {
                match value {
                    None => builder.append_null(),
                    Some(s) => {
                        let days = parse_date_string(s).ok_or_else(|| {
                            ArrowError::ParseError(format!("failed to parse \"{s}\" as Date32"))
                        })?;
                        builder.append_value(days);
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        SparkTemporalParseKind::Date64 => {
            let mut builder = PrimitiveBuilder::<Date64Type>::with_capacity(strings.len());
            for value in strings.iter() {
                match value {
                    None => builder.append_null(),
                    Some(s) => {
                        let millis = parse_date64_str(s).ok_or_else(|| {
                            ArrowError::ParseError(format!("failed to parse \"{s}\" as Date64"))
                        })?;
                        builder.append_value(millis);
                    }
                }
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}
