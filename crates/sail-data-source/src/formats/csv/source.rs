// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::io::{BufReader, Read};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::error::ArrowError;
#[cfg(not(target_arch = "wasm32"))]
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
use datafusion::physical_plan::{DisplayFormatType, apply_expression_roots};
use datafusion_common::config::{ConfigOptions, CsvOptions};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_datafusion_err};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{
    BatchDeserializer, Decoder, DecoderDeserializer, DeserializerOutput,
};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{FileRange, PartitionedFile, TableSchema};
use datafusion_expr::Operator;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::{GetOptions, GetResultPayload, ObjectStore};
use regex::Regex;
use sail_function::scalar::json::from_json::FromJsonOptions;

use super::decoder::{CsvInputDecoder, CsvInputReader, decode_csv_input_stream};
use super::projected::{DecoderBatchReader, ProjectedCsvDecoder, ProjectedCsvOptions};
use crate::options::ParseMode;

type CsvBatchReader = Box<dyn Iterator<Item = std::result::Result<RecordBatch, ArrowError>> + Send>;

// A coalesced chunk can contain many batches. Drain it before polling the
// next chunk so the deserializer cannot accumulate an unbounded input queue.
fn decode_csv_batches(
    input: BoxStream<'static, Result<Bytes>>,
    decoder: impl Decoder + 'static,
) -> BoxStream<'static, Result<RecordBatch>> {
    stream::try_unfold(
        (input, DecoderDeserializer::new(decoder)),
        |(mut input, mut decoder)| async move {
            loop {
                match decoder.next()? {
                    DeserializerOutput::RecordBatch(batch) => {
                        return Ok(Some((batch, (input, decoder))));
                    }
                    DeserializerOutput::InputExhausted => return Ok(None),
                    DeserializerOutput::RequiresMoreData => match input.try_next().await? {
                        Some(bytes) => {
                            decoder.digest(bytes);
                        }
                        None => decoder.finish(),
                    },
                }
            }
        },
    )
    .boxed()
}

#[cfg(not(target_arch = "wasm32"))]
fn prefetch_byte_stream(
    mut input: BoxStream<'static, Result<Bytes>>,
) -> BoxStream<'static, Result<Bytes>> {
    const PREFETCH_CHUNKS: usize = 16;
    const COALESCE_BYTES: usize = 256 * 1024;
    if tokio::runtime::Handle::try_current().is_err() {
        return input;
    }
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(PREFETCH_CHUNKS);
    let producer = SpawnedTask::spawn(async move {
        let mut buf = bytes::BytesMut::new();
        while let Some(item) = input.next().await {
            match item {
                Ok(chunk) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    if buf.is_empty() && chunk.len() >= COALESCE_BYTES {
                        if tx.send(Ok(chunk)).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    buf.extend_from_slice(&chunk);
                    if buf.len() >= COALESCE_BYTES {
                        let out = buf.split().freeze();
                        if tx.send(Ok(out)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(err) => {
                    if !buf.is_empty() && tx.send(Ok(buf.split().freeze())).await.is_err() {
                        return;
                    }
                    let _ = tx.send(Err(err)).await;
                    return;
                }
            }
        }
        if !buf.is_empty() {
            let _ = tx.send(Ok(buf.freeze())).await;
        }
    });
    stream::unfold((rx, Some(producer)), |(mut rx, mut producer)| async move {
        match rx.recv().await {
            Some(item) => Some((item, (rx, producer))),
            None => {
                if let Some(handle) = producer.take()
                    && let Err(err) = handle.join().await
                {
                    return Some((
                        Err(DataFusionError::ExecutionJoin(Box::new(err))),
                        (rx, None),
                    ));
                }
                None
            }
        }
    })
    .boxed()
}

#[cfg(target_arch = "wasm32")]
fn prefetch_byte_stream(
    input: BoxStream<'static, Result<Bytes>>,
) -> BoxStream<'static, Result<Bytes>> {
    input
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/0d1f2ebe2cc97c91b736bc0a160b5b73cf40437a/datafusion/datasource-csv/src/source.rs
#[derive(Debug, Clone)]
pub struct CsvSource {
    options: CsvOptions,
    mode: ParseMode,
    time_zone: String,
    batch_size: Option<usize>,
    table_schema: TableSchema,
    projection: SplitProjection,
    filter_pushdown: bool,
    eq_filters: Vec<(usize, Vec<u8>)>,
    metrics: ExecutionPlanMetricsSet,
}

impl CsvSource {
    pub fn new(table_schema: impl Into<TableSchema>) -> Self {
        let table_schema = table_schema.into();
        Self {
            options: CsvOptions::default(),
            mode: ParseMode::Permissive,
            time_zone: "UTC".to_owned(),
            batch_size: None,
            projection: SplitProjection::unprojected(&table_schema),
            filter_pushdown: true,
            eq_filters: Vec::new(),
            table_schema,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn with_csv_options(mut self, options: CsvOptions) -> Self {
        self.options = options;
        self
    }

    pub fn with_parsing(mut self, mode: ParseMode, time_zone: String) -> Self {
        self.mode = mode;
        if !time_zone.is_empty() {
            self.time_zone = time_zone;
        }
        self
    }

    pub fn time_zone(&self) -> &str {
        &self.time_zone
    }

    pub fn mode(&self) -> &'static str {
        match self.mode {
            ParseMode::Permissive => "PERMISSIVE",
            ParseMode::DropMalformed => "DROPMALFORMED",
            ParseMode::FailFast => "FAILFAST",
        }
    }

    pub(super) fn with_filter_pushdown(mut self, enabled: bool) -> Self {
        self.filter_pushdown = enabled;
        self
    }

    pub fn eq_filters(&self) -> &[(usize, Vec<u8>)] {
        &self.eq_filters
    }

    pub fn with_eq_filters(mut self, eq_filters: Vec<(usize, Vec<u8>)>) -> Self {
        self.eq_filters = eq_filters;
        self
    }

    pub fn options(&self) -> &CsvOptions {
        &self.options
    }

    fn has_header(&self) -> bool {
        self.options.has_header.unwrap_or(true)
    }

    fn truncate_rows(&self) -> bool {
        self.options.truncated_rows.unwrap_or(false)
    }

    fn all_string_fields(&self) -> bool {
        self.table_schema
            .file_schema()
            .fields()
            .iter()
            .all(|field| field.data_type() == &DataType::Utf8)
    }

    fn delimiter(&self) -> u8 {
        self.options.delimiter
    }

    fn quote(&self) -> u8 {
        self.options.quote
    }

    fn terminator(&self) -> Option<u8> {
        self.options.terminator
    }

    fn comment(&self) -> Option<u8> {
        self.options.comment
    }

    fn escape(&self) -> Option<u8> {
        self.options.escape
    }

    fn null_regex(&self) -> Option<&str> {
        self.options.null_regex.as_deref()
    }

    fn compile_null_regex(&self) -> Result<Option<Regex>> {
        self.null_regex()
            .map(|pattern| {
                Regex::new(pattern).map_err(|e| {
                    exec_datafusion_err!("Unable to parse CSV null regex '{pattern}': {e}")
                })
            })
            .transpose()
    }

    fn open<R: Read + Send + 'static>(&self, reader: R) -> Result<CsvBatchReader> {
        Ok(Box::new(DecoderBatchReader::new(
            BufReader::new(reader),
            self.projected_decoder()?,
        )))
    }

    fn batch_size(&self) -> Result<usize> {
        self.batch_size.ok_or_else(|| {
            DataFusionError::Internal("batch_size must be set before calling builder()".to_string())
        })
    }

    fn projected_decoder(&self) -> Result<ProjectedCsvDecoder> {
        let temporal = FromJsonOptions::for_records(
            &self.time_zone,
            self.options.date_format.as_deref(),
            self.options.timestamp_tz_format.as_deref(),
            self.options.timestamp_format.as_deref(),
        )?;
        let null_regex = self.compile_null_regex()?;
        let decoder = ProjectedCsvDecoder::try_new(ProjectedCsvOptions {
            schema: Arc::clone(self.table_schema.file_schema()),
            projection: self.projection.file_indices.clone(),
            delimiter: self.delimiter(),
            quote: self.quote(),
            escape: self.escape(),
            comment: self.comment(),
            terminator: self.terminator(),
            has_header: self.has_header(),
            truncated_rows: self.truncate_rows(),
            ignore_extra_fields: self.mode == ParseMode::Permissive,
            mode: self.mode,
            temporal: Some(Arc::new(temporal)),
            null_regex,
            batch_size: self.batch_size()?,
            eq_filters: self.eq_filters.clone(),
        })?;
        Ok(decoder)
    }

    fn extract_eq_filters(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        null_regex: Option<&Regex>,
        out: &mut Vec<(usize, Vec<u8>)>,
    ) {
        let Some(binary) = (expr.as_ref() as &dyn std::any::Any).downcast_ref::<BinaryExpr>()
        else {
            return;
        };
        match binary.op() {
            Operator::And => {
                self.extract_eq_filters(binary.left(), null_regex, out);
                self.extract_eq_filters(binary.right(), null_regex, out);
            }
            Operator::Eq => {
                let pair = match (
                    (binary.left().as_ref() as &dyn std::any::Any).downcast_ref::<Column>(),
                    (binary.right().as_ref() as &dyn std::any::Any).downcast_ref::<Literal>(),
                ) {
                    (Some(col), Some(lit)) => Some((col, lit)),
                    _ => match (
                        (binary.right().as_ref() as &dyn std::any::Any).downcast_ref::<Column>(),
                        (binary.left().as_ref() as &dyn std::any::Any).downcast_ref::<Literal>(),
                    ) {
                        (Some(col), Some(lit)) => Some((col, lit)),
                        _ => None,
                    },
                };
                let file_schema = self.table_schema.file_schema();
                if let Some((col, lit)) = pair
                    && col.index() < file_schema.fields().len()
                    && file_schema.field(col.index()).name() == col.name()
                    && file_schema.field(col.index()).data_type() == &DataType::Utf8
                {
                    let file_idx = col.index();
                    let value = match lit.value() {
                        ScalarValue::Utf8(Some(s))
                        | ScalarValue::LargeUtf8(Some(s))
                        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
                        _ => None,
                    };
                    if let Some(s) = value {
                        let is_null_value = match null_regex {
                            Some(regex) => regex.is_match(s),
                            None => s.is_empty(),
                        };
                        if !is_null_value {
                            out.push((file_idx, s.as_bytes().to_vec()));
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

impl From<CsvSource> for Arc<dyn FileSource> {
    fn from(source: CsvSource) -> Self {
        Arc::new(source)
    }
}

impl FileSource for CsvSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        let opener = Arc::new(CsvOpener {
            config: Arc::new(self.clone()),
            file_compression_type: base_config.file_compression_type,
            object_store,
            partition,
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
        let mut source = self.clone();
        source.batch_size = Some(batch_size);
        Arc::new(source)
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let mut source = self.clone();
        let projection = self.projection.source.try_merge(projection)?;
        source.projection = SplitProjection::new(self.table_schema.file_schema(), &projection);
        Ok(Some(Arc::new(source)))
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        let parent_result = vec![PushedDown::No; filters.len()];
        if !self.filter_pushdown || !self.all_string_fields() || filters.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                parent_result,
            ));
        }
        let null_regex = self.compile_null_regex()?;
        let mut extracted = self.eq_filters.clone();
        for filter in &filters {
            self.extract_eq_filters(filter, null_regex.as_ref(), &mut extracted);
        }
        if extracted.len() == self.eq_filters.len() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                parent_result,
            ));
        }
        let mut source = self.clone();
        source.eq_filters = extracted;
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(parent_result)
                .with_updated_node(Arc::new(source)),
        )
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn file_type(&self) -> &str {
        "csv"
    }

    fn supports_repartitioning(&self) -> bool {
        !self.options.newlines_in_values.unwrap_or(false)
    }

    fn fmt_extra(&self, format: DisplayFormatType, output: &mut fmt::Formatter) -> fmt::Result {
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(output, ", has_header={}", self.has_header())
            }
            DisplayFormatType::TreeRender => Ok(()),
        }
    }
}

struct CsvOpener {
    config: Arc<CsvSource>,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
    partition: usize,
}

impl FileOpener for CsvOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let mut has_header = self.config.has_header();
        if let Some(FileRange { start, .. }) = partitioned_file.range
            && start != 0
        {
            has_header = false;
        }

        let mut config = (*self.config).clone();
        config.options.has_header = Some(has_header);
        config.options.truncated_rows = Some(config.truncate_rows());

        let file_compression_type = self.file_compression_type;
        if partitioned_file.range.is_some() && file_compression_type.is_compressed() {
            return Err(DataFusionError::Internal(
                "Reading compressed .csv in parallel is not supported".to_string(),
            ));
        }

        let object_store = Arc::clone(&self.object_store);
        let terminator = self.config.terminator();
        let baseline_metrics = BaselineMetrics::new(&self.config.metrics, self.partition);

        Ok(Box::pin(async move {
            let file_size = partitioned_file.object_meta.size;
            let location = partitioned_file.object_meta.location;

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

                if raw_start > 0 || raw_end < file_size {
                    let aligned_stream = AlignedBoundaryStream::new(
                        Arc::clone(&object_store),
                        location.clone(),
                        raw_start,
                        raw_end,
                        file_size,
                        terminator.unwrap_or(b'\n'),
                    )
                    .await?
                    .map_err(DataFusionError::from);
                    let input = file_compression_type
                        .convert_stream(prefetch_byte_stream(aligned_stream.boxed()))?;
                    let input =
                        decode_csv_input_stream(input, CsvInputDecoder::new(&config.options));
                    return Ok(decode_csv_batches(input, config.projected_decoder()?));
                }
            }

            let result = object_store
                .get_opts(&location, GetOptions::default())
                .await?;

            #[cfg(not(target_arch = "wasm32"))]
            if let GetResultPayload::File(file, _) = result.payload {
                let decompressed = file_compression_type.convert_read(file)?;
                let decoder = CsvInputDecoder::new(&config.options);
                let mut reader = config.open(CsvInputReader::new(decompressed, decoder))?;
                let iterator = std::iter::from_fn(move || {
                    let mut timer = baseline_metrics.elapsed_compute().timer();
                    let result = reader.next();
                    timer.stop();
                    result
                });

                return Ok(futures::stream::iter(iterator)
                    .map_err(DataFusionError::from)
                    .boxed());
            }
            let stream =
                prefetch_byte_stream(result.into_stream().map_err(DataFusionError::from).boxed());
            let input = file_compression_type.convert_stream(stream)?;
            let input = decode_csv_input_stream(input, CsvInputDecoder::new(&config.options));
            Ok(decode_csv_batches(input, config.projected_decoder()?))
        }))
    }
}
// SPDX-SnippetEnd

#[expect(clippy::panic, clippy::unwrap_used)]
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use datafusion::arrow::csv;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::datasource::file_format::csv::CsvDecoder;

    use super::*;

    #[tokio::test]
    async fn csv_batches_drain_buffered_rows_before_reading_more() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let decoder = csv::ReaderBuilder::new(schema)
            .with_batch_size(1)
            .build_decoder();
        let input = stream::iter([
            Ok(Bytes::from_static(b"a\nb\n")),
            Err(exec_datafusion_err!("next chunk failed")),
        ])
        .boxed();
        let mut batches = decode_csv_batches(input, CsvDecoder::new(decoder));
        for value in ["a", "b"] {
            let batch = batches.try_next().await?.unwrap();
            assert_eq!(
                batch.column(0).as_ref(),
                &datafusion::arrow::array::StringArray::from(vec![value])
            );
        }
        assert!(batches.try_next().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn prefetch_byte_stream_propagates_producer_panic() {
        let large_chunk = Bytes::from(vec![b'a'; 256 * 1024]);
        let expected = large_chunk.clone();
        let panicking = stream::unfold(Some(large_chunk), |state| async move {
            match state {
                Some(chunk) => Some((Ok(chunk), None)),
                None => panic!("simulated producer panic"),
            }
        })
        .boxed();
        let mut prefetched = prefetch_byte_stream(panicking);
        let first = prefetched.next().await.unwrap().unwrap();
        assert_eq!(first, expected);
        let second = prefetched.next().await.unwrap();
        assert!(
            matches!(second, Err(DataFusionError::ExecutionJoin(_))),
            "expected ExecutionJoin error, got {second:?}"
        );
    }
}
