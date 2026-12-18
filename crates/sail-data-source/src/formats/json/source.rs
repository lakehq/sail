// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::io::BufReader;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
use datafusion::physical_plan::{DisplayFormatType, apply_expression_roots};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err};
use datafusion_datasource::boundary_stream::AlignedBoundaryStream;
use datafusion_datasource::decoder::{DecoderDeserializer, deserialize_stream};
use datafusion_datasource::file::FileSource;
use datafusion_datasource::file_compression_type::FileCompressionType;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::file_stream::{FileOpenFuture, FileOpener};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use datafusion_datasource::{PartitionedFile, TableSchema};
use futures::{StreamExt, TryStreamExt};
use object_store::{GetOptions, GetResultPayload, ObjectStore};

use super::decoder::{PermissiveJsonDecoder, PermissiveJsonOptions};
use crate::formats::corrupt::validate_corrupt_record_file_projection;
use crate::formats::csv::projected::DecoderBatchReader;
use crate::options::ParseMode;

#[derive(Debug, Clone)]
pub struct JsonSource {
    table_schema: TableSchema,
    mode: ParseMode,
    column_name_of_corrupt_record: String,
    batch_size: Option<usize>,
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
}

impl JsonSource {
    pub fn new(table_schema: impl Into<TableSchema>) -> Self {
        let table_schema = table_schema.into();
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            mode: ParseMode::default(),
            column_name_of_corrupt_record: "_corrupt_record".to_string(),
            batch_size: None,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn with_mode(mut self, mode: ParseMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_column_name_of_corrupt_record(
        mut self,
        column_name_of_corrupt_record: String,
    ) -> Self {
        self.column_name_of_corrupt_record = column_name_of_corrupt_record;
        self
    }

    pub fn mode(&self) -> ParseMode {
        self.mode
    }

    pub fn column_name_of_corrupt_record(&self) -> &str {
        &self.column_name_of_corrupt_record
    }

    fn batch_size(&self) -> Result<usize> {
        self.batch_size.ok_or_else(|| {
            DataFusionError::Internal(
                "batch_size must be set before opening JSON source".to_string(),
            )
        })
    }

    fn build_decoder(&self, skip_bom: bool) -> Result<PermissiveJsonDecoder> {
        let decoder = PermissiveJsonDecoder::try_new(PermissiveJsonOptions {
            schema: Arc::clone(self.table_schema.file_schema()),
            projection: self.projection.file_indices.clone(),
            mode: self.mode,
            column_name_of_corrupt_record: self.column_name_of_corrupt_record.clone(),
            skip_bom,
            batch_size: self.batch_size()?,
        })?;
        Ok(decoder)
    }
}

impl From<JsonSource> for Arc<dyn FileSource> {
    fn from(source: JsonSource) -> Self {
        Arc::new(source)
    }
}

impl FileSource for JsonSource {
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        validate_corrupt_record_file_projection(
            self.table_schema.file_schema(),
            &self.column_name_of_corrupt_record,
            &self.projection.file_indices,
        )?;
        let opener = Arc::new(JsonOpener {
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
        let split = SplitProjection::new(self.table_schema.file_schema(), &projection);
        validate_corrupt_record_file_projection(
            self.table_schema.file_schema(),
            &self.column_name_of_corrupt_record,
            &split.file_indices,
        )?;
        source.projection = split;
        Ok(Some(Arc::new(source)))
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
        "json"
    }

    fn supports_repartitioning(&self) -> bool {
        true
    }

    fn fmt_extra(&self, format: DisplayFormatType, output: &mut fmt::Formatter) -> fmt::Result {
        match format {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                if self.mode != ParseMode::Permissive {
                    write!(output, ", mode={:?}", self.mode)?;
                }
                Ok(())
            }
            DisplayFormatType::TreeRender => Ok(()),
        }
    }
}

struct JsonOpener {
    config: Arc<JsonSource>,
    file_compression_type: FileCompressionType,
    object_store: Arc<dyn ObjectStore>,
    partition: usize,
}

impl FileOpener for JsonOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let file_compression_type = self.file_compression_type;
        if partitioned_file.range.is_some() && file_compression_type.is_compressed() {
            return Err(DataFusionError::Internal(
                "Reading compressed .json in parallel is not supported".to_string(),
            ));
        }

        let object_store = Arc::clone(&self.object_store);
        let config = Arc::clone(&self.config);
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
                let aligned_stream = AlignedBoundaryStream::new(
                    Arc::clone(&object_store),
                    location.clone(),
                    raw_start,
                    raw_end,
                    file_size,
                    b'\n',
                )
                .await?
                .map_err(DataFusionError::from);
                let decoder = config.build_decoder(raw_start == 0)?;
                let input = file_compression_type
                    .convert_stream(aligned_stream.boxed())?
                    .fuse();
                return Ok(deserialize_stream(input, DecoderDeserializer::new(decoder))
                    .map_err(DataFusionError::from)
                    .boxed());
            }

            let result = object_store
                .get_opts(&location, GetOptions::default())
                .await?;

            match result.payload {
                #[cfg(not(target_arch = "wasm32"))]
                GetResultPayload::File(file, _) => {
                    let decompressed = file_compression_type.convert_read(file)?;
                    let decoder = config.build_decoder(true)?;
                    let mut reader = DecoderBatchReader::new(BufReader::new(decompressed), decoder);
                    let iterator = std::iter::from_fn(move || {
                        let mut timer = baseline_metrics.elapsed_compute().timer();
                        let result = reader.next();
                        timer.stop();
                        result
                    });
                    Ok(futures::stream::iter(iterator)
                        .map_err(DataFusionError::from)
                        .boxed())
                }
                GetResultPayload::Stream(s) => {
                    let decoder = config.build_decoder(true)?;
                    let s = s.map_err(DataFusionError::from);
                    let input = file_compression_type.convert_stream(s.boxed())?.fuse();
                    Ok(deserialize_stream(input, DecoderDeserializer::new(decoder))
                        .map_err(DataFusionError::from)
                        .boxed())
                }
            }
        }))
    }
}
