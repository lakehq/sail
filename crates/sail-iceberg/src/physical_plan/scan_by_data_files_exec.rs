// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, BooleanArray, Int32Array, Int64Array, StringArray, UInt64Array,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::context::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::{DataFusionError, Result, Statistics, internal_err};
use futures::stream::{self, StreamExt, TryStreamExt};
use object_store::ObjectMeta;
use sail_cache::scope::{ScopedParquetFileReaderFactory, ScopedParquetMetadataFetcher};
use sail_common_datafusion::input_file::{
    InputFileMetadataSource, projection_references_input_file_metadata,
};
use sail_common_datafusion::scan::{load_parquet_scan_metadata, with_parquet_options};
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionPhysicalExprAdapterFactoryWithMatching,
    StructFieldMatching,
};
use url::Url;

use crate::datasource::data_file_last_modified;
use crate::datasource::imported_source::IcebergImportedFileSource;
use crate::datasource::partition_defaults::{
    IdentityPartitionDefaults, create_data_scan_with_partition_defaults,
};
use crate::io::StoreContext;
use crate::physical_plan::action_schema::parse_data_file_format;
use crate::physical_plan::delete_apply_exec::IcebergDeleteApplyExec;
use crate::physical_plan::file_tasks_exec::{
    COL_IDENTITY_PARTITION_DEFAULTS, COL_REWRITE_SCAN_CONTEXT, RewriteScanContext,
};
use crate::physical_plan::manifest_scan_exec::{
    COL_ADDED_SNAPSHOT_ID, COL_FILE_FORMAT, COL_FILE_PATH, COL_FILE_SIZE_IN_BYTES, COL_NAN_FREE,
    COL_PARTITION_SPEC_ID, COL_RECORD_COUNT,
};
use crate::physical_plan::merge_metadata_exec::IcebergMergeMetadataExec;
use crate::spec::DataFileFormat;

struct ScanFile {
    format: DataFileFormat,
    path: String,
    size: u64,
    records: u64,
    spec_id: i32,
    nan_free: bool,
    added_snapshot_id: Option<i64>,
    defaults: IdentityPartitionDefaults,
    rewrite: Option<RewriteScanContext>,
}

/// State machine for the streaming scan-by-data-files loop.
struct ScanByDataFilesState {
    /// Upstream metadata stream (from IcebergManifestScanExec).
    input: SendableRecordBatchStream,
    /// Task execution context.
    context: Arc<TaskContext>,
    /// Table URL for object store resolution.
    table_url: Url,
    /// The Arrow schema of the actual user data.
    output_schema: SchemaRef,
    file_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    input_file_projection: Option<ProjectionExprs>,
    /// Pending file entries accumulated from the metadata stream.
    pending_files: VecDeque<ScanFile>,
    /// Currently active data file scan.
    current_scan: Option<SendableRecordBatchStream>,
    /// Whether we've emitted at least one (possibly empty) batch.
    emitted_batch: bool,
}

impl ScanByDataFilesState {
    fn new(
        input: SendableRecordBatchStream,
        context: Arc<TaskContext>,
        table_url: Url,
        plan: &IcebergScanByDataFilesExec,
    ) -> Self {
        Self {
            input,
            context,
            table_url,
            output_schema: plan.output_schema.clone(),
            file_schema: plan.file_schema.clone(),
            projection: plan.projection.clone(),
            predicate: plan.predicate.clone(),
            limit: plan.limit,
            input_file_projection: plan.input_file_projection.clone(),
            pending_files: VecDeque::new(),
            current_scan: None,
            emitted_batch: false,
        }
    }

    /// Extract file paths and sizes from a metadata RecordBatch.
    fn extract_file_info(&self, batch: &RecordBatch) -> Result<Vec<ScanFile>> {
        let path_col = batch
            .column_by_name(COL_FILE_PATH)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "IcebergScanByDataFilesExec: missing or invalid '{}' column",
                    COL_FILE_PATH
                ))
            })?;

        let formats = batch
            .column_by_name(COL_FILE_FORMAT)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| DataFusionError::Internal("Missing Iceberg file format".into()))?;

        let size_col = batch
            .column_by_name(COL_FILE_SIZE_IN_BYTES)
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "IcebergScanByDataFilesExec: missing or invalid '{}' column",
                    COL_FILE_SIZE_IN_BYTES
                ))
            })?;

        let rows = batch
            .column_by_name(COL_RECORD_COUNT)
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| DataFusionError::Internal("Missing Iceberg record count".into()))?;
        let spec_ids = batch
            .column_by_name(COL_PARTITION_SPEC_ID)
            .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
            .ok_or_else(|| DataFusionError::Internal("Missing Iceberg partition spec ID".into()))?;
        let nan_free = batch
            .column_by_name(COL_NAN_FREE)
            .and_then(|column| column.as_any().downcast_ref::<BooleanArray>())
            .ok_or_else(|| DataFusionError::Internal("Missing Iceberg NaN evidence".into()))?;
        let added_snapshot_ids = batch
            .column_by_name(COL_ADDED_SNAPSHOT_ID)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| DataFusionError::Internal("Missing Iceberg added snapshot ID".into()))?;
        let defaults = batch
            .column_by_name(COL_IDENTITY_PARTITION_DEFAULTS)
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "Invalid Iceberg identity partition defaults".into(),
                        )
                    })
            })
            .transpose()?;
        let rewrite_context = batch
            .column_by_name(COL_REWRITE_SCAN_CONTEXT)
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("Invalid Iceberg rewrite scan context".into())
                    })
            })
            .transpose()?;
        let mut files = Vec::with_capacity(path_col.len());
        for i in 0..path_col.len() {
            if !path_col.is_null(i) {
                files.push(ScanFile {
                    format: parse_data_file_format(formats.value(i))?,
                    path: path_col.value(i).to_string(),
                    size: size_col.value(i),
                    records: rows.value(i),
                    spec_id: spec_ids.value(i),
                    nan_free: nan_free.value(i),
                    added_snapshot_id: (!added_snapshot_ids.is_null(i))
                        .then(|| added_snapshot_ids.value(i)),
                    rewrite: rewrite_context
                        .filter(|column| !column.is_null(i))
                        .map(|column| serde_json::from_str(column.value(i)))
                        .transpose()
                        .map_err(|error| DataFusionError::External(Box::new(error)))?,
                    defaults: defaults
                        .map(|column| serde_json::from_str(column.value(i)))
                        .transpose()
                        .map_err(|error| DataFusionError::External(Box::new(error)))?
                        .unwrap_or_default(),
                });
            }
        }
        Ok(files)
    }

    fn object_store_url(&self) -> Result<ObjectStoreUrl> {
        ObjectStoreUrl::parse(&self.table_url[..url::Position::BeforePath])
    }

    fn object_store_url_for_paths<'a>(
        &self,
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Result<(Url, ObjectStoreUrl)> {
        let table_key = sail_common_datafusion::catalog::canonical_storage_key(&self.table_url);
        let mut uniform_url: Option<Url> = None;
        for path in paths {
            let Some(url) = crate::utils::parse_absolute_url(path) else {
                return Ok((self.table_url.clone(), self.object_store_url()?));
            };
            let file_key = sail_common_datafusion::catalog::canonical_storage_key(&url);
            if file_key.0 != table_key.0 || file_key.1 == table_key.1 {
                return Ok((self.table_url.clone(), self.object_store_url()?));
            }
            let base = &url[..url::Position::BeforePath];
            match &uniform_url {
                None => uniform_url = Some(url),
                Some(existing) if &existing[..url::Position::BeforePath] == base => {}
                Some(_) => return Ok((self.table_url.clone(), self.object_store_url()?)),
            }
        }
        match uniform_url {
            Some(url) => {
                let osu = ObjectStoreUrl::parse(&url[..url::Position::BeforePath])?;
                Ok((url, osu))
            }
            None => Ok((self.table_url.clone(), self.object_store_url()?)),
        }
    }

    /// Build an ordered whole-file scan before applying deletes or materializing lineage.
    fn build_rewrite_scan(&self, file: ScanFile) -> Result<Arc<dyn ExecutionPlan>> {
        let (store_url, object_store_url) =
            self.object_store_url_for_paths(std::iter::once(file.path.as_str()))?;
        let store = self
            .context
            .runtime_env()
            .object_store_registry
            .get_store(&store_url)?;
        let store_ctx = StoreContext::new(Arc::clone(&store), &store_url)?.with_registry(
            Arc::clone(&self.context.runtime_env().object_store_registry),
        );
        let schema = file
            .rewrite
            .as_ref()
            .map(|rewrite| Arc::new(rewrite.read_schema.clone()))
            .unwrap_or_else(|| Arc::clone(&self.file_schema));
        let mut table_schema = TableSchema::builder(Arc::clone(&schema));
        if file.rewrite.is_some() {
            table_schema = table_schema.with_virtual_columns(vec![
                crate::row_level_metadata::parquet_row_position_field(&schema),
            ]);
        }
        let table_schema = table_schema.build();
        let mut statistics = Statistics::new_unknown(table_schema.table_schema());
        statistics.num_rows = datafusion_common::stats::Precision::Exact(
            usize::try_from(file.records)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?,
        );
        let mut extensions = datafusion::common::extensions::Extensions::default();
        extensions.insert(file.defaults);
        let partitioned = PartitionedFile {
            object_meta: ObjectMeta {
                location: store_ctx.resolve_to_absolute_path(&file.path)?,
                last_modified: data_file_last_modified(file.added_snapshot_id),
                size: file.size,
                e_tag: None,
                version: None,
            },
            partition_values: vec![],
            range: None,
            statistics: Some(Arc::new(statistics)),
            ordering: None,
            extensions,
            metadata_size_hint: None,
            arrow_schema: None,
            table_reference: None,
        };
        let reader = Arc::new(
            ScopedParquetFileReaderFactory::new(
                store,
                &object_store_url,
                &self.context,
                self.context
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
            )
            .with_immutable_files(true),
        );
        let source = with_parquet_options(
            ParquetSource::new(table_schema),
            crate::datasource::parquet::parquet_options(
                &schema,
                false,
                self.context
                    .session_config()
                    .options()
                    .execution
                    .parquet
                    .clone(),
            ),
        )
        .with_parquet_file_reader_factory(reader);
        let config = FileScanConfigBuilder::new(object_store_url, Arc::new(source))
            .with_file_groups(vec![FileGroup::from(vec![partitioned])])
            .with_output_partitioning(Some(Partitioning::UnknownPartitioning(1)))
            .with_preserve_order(true)
            .with_expr_adapter(Some(Arc::new(
                SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(
                    StructFieldMatching::FieldId,
                ),
            )))
            .build();
        let mut scan = create_data_scan_with_partition_defaults(config)?;
        if let Some(rewrite) = file.rewrite {
            let lineage = rewrite
                .preserve_lineage
                .then_some(crate::row_lineage::RowLineage {
                    first_row_id: rewrite.first_row_id,
                    data_sequence_number: rewrite.data_sequence_number,
                });
            scan = Arc::new(IcebergMergeMetadataExec::try_new(
                scan,
                file.path.clone(),
                file.spec_id,
                String::new(),
                None,
                None,
                lineage,
            )?);
            if !rewrite.positional_deletes.is_empty() || !rewrite.equality_deletes.is_empty() {
                scan = Arc::new(IcebergDeleteApplyExec::new(
                    scan,
                    file.path,
                    rewrite.positional_deletes,
                    rewrite.equality_deletes,
                    self.table_url.to_string(),
                    rewrite.iceberg_schema,
                ));
            }
        }
        // Historical equality keys may also be nested inside a still-visible struct.
        let read_schema = scan.schema();
        let expressions = self
            .output_schema
            .fields()
            .iter()
            .map(|field| {
                let index = read_schema.index_of(field.name())?;
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
                let expression = if read_schema.field(index).data_type() == field.data_type()
                    && read_schema.field(index).is_nullable() == field.is_nullable()
                {
                    column
                } else {
                    Arc::new(SchemaEvolutionCastColumnExpr::new_with_matching(
                        column,
                        read_schema.fields()[index].clone(),
                        field.clone(),
                        None,
                        StructFieldMatching::FieldId,
                    ))
                };
                Ok((expression, field.name().clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(expressions, scan)?))
    }

    /// Scan consecutive entries of the same format using the matching reader.
    async fn build_next_scan(&mut self) -> Result<()> {
        let Some(format) = self.pending_files.front().map(|file| file.format) else {
            return Ok(());
        };
        let count = self
            .pending_files
            .iter()
            .take_while(|file| file.format == format)
            .count();
        let files: Vec<_> = self.pending_files.drain(..count).collect();
        if files.iter().any(|file| file.rewrite.is_some()) {
            let scans = files
                .into_iter()
                .map(|file| {
                    self.build_rewrite_scan(file)?
                        .execute(0, Arc::clone(&self.context))
                })
                .collect::<Result<Vec<_>>>()?;
            let combined = stream::iter(scans)
                .map(Ok::<_, DataFusionError>)
                .try_flatten();
            self.current_scan = Some(Box::pin(RecordBatchStreamAdapter::new(
                self.output_schema.clone(),
                combined,
            )));
            return Ok(());
        }
        if self.output_schema.fields().is_empty() {
            let rows = files
                .iter()
                .try_fold(0usize, |rows, file| {
                    usize::try_from(file.records)
                        .ok()
                        .and_then(|count| rows.checked_add(count))
                })
                .ok_or_else(|| {
                    DataFusionError::Execution("Iceberg record count overflow".into())
                })?;
            let rows = self.limit.map_or(rows, |limit| limit.min(rows));
            let schema = self.output_schema.clone();
            let batch_size = self.context.session_config().batch_size();
            let batches = stream::try_unfold(rows, move |remaining| {
                let schema = schema.clone();
                async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let count = remaining.min(batch_size);
                    let batch = RecordBatch::try_new_with_options(
                        schema,
                        vec![],
                        &datafusion::arrow::record_batch::RecordBatchOptions::new()
                            .with_row_count(Some(count)),
                    )?;
                    Ok::<_, DataFusionError>(Some((batch, remaining - count)))
                }
            });
            self.current_scan = Some(Box::pin(RecordBatchStreamAdapter::new(
                self.output_schema.clone(),
                batches,
            )));
            return Ok(());
        }

        let (store_url, object_store_url) =
            self.object_store_url_for_paths(files.iter().map(|f| f.path.as_str()))?;
        let object_store = self
            .context
            .runtime_env()
            .object_store_registry
            .get_store(&store_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let store_ctx = StoreContext::new(Arc::clone(&object_store), &store_url)?.with_registry(
            Arc::clone(&self.context.runtime_env().object_store_registry),
        );

        // Build PartitionedFile entries using file size from manifest metadata,
        // avoiding a per-file HEAD request to the object store.
        let mut partitioned_files = Vec::with_capacity(files.len());
        for file in &files {
            let file_path = store_ctx.resolve_to_absolute_path(&file.path)?;
            let mut extensions = datafusion::common::extensions::Extensions::default();
            extensions.insert(file.defaults.clone());
            partitioned_files.push(PartitionedFile {
                object_meta: ObjectMeta {
                    location: file_path,
                    last_modified: data_file_last_modified(file.added_snapshot_id),
                    size: file.size,
                    e_tag: None,
                    version: None,
                },
                partition_values: vec![],
                range: None,
                statistics: None,
                ordering: None,
                extensions,
                metadata_size_hint: None,
                arrow_schema: None,
                table_reference: None,
            });
        }

        let file_groups = vec![FileGroup::from(partitioned_files)];

        let (file_groups, source): (_, Arc<dyn FileSource>) = match format {
            DataFileFormat::Parquet => {
                Self::parquet_scan_source(
                    &self.context,
                    &self.file_schema,
                    self.predicate.as_ref(),
                    file_groups,
                    object_store,
                    &object_store_url,
                    files.iter().all(|file| file.nan_free),
                )
                .await?
            }
            DataFileFormat::Avro => (
                file_groups,
                Arc::new(IcebergImportedFileSource::new(TableSchema::from(
                    self.file_schema.clone(),
                ))),
            ),
            format => {
                return datafusion_common::exec_err!(
                    "Unsupported Iceberg data file format: {format:?}"
                );
            }
        };
        let mut file_scan_config = FileScanConfigBuilder::new(object_store_url, source)
            .with_file_groups(file_groups)
            .with_projection_indices(self.projection.clone())?
            .with_limit(self.limit)
            .with_expr_adapter(Some(Arc::new(
                SchemaEvolutionPhysicalExprAdapterFactoryWithMatching::new(
                    StructFieldMatching::FieldId,
                ),
            ) as Arc<dyn PhysicalExprAdapterFactory>))
            .build();
        if let Some(projection) = &self.input_file_projection {
            // Metadata expressions reference the projected scan columns, not the file schema.
            let source = InputFileMetadataSource::try_new_with_projection(
                Arc::clone(&file_scan_config.file_source),
                projection.clone(),
            )?;
            let statistics = Statistics::new_unknown(source.table_schema().table_schema());
            file_scan_config = FileScanConfigBuilder::from(file_scan_config)
                .with_source(Arc::new(source))
                .with_statistics(statistics)
                .build();
        }

        let scan_exec = create_data_scan_with_partition_defaults(file_scan_config)?;
        let output_schema = Arc::clone(&self.output_schema);

        // Execute all partitions of the scan and flatten into a single stream.
        let partitions = scan_exec
            .properties()
            .output_partitioning()
            .partition_count()
            .max(1);
        let mut scans = Vec::with_capacity(partitions);
        for partition in 0..partitions {
            scans.push(scan_exec.execute(partition, Arc::clone(&self.context))?);
        }
        let combined = stream::iter(scans)
            .map(Ok::<_, DataFusionError>)
            .try_flatten();

        self.current_scan = Some(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            combined,
        )));
        Ok(())
    }

    async fn parquet_scan_source(
        context: &TaskContext,
        file_schema: &SchemaRef,
        predicate: Option<&Arc<dyn PhysicalExpr>>,
        file_groups: Vec<FileGroup>,
        object_store: Arc<dyn object_store::ObjectStore>,
        object_store_url: &ObjectStoreUrl,
        nan_free: bool,
    ) -> Result<(Vec<FileGroup>, Arc<dyn FileSource>)> {
        // Use session Parquet options for parity with the driver-based scan path.
        let parquet_options = crate::datasource::parquet::parquet_options(
            file_schema,
            nan_free,
            context.session_config().options().execution.parquet.clone(),
        );
        let metadata_cache = context
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metadata_fetcher = ScopedParquetMetadataFetcher::new(
            object_store_url,
            context,
            Arc::clone(&metadata_cache),
        )
        .with_immutable_files(true);
        let file_groups = load_parquet_scan_metadata(
            file_groups,
            &object_store,
            &metadata_fetcher,
            parquet_options.global.metadata_size_hint,
            context
                .session_config()
                .options()
                .execution
                .meta_fetch_concurrency
                .into(),
        )
        .await?;
        let reader_factory = Arc::new(
            ScopedParquetFileReaderFactory::new(
                object_store,
                object_store_url,
                context,
                metadata_cache,
            )
            .with_immutable_files(true),
        );
        let mut parquet_source =
            with_parquet_options(ParquetSource::new(Arc::clone(file_schema)), parquet_options)
                .with_parquet_file_reader_factory(reader_factory);
        if let Some(predicate) = predicate {
            parquet_source = parquet_source.with_predicate(predicate.clone());
        }
        Ok((file_groups, Arc::new(parquet_source)))
    }
}

/// Physical execution node that scans Iceberg data files based on file metadata
/// from the upstream `IcebergManifestScanExec`.
#[derive(Debug, Clone)]
pub struct IcebergScanByDataFilesExec {
    /// Upstream plan that produces file metadata (IcebergManifestScanExec).
    input: Arc<dyn ExecutionPlan>,
    /// Table URL for object store access.
    table_url: String,
    /// The Arrow schema of the actual user data.
    scan_output_schema: SchemaRef,
    output_schema: SchemaRef,
    file_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    input_file_projection: Option<ProjectionExprs>,
    /// Whether each upstream partition owns a complete rewrite group.
    preserve_file_groups: bool,
    /// Planner statistics for the projected output schema (driver-side planning only).
    statistics: Statistics,
    /// Cached plan properties.
    cache: Arc<PlanProperties>,
}

impl IcebergScanByDataFilesExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: String,
        file_schema: SchemaRef,
        projection: Option<Vec<usize>>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        limit: Option<usize>,
    ) -> Result<Self> {
        let output_schema = match &projection {
            Some(projection) => Arc::new(file_schema.project(projection)?),
            None => file_schema.clone(),
        };
        let partition_count = input.output_partitioning().partition_count().max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema.clone()),
            Partitioning::UnknownPartitioning(partition_count),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let statistics = Statistics::new_unknown(output_schema.as_ref());
        Ok(Self {
            input,
            table_url,
            scan_output_schema: Arc::clone(&output_schema),
            output_schema,
            file_schema,
            projection,
            predicate,
            limit,
            input_file_projection: None,
            preserve_file_groups: false,
            statistics,
            cache,
        })
    }
    pub fn file_schema(&self) -> &SchemaRef {
        &self.file_schema
    }
    pub fn projection(&self) -> Option<&Vec<usize>> {
        self.projection.as_ref()
    }
    pub fn predicate(&self) -> Option<&Arc<dyn PhysicalExpr>> {
        self.predicate.as_ref()
    }
    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    pub fn table_url(&self) -> &str {
        &self.table_url
    }

    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    pub fn scan_output_schema(&self) -> &SchemaRef {
        &self.scan_output_schema
    }

    pub fn input_file_projection(&self) -> Option<&ProjectionExprs> {
        self.input_file_projection.as_ref()
    }

    pub fn with_input_file_projection(
        mut self,
        projection: Option<ProjectionExprs>,
    ) -> Result<Self> {
        self.output_schema = match &projection {
            Some(projection) => Arc::new(projection.project_schema(&self.scan_output_schema)?),
            None => Arc::clone(&self.scan_output_schema),
        };
        if projection.is_some() {
            self.statistics = Statistics::new_unknown(self.output_schema.as_ref());
        }
        self.input_file_projection = projection;
        self.cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&self.output_schema)),
            Partitioning::UnknownPartitioning(
                self.input.output_partitioning().partition_count().max(1),
            ),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(self)
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn preserve_file_groups(mut self) -> Self {
        self.preserve_file_groups = true;
        self
    }

    pub fn with_output_statistics(mut self, statistics: Statistics) -> Self {
        if statistics.column_statistics.len() == self.output_schema.fields().len() {
            self.statistics = statistics;
        } else {
            self.statistics = Statistics::new_unknown(self.output_schema.as_ref());
        }
        self
    }

    pub fn preserves_file_groups(&self) -> bool {
        self.preserve_file_groups
    }
}

impl DisplayAs for IcebergScanByDataFilesExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "IcebergScanByDataFilesExec: table_url={}",
                    self.table_url
                )
            }
        }
    }
}

#[async_trait]
impl ExecutionPlan for IcebergScanByDataFilesExec {
    fn name(&self) -> &str {
        "IcebergScanByDataFilesExec"
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.predicate.iter().chain(
                self.input_file_projection
                    .iter()
                    .flat_map(|projection| projection.iter().map(|expression| &expression.expr)),
            ),
            f,
        )
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("IcebergScanByDataFilesExec requires exactly one child");
        }
        let mut cloned = (*self).clone();
        cloned.input = children[0].clone();
        cloned.cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(cloned.output_schema.clone()),
            Partitioning::UnknownPartitioning(
                cloned.input.output_partitioning().partition_count().max(1),
            ),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(cloned))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if self.input_file_projection.is_none()
            && !projection_references_input_file_metadata(projection.projection_expr())
        {
            return Ok(None);
        }
        let projection = match &self.input_file_projection {
            Some(current) => current.try_merge(projection.projection_expr())?,
            None => projection.projection_expr().clone(),
        };
        Ok(Some(Arc::new(
            self.clone().with_input_file_projection(Some(projection))?,
        )))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::UnspecifiedDistribution]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![!self.preserve_file_groups]
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        if args.partition().is_none() {
            Ok(Arc::new(self.statistics.clone()))
        } else {
            Ok(Arc::new(Statistics::new_unknown(self.schema().as_ref())))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input_stream = self.input.execute(partition, Arc::clone(&context))?;
        let table_url =
            Url::parse(&self.table_url).map_err(|e| DataFusionError::External(Box::new(e)))?;
        let output_schema = self.output_schema.clone();

        let state = ScanByDataFilesState::new(input_stream, context, table_url, self);

        let s = stream::try_unfold(state, |mut st| async move {
            loop {
                if st.limit == Some(0) {
                    return Ok(None);
                }
                // Phase 1: Drain current scan stream.
                if let Some(scan) = &mut st.current_scan {
                    match scan.try_next().await? {
                        Some(mut batch) => {
                            if let Some(remaining) = &mut st.limit {
                                if batch.num_rows() > *remaining {
                                    batch = batch.slice(0, *remaining);
                                }
                                *remaining -= batch.num_rows();
                            }
                            st.emitted_batch = true;
                            return Ok(Some((batch, st)));
                        }
                        None => {
                            st.current_scan = None;
                            continue;
                        }
                    }
                }

                // Start reading as soon as a manifest supplies file entries.
                if !st.pending_files.is_empty() {
                    st.build_next_scan().await?;
                    continue;
                }

                // Phase 3: Pull more file metadata from upstream.
                match st.input.try_next().await? {
                    Some(batch) => {
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        let files = st.extract_file_info(&batch)?;
                        st.pending_files.extend(files);
                        continue;
                    }
                    None => {
                        // No files at all: emit empty batch.
                        if !st.emitted_batch {
                            st.emitted_batch = true;
                            return Ok(Some((
                                RecordBatch::new_empty(st.output_schema.clone()),
                                st,
                            )));
                        }
                        return Ok(None);
                    }
                }
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(output_schema, s)))
    }
}
