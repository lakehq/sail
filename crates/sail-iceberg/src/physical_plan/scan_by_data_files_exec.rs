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
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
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
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream, replace_children_if_necessary,
};
use datafusion_common::{DataFusionError, Result, Statistics, internal_err};
use futures::stream::{self, StreamExt, TryStreamExt};
use object_store::ObjectMeta;
use sail_cache::scope::scoped_file_metadata_cache;
use sail_common_datafusion::input_file::{
    InputFileMetadata, InputFileMetadataSource, expression_references_input_file_metadata,
    project_input_file_metadata_stream, projection_references_input_file_metadata,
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
use crate::datasource::pruning::{
    DataFilePruneMeta, is_iceberg_pruning_always_true, prune_iceberg_files_by_physical_predicate,
};
use crate::io::StoreContext;
use crate::physical_plan::action_schema::parse_data_file_format;
use crate::physical_plan::delete_apply_exec::{
    EqualityDeleteCache, IcebergDeleteApplyExec, is_infallible_pruning_expr,
    map_and_validate_delete_apply_filter, resolve_equality_key_fields,
};
use crate::physical_plan::file_tasks_exec::{
    COL_FILE_PRUNE_META, COL_IDENTITY_PARTITION_DEFAULTS, COL_REWRITE_SCAN_CONTEXT,
    RewriteScanContext,
};
use crate::physical_plan::manifest_scan_exec::{
    COL_ADDED_SNAPSHOT_ID, COL_FILE_FORMAT, COL_FILE_PATH, COL_FILE_SIZE_IN_BYTES, COL_NAN_FREE,
    COL_PARTITION_SPEC_ID, COL_RECORD_COUNT, IcebergManifestScanExec, ManifestDynamicPruning,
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
    prune_meta: Option<DataFilePruneMeta>,
}

/// State machine for the streaming scan-by-data-files loop.
struct ScanByDataFilesState {
    /// Upstream metadata stream (from IcebergManifestScanExec).
    input: SendableRecordBatchStream,
    /// Task execution context.
    context: Arc<TaskContext>,
    /// Table URL for object store resolution.
    table_url: Url,
    /// Schema after scan projection, before optional `input_file_projection`.
    scan_output_schema: SchemaRef,
    /// The Arrow schema of the actual user data.
    output_schema: SchemaRef,
    file_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    input_file_projection: Option<ProjectionExprs>,
    eq_delete_cache: Arc<EqualityDeleteCache>,
    /// Pending file entries accumulated from the metadata stream.
    pending_files: VecDeque<ScanFile>,
    /// Last dynamic filter snapshot generation applied to `pending_files`.
    last_pruned_generation: Option<u64>,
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
            scan_output_schema: plan.scan_output_schema.clone(),
            output_schema: plan.output_schema.clone(),
            file_schema: plan.file_schema.clone(),
            projection: plan.projection.clone(),
            predicate: plan.predicate.clone(),
            limit: plan.limit,
            input_file_projection: plan.input_file_projection.clone(),
            eq_delete_cache: Arc::clone(&plan.eq_delete_cache),
            pending_files: VecDeque::new(),
            last_pruned_generation: None,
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
        let prune_meta_col = batch
            .column_by_name(COL_FILE_PRUNE_META)
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("Invalid Iceberg file prune meta".into())
                    })
            })
            .transpose()?;
        let mut files = Vec::with_capacity(path_col.len());
        for i in 0..path_col.len() {
            if !path_col.is_null(i) {
                let parsed_defaults: IdentityPartitionDefaults = defaults
                    .filter(|column| !column.is_null(i))
                    .map(|column| serde_json::from_str(column.value(i)))
                    .transpose()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?
                    .unwrap_or_default();
                let parsed_prune_meta: Option<DataFilePruneMeta> = prune_meta_col
                    .filter(|column| !column.is_null(i))
                    .map(|column| serde_json::from_str::<DataFilePruneMeta>(column.value(i)))
                    .transpose()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?
                    .map(|m| m.with_fallback_defaults(&parsed_defaults))
                    .or_else(|| {
                        (!parsed_defaults.is_empty()).then(|| DataFilePruneMeta {
                            record_count: rows.value(i),
                            identity_partitions: parsed_defaults.clone(),
                            ..Default::default()
                        })
                    });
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
                    defaults: parsed_defaults,
                    prune_meta: parsed_prune_meta,
                });
            }
        }
        Ok(files)
    }

    fn prune_scan_files(&mut self, files: Vec<ScanFile>) -> Result<Vec<ScanFile>> {
        if files.is_empty() {
            return Ok(files);
        }
        let Some(predicate) = self.predicate.as_ref().map(Arc::clone) else {
            return Ok(files);
        };
        let current_gen =
            datafusion::physical_expr_common::physical_expr::snapshot_generation(&predicate);
        self.last_pruned_generation = Some(current_gen);
        if is_iceberg_pruning_always_true(&self.file_schema, &predicate) {
            return Ok(files);
        }
        let metas: Vec<Option<&DataFilePruneMeta>> =
            files.iter().map(|f| f.prune_meta.as_ref()).collect();
        if metas.iter().all(Option::is_none) {
            return Ok(files);
        }
        let keep =
            prune_iceberg_files_by_physical_predicate(&metas, &self.file_schema, &predicate)?;
        Ok(files
            .into_iter()
            .zip(keep)
            .filter_map(|(file, k)| k.then_some(file))
            .collect())
    }

    fn object_store_url(&self) -> Result<ObjectStoreUrl> {
        ObjectStoreUrl::parse(&self.table_url[..url::Position::BeforePath])
    }

    /// Build an ordered whole-file scan for compaction (`emit_merge_metadata == true`) or
    /// streaming MoR query execution (`emit_merge_metadata == false`).
    fn build_rewrite_scan(&self, file: ScanFile) -> Result<SendableRecordBatchStream> {
        let store = self
            .context
            .runtime_env()
            .object_store_registry
            .get_store(&self.table_url)?;
        let store_ctx = StoreContext::new(Arc::clone(&store), &self.table_url)?;
        let emit_merge_metadata = file.rewrite.as_ref().is_some_and(|r| r.emit_merge_metadata);
        let schema = file
            .rewrite
            .as_ref()
            .map(|rewrite| Arc::new(rewrite.read_schema.clone()))
            .unwrap_or_else(|| Arc::clone(&self.file_schema));
        let mut table_schema = TableSchema::builder(Arc::clone(&schema));
        if emit_merge_metadata {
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
        let object_store_url = self.object_store_url()?;
        let input_file_metadata = self
            .input_file_projection
            .as_ref()
            .filter(|_| !emit_merge_metadata)
            .map(|_| InputFileMetadata::try_new(&object_store_url, &partitioned))
            .transpose()?;

        // Partition `self.predicate` into MoR-safe pushdown conjuncts vs post-delete conjuncts
        // when running an ordinary MoR read (`!emit_merge_metadata`).
        let parquet_opts = crate::datasource::parquet::parquet_options(
            &schema,
            !emit_merge_metadata && file.nan_free,
            self.context
                .session_config()
                .options()
                .execution
                .parquet
                .clone(),
        );
        let mut safe_mor_predicate: Option<Arc<dyn PhysicalExpr>> = None;
        let mut post_delete_predicate: Option<Arc<dyn PhysicalExpr>> = None;
        if !emit_merge_metadata
            && let (Some(pred), Some(rewrite)) = (&self.predicate, file.rewrite.as_ref())
        {
            let has_row_deletes =
                !rewrite.equality_deletes.is_empty() || !rewrite.positional_deletes.is_empty();
            let mut safe_conjuncts = Vec::new();
            let mut post_conjuncts = Vec::new();
            for conjunct in datafusion::physical_expr::utils::split_conjunction(pred) {
                let Some((rebound, had_cast)) =
                    rebind_expr_to_read_schema(conjunct, &self.file_schema, &schema)?
                else {
                    continue;
                };
                if !had_cast
                    && let Some(safe) = map_and_validate_delete_apply_filter(
                        &rebound,
                        None,
                        &schema,
                        &rewrite.iceberg_schema,
                        has_row_deletes,
                    )?
                {
                    let is_dynamic = safe
                        .exists(|e| {
                            Ok(e.is::<datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr>())
                        })
                        .unwrap_or(false);
                    if !parquet_opts.global.pushdown_filters && !is_dynamic {
                        post_conjuncts.push(Arc::clone(&rebound));
                    }
                    safe_conjuncts.push(safe);
                } else {
                    post_conjuncts.push(rebound);
                }
            }
            if !safe_conjuncts.is_empty() {
                safe_mor_predicate = Some(datafusion::physical_expr::conjunction(safe_conjuncts));
            }
            if !post_conjuncts.is_empty() {
                post_delete_predicate =
                    Some(datafusion::physical_expr::conjunction(post_conjuncts));
            }
        }

        let reader = Arc::new(CachedParquetFileReaderFactory::new(
            store,
            scoped_file_metadata_cache(
                self.context
                    .runtime_env()
                    .cache_manager
                    .get_file_metadata_cache(),
                &object_store_url,
                &self.context.session_id(),
            ),
        ));
        // For ordinary MoR reads (`!emit_merge_metadata`), push down column projection to
        // `ParquetSource` so unused wide columns are skipped at the Parquet column-chunk level
        // while still retaining equality-delete key columns and predicate columns.
        let mor_projection: Option<Vec<usize>> = if !emit_merge_metadata {
            let mut needed = std::collections::BTreeSet::new();
            for field in self.scan_output_schema.fields() {
                if let Ok(idx) = schema.index_of(field.name()) {
                    needed.insert(idx);
                }
            }
            if let Some(rewrite) = file.rewrite.as_ref() {
                for eq in &rewrite.equality_deletes {
                    for kf in
                        resolve_equality_key_fields(&rewrite.iceberg_schema, &eq.equality_ids)?
                    {
                        if let Some(root) = kf.data_column_path.first()
                            && let Ok(idx) = schema.index_of(root)
                        {
                            needed.insert(idx);
                        }
                    }
                }
            }
            for expr in safe_mor_predicate
                .iter()
                .chain(post_delete_predicate.iter())
            {
                expr.apply(|node| {
                    if let Some(col) = node.downcast_ref::<Column>() {
                        needed.insert(col.index());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            if needed.is_empty() && !schema.fields().is_empty() {
                needed.insert(0);
            }
            (needed.len() < schema.fields().len()).then(|| needed.into_iter().collect())
        } else {
            None
        };

        let delete_apply_predicate = match (&safe_mor_predicate, &mor_projection) {
            (Some(pred), Some(indices)) => Some(remap_columns_after_projection(pred, indices)?),
            (Some(pred), None) => Some(Arc::clone(pred)),
            (None, _) => None,
        };
        if let (Some(pred), Some(indices)) = (&mut post_delete_predicate, &mor_projection) {
            *pred = remap_columns_after_projection(pred, indices)?;
        }

        let mut source = with_parquet_options(ParquetSource::new(table_schema), parquet_opts)
            .with_parquet_file_reader_factory(reader);
        if let Some(pred) = &safe_mor_predicate {
            source = source.with_predicate(Arc::clone(pred));
        }
        let config = FileScanConfigBuilder::new(object_store_url, Arc::new(source))
            .with_file_groups(vec![FileGroup::from(vec![partitioned])])
            .with_projection_indices(mor_projection)?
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
            if rewrite.emit_merge_metadata {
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
            }
            if !rewrite.positional_deletes.is_empty() || !rewrite.equality_deletes.is_empty() {
                scan = Arc::new(
                    IcebergDeleteApplyExec::new(
                        scan,
                        file.path,
                        rewrite.positional_deletes,
                        rewrite.equality_deletes,
                        self.table_url.to_string(),
                        rewrite.iceberg_schema,
                    )
                    .with_prune_meta(file.prune_meta)
                    .with_predicate(delete_apply_predicate)
                    .with_equality_delete_cache(Arc::clone(&self.eq_delete_cache)),
                );
            }
        }
        if let Some(post_pred) = post_delete_predicate {
            scan = Arc::new(datafusion::physical_plan::filter::FilterExec::try_new(
                post_pred, scan,
            )?);
        }
        let target_schema = if emit_merge_metadata {
            &self.output_schema
        } else {
            &self.scan_output_schema
        };
        // Historical equality keys may also be nested inside a still-visible struct.
        let read_schema = scan.schema();
        if &read_schema != target_schema {
            let expressions = target_schema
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
            scan = Arc::new(ProjectionExec::try_new(expressions, scan)?);
        }
        let stream = scan.execute(0, Arc::clone(&self.context))?;
        match (&self.input_file_projection, input_file_metadata) {
            (Some(proj), Some(meta)) if !emit_merge_metadata => {
                project_input_file_metadata_stream(stream, proj, &meta)
            }
            _ => Ok(stream),
        }
    }

    /// Scan consecutive entries of the same format using the matching reader.
    async fn build_next_scan(&mut self) -> Result<()> {
        if let Some(predicate) = self.predicate.as_ref().map(Arc::clone)
            && !self.pending_files.is_empty()
        {
            let current_gen =
                datafusion::physical_expr_common::physical_expr::snapshot_generation(&predicate);
            if self
                .last_pruned_generation
                .is_none_or(|prev| prev != current_gen)
            {
                let buffered: Vec<ScanFile> = self.pending_files.drain(..).collect();
                let kept = self.prune_scan_files(buffered)?;
                self.pending_files.extend(kept);
            }
        }
        let Some(front_has_rewrite) = self
            .pending_files
            .front()
            .map(|file| file.rewrite.is_some())
        else {
            return Ok(());
        };
        if front_has_rewrite {
            let Some(file) = self.pending_files.pop_front() else {
                return Ok(());
            };
            let stream = self.build_rewrite_scan(file)?;
            self.current_scan = Some(Box::pin(RecordBatchStreamAdapter::new(
                self.output_schema.clone(),
                stream,
            )));
            return Ok(());
        }
        let Some(format) = self.pending_files.front().map(|file| file.format) else {
            return Ok(());
        };
        let count = self
            .pending_files
            .iter()
            .take_while(|file| file.format == format && file.rewrite.is_none())
            .count();
        let files: Vec<_> = self.pending_files.drain(..count).collect();
        if self.output_schema.fields().is_empty() && self.predicate.is_none() {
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

        let object_store = self
            .context
            .runtime_env()
            .object_store_registry
            .get_store(&self.table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let store_ctx = StoreContext::new(Arc::clone(&object_store), &self.table_url)?;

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

        let object_store_url = self.object_store_url()?;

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
        let metadata_cache = scoped_file_metadata_cache(
            context
                .runtime_env()
                .cache_manager
                .get_file_metadata_cache(),
            object_store_url,
            &context.session_id(),
        );
        let file_groups = load_parquet_scan_metadata(
            file_groups,
            &object_store,
            &metadata_cache,
            parquet_options.global.metadata_size_hint,
            context
                .session_config()
                .options()
                .execution
                .meta_fetch_concurrency
                .into(),
        )
        .await?;
        let reader_factory = Arc::new(CachedParquetFileReaderFactory::new(
            object_store,
            metadata_cache,
        ));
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
    eq_delete_cache: Arc<EqualityDeleteCache>,
    /// Whether each upstream partition owns a complete rewrite group.
    preserve_file_groups: bool,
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
            eq_delete_cache: Arc::new(EqualityDeleteCache::default()),
            preserve_file_groups: false,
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

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<FilterDescription> {
        // Upstream produces manifest/task metadata rows, not data rows.
        Ok(FilterDescription::new()
            .with_child(ChildFilterDescription::all_unsupported(&parent_filters)))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &datafusion::config::ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let num_filters = child_pushdown_result.parent_filters.len();
        let unsupported = vec![PushedDown::No; num_filters];
        if num_filters == 0 || self.limit.is_some() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                unsupported,
            ));
        }

        let existing_conjuncts: Vec<Arc<dyn PhysicalExpr>> = self
            .predicate
            .as_ref()
            .map(|p| {
                datafusion::physical_expr::utils::split_conjunction(p)
                    .into_iter()
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        let mut accepted = Vec::new();
        for item in child_pushdown_result.parent_filters {
            let filter = item.filter;
            let is_volatile = filter.exists(|e| Ok(e.is_volatile_node())).unwrap_or(true);
            if is_volatile || expression_references_input_file_metadata(&filter) {
                continue;
            }
            let Some(mapped) = map_iceberg_output_filter_to_file_schema(
                &filter,
                self.input_file_projection.as_ref(),
                self.projection.as_deref(),
                &self.file_schema,
            )?
            else {
                continue;
            };
            if !is_infallible_pruning_expr(&mapped) {
                continue;
            }
            if existing_conjuncts
                .iter()
                .chain(accepted.iter())
                .any(|existing| existing.as_ref() == mapped.as_ref())
            {
                continue;
            }
            accepted.push(mapped);
        }

        if accepted.is_empty() {
            return Ok(FilterPushdownPropagation::with_parent_pushdown_result(
                unsupported,
            ));
        }

        let combined = match &self.predicate {
            Some(existing) => datafusion::physical_expr::conjunction(
                std::iter::once(Arc::clone(existing)).chain(accepted),
            ),
            None => datafusion::physical_expr::conjunction(accepted),
        };

        let updated_input =
            propagate_pruning_to_manifest_scan(&self.input, &self.file_schema, &combined)?;

        let mut updated = self.clone();
        updated.input = updated_input;
        updated.predicate = Some(combined);
        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(unsupported)
                .with_updated_node(Arc::new(updated)),
        )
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
                        let files = st.prune_scan_files(files)?;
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

fn remap_columns_after_projection(
    expr: &Arc<dyn PhysicalExpr>,
    projected_indices: &[usize],
) -> Result<Arc<dyn PhysicalExpr>> {
    Ok(Arc::clone(expr)
        .transform_up(|node| {
            if let Some(col) = node.downcast_ref::<Column>() {
                let new_idx = projected_indices.binary_search(&col.index()).map_err(|_| {
                    DataFusionError::Internal(format!(
                        "Column {}@{} missing from MoR projection {:?}",
                        col.name(),
                        col.index(),
                        projected_indices
                    ))
                })?;
                return Ok(Transformed::yes(
                    Arc::new(Column::new(col.name(), new_idx)) as _
                ));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

fn rebind_expr_to_read_schema(
    expr: &Arc<dyn PhysicalExpr>,
    file_schema: &SchemaRef,
    read_schema: &SchemaRef,
) -> Result<Option<(Arc<dyn PhysicalExpr>, bool)>> {
    let mut invalid = false;
    let mut had_cast = false;
    let rebound = Arc::clone(expr)
        .transform_up(|node| {
            if let Some(col) = node.downcast_ref::<Column>() {
                if col.index() >= file_schema.fields().len() {
                    invalid = true;
                    return Ok(Transformed::no(node));
                }
                let target_field = file_schema.field(col.index());
                let Ok(read_idx) = read_schema.index_of(target_field.name()) else {
                    invalid = true;
                    return Ok(Transformed::no(node));
                };
                let read_field = &read_schema.fields()[read_idx];
                let col_expr: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(read_field.name(), read_idx));
                if read_field.data_type() == target_field.data_type()
                    && read_field.is_nullable() == target_field.is_nullable()
                {
                    return Ok(Transformed::yes(col_expr));
                }
                had_cast = true;
                return Ok(Transformed::yes(Arc::new(
                    SchemaEvolutionCastColumnExpr::new_with_matching(
                        col_expr,
                        read_field.clone(),
                        Arc::clone(&file_schema.fields()[col.index()]),
                        None,
                        StructFieldMatching::FieldId,
                    ),
                ) as _));
            }
            Ok(Transformed::no(node))
        })?
        .data;
    if invalid {
        return Ok(None);
    }
    Ok(Some((rebound, had_cast)))
}

fn map_iceberg_output_filter_to_file_schema(
    filter: &Arc<dyn PhysicalExpr>,
    input_file_projection: Option<&ProjectionExprs>,
    projection: Option<&[usize]>,
    file_schema: &SchemaRef,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let scan_filter = if let Some(proj) = input_file_projection {
        let mut invalid = false;
        let rewritten = Arc::clone(filter)
            .transform_up(|node| {
                if let Some(col) = node.downcast_ref::<Column>() {
                    let Some(pe) = proj.as_ref().get(col.index()) else {
                        invalid = true;
                        return Ok(Transformed::no(node));
                    };
                    if expression_references_input_file_metadata(&pe.expr) {
                        invalid = true;
                        return Ok(Transformed::no(node));
                    }
                    return Ok(Transformed::yes(Arc::clone(&pe.expr)));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        if invalid || expression_references_input_file_metadata(&rewritten) {
            return Ok(None);
        }
        rewritten
    } else {
        Arc::clone(filter)
    };

    let mut invalid = false;
    let mapped = scan_filter
        .transform_up(|node| {
            if let Some(col) = node.downcast_ref::<Column>() {
                let file_idx = match projection {
                    Some(indices) => {
                        let Some(&idx) = indices.get(col.index()) else {
                            invalid = true;
                            return Ok(Transformed::no(node));
                        };
                        idx
                    }
                    None => col.index(),
                };
                if file_idx >= file_schema.fields().len() {
                    invalid = true;
                    return Ok(Transformed::no(node));
                }
                let field = file_schema.field(file_idx);
                return Ok(Transformed::yes(
                    Arc::new(Column::new(field.name(), file_idx)) as _,
                ));
            }
            Ok(Transformed::no(node))
        })?
        .data;

    if invalid {
        return Ok(None);
    }
    Ok(Some(mapped))
}

fn propagate_pruning_to_manifest_scan(
    plan: &Arc<dyn ExecutionPlan>,
    file_schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(manifest_scan) = plan.downcast_ref::<IcebergManifestScanExec>() {
        let updated = manifest_scan
            .clone()
            .with_dynamic_pruning(Some(ManifestDynamicPruning {
                file_schema: Arc::clone(file_schema),
                predicate: Arc::clone(predicate),
            }));
        return Ok(Arc::new(updated));
    }
    let children = plan.children();
    if children.len() != 1 {
        return Ok(Arc::clone(plan));
    }
    let new_child = propagate_pruning_to_manifest_scan(children[0], file_schema, predicate)?;
    if Arc::ptr_eq(&new_child, children[0]) {
        return Ok(Arc::clone(plan));
    }
    replace_children_if_necessary(Arc::clone(plan), vec![new_child])
}
