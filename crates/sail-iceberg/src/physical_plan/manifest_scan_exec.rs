// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::{DataFusionError, Result};
use futures::stream::{self, TryStreamExt};
use url::Url;

use crate::datasource::partition_defaults::IdentityPartitionDefaults;
use crate::datasource::predicate::Predicate;
use crate::datasource::pruning::{
    DataFilePruneMeta, is_iceberg_pruning_always_true, prune_iceberg_files_by_physical_predicate,
};
use crate::datasource::type_converter::{apply_name_mapping, iceberg_schema_to_arrow};
use crate::io::{
    StoreContext, load_delete_file_index_with_predicate, load_manifest as io_load_manifest,
    load_snapshot_manifest_list,
};
use crate::physical_plan::file_tasks_exec::{
    COL_FILE_PRUNE_META, COL_IDENTITY_PARTITION_DEFAULTS, COL_REWRITE_SCAN_CONTEXT,
    RewriteScanContext,
};
use crate::spec::delete_index::{DeleteFileIndex, EqualityDeleteFile, PositionDeleteFile};
use crate::spec::{
    FormatVersion, ManifestContentType, ManifestFile, ManifestList, ManifestStatus, NameMapping,
    PartitionSpec, Schema as IcebergSchema, Snapshot,
};

const fn default_format_version() -> FormatVersion {
    FormatVersion::V2
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ManifestPruning {
    pub(crate) predicate: Predicate,
    pub(crate) specs: Vec<PartitionSpec>,
    pub(crate) floating_field_ids: Option<Vec<i32>>,
    pub(crate) limit: Option<usize>,
    #[serde(default)]
    pub(crate) iceberg_schema: Option<IcebergSchema>,
    #[serde(default = "default_format_version")]
    pub(crate) format_version: FormatVersion,
    #[serde(default)]
    pub(crate) schema_history: Vec<IcebergSchema>,
    #[serde(default)]
    pub(crate) name_mapping: Option<NameMapping>,
}

impl ManifestPruning {
    pub fn unfiltered(specs: Vec<PartitionSpec>, iceberg_schema: Option<IcebergSchema>) -> Self {
        Self {
            predicate: Predicate::Constant(Some(true)),
            specs,
            floating_field_ids: None,
            limit: None,
            iceberg_schema,
            format_version: FormatVersion::V2,
            schema_history: Vec::new(),
            name_mapping: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ManifestDynamicPruning {
    pub file_schema: SchemaRef,
    pub predicate: Arc<dyn PhysicalExpr>,
}

/// Column names for the metadata batch produced by `IcebergManifestScanExec`.
pub const COL_FILE_PATH: &str = "file_path";
pub const COL_FILE_FORMAT: &str = "file_format";
pub const COL_RECORD_COUNT: &str = "record_count";
pub const COL_FILE_SIZE_IN_BYTES: &str = "file_size_in_bytes";
pub const COL_PARTITION_SPEC_ID: &str = "partition_spec_id";
pub const COL_CONTENT_TYPE: &str = "content_type";
pub const COL_NAN_FREE: &str = "nan_free";
pub const COL_ADDED_SNAPSHOT_ID: &str = "added_snapshot_id";

/// Returns the Arrow schema used by the manifest scan metadata batch.
pub fn manifest_scan_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(COL_FILE_PATH, DataType::Utf8, false),
        Field::new(COL_FILE_FORMAT, DataType::Utf8, false),
        Field::new(COL_RECORD_COUNT, DataType::UInt64, false),
        Field::new(COL_FILE_SIZE_IN_BYTES, DataType::UInt64, false),
        Field::new(COL_PARTITION_SPEC_ID, DataType::Int32, false),
        Field::new(COL_CONTENT_TYPE, DataType::Utf8, false),
        Field::new(COL_NAN_FREE, DataType::Boolean, false),
        Field::new(COL_ADDED_SNAPSHOT_ID, DataType::Int64, true),
    ]))
}

/// Physical execution plan that scans Iceberg manifests from the snapshot's manifest list
/// and produces data file metadata as an Arrow `RecordBatch`.
#[derive(Debug, Clone)]
pub struct IcebergManifestScanExec {
    table_url: String,
    snapshot: Snapshot,
    pruning: ManifestPruning,
    dynamic_pruning: Option<ManifestDynamicPruning>,
    output_schema: SchemaRef,
    cache: Arc<PlanProperties>,
}

impl IcebergManifestScanExec {
    pub fn new(table_url: String, snapshot: Snapshot, pruning: ManifestPruning) -> Self {
        let mut fields = manifest_scan_schema().fields().to_vec();
        fields.push(Arc::new(Field::new(
            COL_IDENTITY_PARTITION_DEFAULTS,
            DataType::Utf8,
            true,
        )));
        fields.push(Arc::new(Field::new(
            COL_REWRITE_SCAN_CONTEXT,
            DataType::Utf8,
            true,
        )));
        fields.push(Arc::new(Field::new(
            COL_FILE_PRUNE_META,
            DataType::Utf8,
            true,
        )));
        let output_schema = Arc::new(Schema::new(fields));
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema.clone()),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            table_url,
            snapshot,
            pruning,
            dynamic_pruning: None,
            output_schema,
            cache,
        }
    }

    pub fn with_dynamic_pruning(mut self, dynamic_pruning: Option<ManifestDynamicPruning>) -> Self {
        self.dynamic_pruning = dynamic_pruning;
        self
    }

    pub fn dynamic_pruning(&self) -> Option<&ManifestDynamicPruning> {
        self.dynamic_pruning.as_ref()
    }

    pub fn table_url(&self) -> &str {
        &self.table_url
    }

    pub fn pruning(&self) -> &ManifestPruning {
        &self.pruning
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }
}

impl DisplayAs for IcebergManifestScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "IcebergManifestScanExec: table_url={}, snapshot_id={}",
                    self.table_url,
                    self.snapshot.snapshot_id()
                )
            }
        }
    }
}

#[async_trait]
impl ExecutionPlan for IcebergManifestScanExec {
    fn name(&self) -> &str {
        "IcebergManifestScanExec"
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.dynamic_pruning.iter().map(|dp| &dp.predicate),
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
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Plan(
                "IcebergManifestScanExec does not accept children".to_string(),
            ))
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![]
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let table_url = self.table_url.clone();
        let snapshot = self.snapshot.clone();
        let schema = self.output_schema.clone();
        let pruning = self.pruning.clone();
        let dynamic_pruning = self.dynamic_pruning.clone();
        let target_partitions = context.session_config().target_partitions().max(1);

        // Phase 1: Load the manifest list (a single lightweight metadata file).
        let init = async move {
            let table_url_parsed =
                Url::parse(&table_url).map_err(|e| DataFusionError::External(Box::new(e)))?;
            let object_store = context
                .runtime_env()
                .object_store_registry
                .get_store(&table_url_parsed)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let store_ctx = StoreContext::new(object_store, &table_url_parsed)?;

            let manifest_list = load_snapshot_manifest_list(&store_ctx, &snapshot).await?;
            let has_delete_manifests = manifest_list
                .entries()
                .iter()
                .any(|m| m.content == ManifestContentType::Deletes);

            // Collect data manifests filtered by partition summaries.
            let data_manifests: Vec<ManifestFile> = manifest_list
                .entries()
                .iter()
                .filter(|m| m.content == ManifestContentType::Data)
                .filter(|manifest| {
                    let spec = pruning
                        .specs
                        .iter()
                        .find(|spec| spec.spec_id() == manifest.partition_spec_id);
                    spec.zip(manifest.partitions.as_ref())
                        .is_none_or(|(spec, summaries)| {
                            pruning.predicate.manifest(spec, summaries).may_match()
                        })
                })
                .cloned()
                .collect();

            let pending_delete_manifests: Option<ManifestList> =
                has_delete_manifests.then_some(manifest_list);

            Ok::<_, DataFusionError>((
                store_ctx,
                data_manifests,
                pending_delete_manifests,
                schema,
                pruning,
                dynamic_pruning,
            ))
        };

        // Phase 2: Stream one RecordBatch per manifest file to cap peak memory usage
        // and improve time-to-first-row for large tables. Delete manifests (if any) are
        // loaded lazily only when at least one data file survives static + dynamic pruning!
        let stream = stream::once(init)
            .map_ok(
                |(
                    store_ctx,
                    manifests,
                    pending_delete_manifests,
                    schema,
                    pruning,
                    dynamic_pruning,
                )| {
                    stream::try_unfold(
                        (
                            store_ctx,
                            manifests,
                            pending_delete_manifests,
                            None::<DeleteFileIndex>,
                            0usize,
                            schema,
                            pruning,
                            dynamic_pruning,
                        ),
                        |(
                            store_ctx,
                            manifests,
                            mut pending_delete_manifests,
                            mut delete_index,
                            mut idx,
                            schema,
                            mut pruning,
                            dynamic_pruning,
                        )| async move {
                            while idx < manifests.len() {
                                if pruning.limit == Some(0) {
                                    return Ok(None);
                                }
                                let manifest_meta = &manifests[idx];
                                let manifest_path = manifest_meta.manifest_path.clone();
                                let partition_spec_id = manifest_meta.partition_spec_id;
                                let manifest_snapshot_id = manifest_meta.added_snapshot_id;
                                let parent_seq = manifest_meta.sequence_number;
                                let mut inherited_next_row_id = manifest_meta.first_row_id;
                                idx += 1;

                                let manifest =
                                    io_load_manifest(&store_ctx, manifest_path.as_str()).await?;

                                let mut candidates = Vec::new();
                                let mut candidate_metas = Vec::new();

                                for entry_ref in manifest.entries() {
                                    if pruning.limit == Some(0) {
                                        break;
                                    }
                                    let entry = entry_ref.as_ref();
                                    if !matches!(
                                        entry.status,
                                        ManifestStatus::Added | ManifestStatus::Existing
                                    ) {
                                        continue;
                                    }

                                    let mut df = entry.data_file.clone();
                                    df.partition_spec_id = partition_spec_id;
                                    if df.first_row_id.is_none() {
                                        df.first_row_id = inherited_next_row_id;
                                        if let Some(next_row_id) = &mut inherited_next_row_id {
                                            let count =
                                                i64::try_from(df.record_count).map_err(|e| {
                                                    datafusion_common::plan_datafusion_err!(
                                                        "Iceberg row count overflow: {e}"
                                                    )
                                                })?;
                                            *next_row_id = next_row_id
                                                .checked_add(count)
                                                .ok_or_else(|| {
                                                    datafusion_common::plan_datafusion_err!(
                                                        "Iceberg row ID overflow"
                                                    )
                                                })?;
                                        }
                                    }
                                    let data_seq = entry.sequence_number.unwrap_or(parent_seq);
                                    let spec = pruning
                                        .specs
                                        .iter()
                                        .find(|spec| spec.spec_id() == partition_spec_id);
                                    if !pruning.predicate.file(&df, spec).may_match() {
                                        continue;
                                    }
                                    let meta = DataFilePruneMeta::from_data_file(
                                        &df,
                                        &pruning.specs,
                                        pruning.iceberg_schema.as_ref(),
                                    );
                                    candidates.push((
                                        df,
                                        entry.snapshot_id.unwrap_or(manifest_snapshot_id),
                                        data_seq,
                                    ));
                                    candidate_metas.push(meta);
                                }

                                if candidates.is_empty() {
                                    continue;
                                }

                                let keep_mask = if let Some(dp) = &dynamic_pruning
                                    && !is_iceberg_pruning_always_true(
                                        &dp.file_schema,
                                        &dp.predicate,
                                    ) {
                                    let refs: Vec<Option<&DataFilePruneMeta>> =
                                        candidate_metas.iter().map(Some).collect();
                                    prune_iceberg_files_by_physical_predicate(
                                        &refs,
                                        &dp.file_schema,
                                        &dp.predicate,
                                    )?
                                } else {
                                    vec![true; candidates.len()]
                                };

                                if !keep_mask.iter().any(|&k| k) {
                                    continue;
                                }

                                // Lazily build DeleteFileIndex only when at least one data file
                                // survives both static and dynamic manifest-entry pruning!
                                if delete_index.is_none()
                                    && let Some(ml) = pending_delete_manifests.take()
                                {
                                    let current_min_seq = candidates
                                        .iter()
                                        .zip(keep_mask.iter())
                                        .filter_map(|((_, _, seq), &keep)| keep.then_some(*seq))
                                        .min();
                                    let future_min_seq = manifests[idx..]
                                        .iter()
                                        .map(|m| {
                                            if m.min_sequence_number > 0 {
                                                m.min_sequence_number
                                            } else {
                                                m.sequence_number
                                            }
                                        })
                                        .min();
                                    let min_data_seq = match (current_min_seq, future_min_seq) {
                                        (Some(a), Some(b)) => Some(a.min(b)),
                                        (Some(a), None) => Some(a),
                                        (None, Some(b)) => Some(b),
                                        (None, None) => None,
                                    };
                                    delete_index = Some(
                                        load_delete_file_index_with_predicate(
                                            &pruning.specs,
                                            pruning.format_version,
                                            &store_ctx,
                                            &ml,
                                            Some(&pruning.predicate),
                                            min_data_seq,
                                        )
                                        .await?,
                                    );
                                }

                                let mut file_paths = Vec::new();
                                let mut file_formats = Vec::new();
                                let mut record_counts = Vec::new();
                                let mut file_sizes = Vec::new();
                                let mut partition_spec_ids = Vec::new();
                                let mut content_types = Vec::new();
                                let mut nan_free = Vec::new();
                                let mut added_snapshot_ids = Vec::new();
                                let mut identity_defaults_jsons = Vec::new();
                                let mut rewrite_context_jsons = Vec::new();
                                let mut prune_meta_jsons = Vec::new();

                                for (((df, snap_id, data_seq), meta), keep) in
                                    candidates.into_iter().zip(candidate_metas).zip(keep_mask)
                                {
                                    if !keep {
                                        continue;
                                    }
                                    if pruning.limit == Some(0) {
                                        break;
                                    }

                                    let matched_deletes = delete_index
                                        .as_ref()
                                        .map(|didx| didx.for_data_file(&df, data_seq));
                                    let has_deletes =
                                        matched_deletes.as_ref().is_some_and(|d| !d.is_empty());

                                    if !has_deletes
                                        && dynamic_pruning.is_none()
                                        && let Some(remaining) = &mut pruning.limit
                                    {
                                        *remaining = remaining.saturating_sub(
                                            usize::try_from(df.record_count())
                                                .unwrap_or(usize::MAX),
                                        );
                                    }

                                    let (defaults_json, rewrite_json) =
                                        if let Some(current_schema) =
                                            pruning.iceberg_schema.as_ref()
                                        {
                                            let read_ice_schema = if let Some(dels) =
                                                matched_deletes.as_ref().filter(|d| !d.is_empty())
                                            {
                                                crate::equality_schema::equality_read_schema(
                                                    current_schema,
                                                    &pruning.schema_history,
                                                    dels.equality.iter().flat_map(|d| {
                                                        d.data_file.equality_ids.iter().copied()
                                                    }),
                                                )?
                                            } else {
                                                current_schema.clone()
                                            };
                                            let defaults = IdentityPartitionDefaults::from_file(
                                                &df,
                                                &pruning.specs,
                                                &read_ice_schema,
                                            )?;
                                            let defaults_str = (!defaults.is_empty())
                                                .then(|| serde_json::to_string(&defaults))
                                                .transpose()
                                                .map_err(|e| {
                                                    DataFusionError::External(Box::new(e))
                                                })?;
                                            let ctx_str = if let Some(dels) =
                                                matched_deletes.filter(|d| !d.is_empty())
                                            {
                                                let mut arrow_read_schema =
                                                    iceberg_schema_to_arrow(&read_ice_schema)?;
                                                if let Some(mapping) = &pruning.name_mapping {
                                                    arrow_read_schema = apply_name_mapping(
                                                        &arrow_read_schema,
                                                        mapping,
                                                    )?;
                                                }
                                                let ctx = RewriteScanContext {
                                                    read_schema: arrow_read_schema,
                                                    iceberg_schema: read_ice_schema,
                                                    positional_deletes: dels
                                                        .positional
                                                        .iter()
                                                        .map(|d| {
                                                            PositionDeleteFile::try_from(
                                                                &d.data_file,
                                                            )
                                                        })
                                                        .collect::<Result<_>>()?,
                                                    equality_deletes: dels
                                                        .equality
                                                        .iter()
                                                        .map(|d| {
                                                            EqualityDeleteFile::try_from(
                                                                &d.data_file,
                                                            )
                                                        })
                                                        .collect::<Result<_>>()?,
                                                    first_row_id: df.first_row_id,
                                                    data_sequence_number: data_seq,
                                                    preserve_lineage: false,
                                                    emit_merge_metadata: false,
                                                };
                                                Some(serde_json::to_string(&ctx).map_err(|e| {
                                                    DataFusionError::External(Box::new(e))
                                                })?)
                                            } else {
                                                None
                                            };
                                            (defaults_str, ctx_str)
                                        } else {
                                            (None, None)
                                        };

                                    let meta_json = serde_json::to_string(&meta)
                                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                                    file_paths.push(df.file_path().to_string());
                                    file_formats.push(df.file_format().as_action_str().to_string());
                                    record_counts.push(df.record_count());
                                    file_sizes.push(df.file_size_in_bytes());
                                    partition_spec_ids.push(partition_spec_id);
                                    content_types
                                        .push(df.content_type().as_action_str().to_string());
                                    nan_free.push(pruning.floating_field_ids.as_ref().is_some_and(
                                        |ids| {
                                            ids.iter()
                                                .all(|id| df.nan_value_counts.get(id) == Some(&0))
                                        },
                                    ));
                                    added_snapshot_ids.push(snap_id);
                                    identity_defaults_jsons.push(defaults_json);
                                    rewrite_context_jsons.push(rewrite_json);
                                    prune_meta_jsons.push(Some(meta_json));
                                }

                                if file_paths.is_empty() {
                                    continue;
                                }

                                let batch = RecordBatch::try_new(
                                    schema.clone(),
                                    vec![
                                        Arc::new(StringArray::from(file_paths)),
                                        Arc::new(StringArray::from(file_formats)),
                                        Arc::new(UInt64Array::from(record_counts)),
                                        Arc::new(UInt64Array::from(file_sizes)),
                                        Arc::new(Int32Array::from(partition_spec_ids)),
                                        Arc::new(StringArray::from(content_types)),
                                        Arc::new(BooleanArray::from(nan_free)),
                                        Arc::new(Int64Array::from(added_snapshot_ids)),
                                        Arc::new(StringArray::from(identity_defaults_jsons)),
                                        Arc::new(StringArray::from(rewrite_context_jsons)),
                                        Arc::new(StringArray::from(prune_meta_jsons)),
                                    ],
                                )?;
                                return Ok(Some((
                                    batch,
                                    (
                                        store_ctx,
                                        manifests,
                                        pending_delete_manifests,
                                        delete_index,
                                        idx,
                                        schema,
                                        pruning,
                                        dynamic_pruning,
                                    ),
                                )));
                            }
                            Ok::<_, DataFusionError>(None)
                        },
                    )
                },
            )
            .try_flatten()
            .map_ok(move |batch| {
                let chunk_size = batch.num_rows().div_ceil(target_partitions).max(1);
                let slices: Vec<Result<RecordBatch>> = (0..batch.num_rows())
                    .step_by(chunk_size)
                    .map(
                        |offset| Ok(batch.slice(offset, chunk_size.min(batch.num_rows() - offset))),
                    )
                    .collect();
                stream::iter(slices)
            })
            .try_flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.output_schema.clone(),
            stream,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_scan_schema_has_expected_columns() {
        let schema = manifest_scan_schema();
        assert_eq!(schema.fields().len(), 8);
        assert!(schema.field_with_name(COL_FILE_PATH).is_ok());
        assert!(schema.field_with_name(COL_FILE_FORMAT).is_ok());
        assert!(schema.field_with_name(COL_RECORD_COUNT).is_ok());
        assert!(schema.field_with_name(COL_FILE_SIZE_IN_BYTES).is_ok());
        assert!(schema.field_with_name(COL_PARTITION_SPEC_ID).is_ok());
        assert!(schema.field_with_name(COL_CONTENT_TYPE).is_ok());
        assert!(schema.field_with_name(COL_NAN_FREE).is_ok());
        assert!(schema.field_with_name(COL_ADDED_SNAPSHOT_ID).is_ok());
    }
}
