// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::fmt::{Debug, Display, Formatter};
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::{Array, RecordBatch, StringBuilder, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::object_store::{ObjectStoreRegistry, ObjectStoreUrl};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, EvaluationType, SchedulingType,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_common::cast::{as_string_array, as_uint64_array};
use datafusion_common::{Result, exec_err, internal_datafusion_err, internal_err};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    UploadPart,
};
use sail_cache::scope::ListingCacheInvalidation;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::datasource::CatalogFileCommit;
use sail_common_datafusion::error::NonRetryableError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use url::{Position, Url};
use uuid::Uuid;

use crate::listing::catalog_commit::{
    PreparedCatalogCommit, PublishMoveOutcome, canonical_store_identity,
    catalog_commit_cache_invalidation, combine_rollback_errors, delete_objects_by_store,
    delete_store_paths, execute_catalog_table_replace, finalize_catalog_partitions,
    is_commit_state_unknown, is_not_found_or_not_dir_error, is_staged_object, join_raw_path,
    prepare_catalog_commit, probe_uncertain_destinations, publish_object_to_store,
    resolve_effective_store, restore_moved_aside_by_store, stage_aside_blockers_by_store,
};
use crate::listing::commit::{
    FileWriteOverwriteMode, WriteCommitGate, WriteCommitGates, commit_state_unknown, count_schema,
    run_to_end,
};
use crate::listing::staging::{PUBLISH_CONCURRENCY, Publisher};

/// Returns the hidden staging directory path for a staged listing write.
pub fn staging_directory_path(table_path: &Path, write_id: &Uuid) -> Path {
    table_path
        .clone()
        .join(format!("._sail_staging_{write_id}"))
}

/// Output schema emitted by [`StagedFileWriteExec`] to [`StagedFileWriteCommitExec`].
pub(crate) fn staged_writer_output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("partition", DataType::UInt64, false),
        Field::new("tasks", DataType::UInt64, false),
        Field::new("row_count", DataType::UInt64, false),
        Field::new("staged_path", DataType::Utf8, true),
        Field::new("relative_path", DataType::Utf8, true),
    ]))
}

/// Cleanup handle for a staged non-Parquet write whose job fails or is canceled
/// before [`StagedFileWriteCommitExec`] finishes.
#[derive(Debug, Clone)]
pub struct AbortedStagedWriteCleanup {
    store: Arc<dyn ObjectStore>,
    staging_path: Path,
    local_fs_root: bool,
    write_id: Uuid,
}

impl AbortedStagedWriteCleanup {
    pub fn from_exec(exec: &StagedFileWriteCommitExec, context: &TaskContext) -> Result<Self> {
        let store = context
            .runtime_env()
            .object_store(exec.object_store_url())?;
        let staging_path = staging_directory_path(exec.table_path(), exec.write_id());
        let local_fs_root = exec.object_store_url().as_str() == "file:///";
        Ok(Self {
            store,
            staging_path,
            local_fs_root,
            write_id: *exec.write_id(),
        })
    }

    pub fn write_id(&self) -> &Uuid {
        &self.write_id
    }

    pub async fn cleanup(&self) {
        cleanup_staging(&self.store, &self.staging_path, self.local_fs_root).await;
    }
}

/// Wraps a non-Parquet listing sink on workers so each task attempt writes into
/// an isolated `attempt-<uuid>` subdirectory under the write staging directory
/// and reports only the exact files completed by successful attempts.
#[derive(Debug, Clone)]
pub struct StagedFileWriteExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    staging_path: Path,
    properties: Arc<PlanProperties>,
}

impl StagedFileWriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        staging_path: Path,
    ) -> Self {
        let input_props = input.properties();
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(staged_writer_output_schema()),
                input_props.output_partitioning().clone(),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            input,
            object_store_url,
            staging_path,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn staging_path(&self) -> &Path {
        &self.staging_path
    }
}

impl DisplayAs for StagedFileWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: staging={}", self.name(), self.staging_path)
    }
}

impl ExecutionPlan for StagedFileWriteExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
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
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.staging_path.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let inner_store = context.runtime_env().object_store(&self.object_store_url)?;
        let attempt_id = Uuid::new_v4();
        let attempt_prefix = self
            .staging_path
            .clone()
            .join(format!("attempt-{attempt_id}"));
        let written: Arc<Mutex<Vec<(Path, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let attempt_store = Arc::new(AttemptStagingObjectStore {
            inner: Arc::clone(&inner_store),
            staging_path: self.staging_path.clone(),
            attempt_prefix,
            written: Arc::clone(&written),
        });
        let mut runtime = context.runtime_env().as_ref().clone();
        runtime.object_store_registry = Arc::new(AttemptObjectStoreRegistry {
            target_url: self.object_store_url.clone(),
            wrapped_store: Arc::clone(&attempt_store) as Arc<dyn ObjectStore>,
            fallback: Arc::clone(&context.runtime_env().object_store_registry),
        });
        let attempt_context = Arc::new(TaskContext::new(
            context.task_id(),
            context.session_id(),
            context.session_config().clone(),
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            Arc::new(runtime),
        ));
        let tasks = self
            .input
            .properties()
            .output_partitioning()
            .partition_count();
        let mut input_stream = self.input.execute(partition, attempt_context)?;
        let schema = self.schema();
        let output = stream::once(async move {
            let mut total_rows: u64 = 0;
            while let Some(item) = input_stream.next().await {
                match item {
                    Ok(batch) => {
                        if let Some(col) = batch.columns().first()
                            && let Ok(counts) = as_uint64_array(col)
                        {
                            for i in 0..counts.len() {
                                if !counts.is_null(i) {
                                    total_rows = total_rows.saturating_add(counts.value(i));
                                }
                            }
                        }
                    }
                    Err(error) => {
                        let written_paths: Vec<Path> = written
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .iter()
                            .map(|(path, _)| path.clone())
                            .collect();
                        let _ = delete_store_paths(&inner_store, written_paths).await;
                        return Err(error);
                    }
                }
            }
            let files: Vec<(Path, String)> = {
                let mut guard = written.lock().unwrap_or_else(PoisonError::into_inner);
                std::mem::take(&mut *guard)
            };
            staged_writer_output_batch(partition, tasks, total_rows, &files)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

fn staged_writer_output_batch(
    partition: usize,
    tasks: usize,
    total_rows: u64,
    files: &[(Path, String)],
) -> Result<RecordBatch> {
    if files.is_empty() {
        let mut staged = StringBuilder::with_capacity(1, 0);
        let mut relative = StringBuilder::with_capacity(1, 0);
        staged.append_null();
        relative.append_null();
        return Ok(RecordBatch::try_new(
            staged_writer_output_schema(),
            vec![
                Arc::new(UInt64Array::from(vec![partition as u64])),
                Arc::new(UInt64Array::from(vec![tasks as u64])),
                Arc::new(UInt64Array::from(vec![total_rows])),
                Arc::new(staged.finish()),
                Arc::new(relative.finish()),
            ],
        )?);
    }
    let mut counts = Vec::with_capacity(files.len());
    let mut staged = StringBuilder::with_capacity(files.len(), files.len() * 64);
    let mut relative = StringBuilder::with_capacity(files.len(), files.len() * 32);
    for (idx, (staged_path, rel_path)) in files.iter().enumerate() {
        counts.push(if idx == 0 { total_rows } else { 0 });
        staged.append_value(staged_path.as_ref());
        relative.append_value(rel_path);
    }
    Ok(RecordBatch::try_new(
        staged_writer_output_schema(),
        vec![
            Arc::new(UInt64Array::from(vec![partition as u64; files.len()])),
            Arc::new(UInt64Array::from(vec![tasks as u64; files.len()])),
            Arc::new(UInt64Array::from(counts)),
            Arc::new(staged.finish()),
            Arc::new(relative.finish()),
        ],
    )?)
}

#[derive(Debug)]
struct AttemptObjectStoreRegistry {
    target_url: ObjectStoreUrl,
    wrapped_store: Arc<dyn ObjectStore>,
    fallback: Arc<dyn ObjectStoreRegistry>,
}

impl AttemptObjectStoreRegistry {
    fn matches_target(&self, url: &Url) -> bool {
        let target: &Url = self.target_url.as_ref();
        url[..Position::BeforePath] == target[..Position::BeforePath]
    }
}

impl ObjectStoreRegistry for AttemptObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.fallback.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.fallback.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        if self.matches_target(url) {
            Ok(Arc::clone(&self.wrapped_store))
        } else {
            self.fallback.get_store(url)
        }
    }
}

#[derive(Debug)]
struct AttemptStagingObjectStore {
    inner: Arc<dyn ObjectStore>,
    staging_path: Path,
    attempt_prefix: Path,
    written: Arc<Mutex<Vec<(Path, String)>>>,
}

/// DataFusion applies PathPart encoding to the whole key=value segment after
/// the partition formatter escapes the value. Remove the staging encoding
/// before constructing a physical path, including paths in the attempt store.
fn append_staged_partition(base: Path, segment: &str) -> Result<Path> {
    let (key, value) = segment
        .rsplit_once('=')
        .ok_or_else(|| internal_datafusion_err!("invalid staged partition directory {segment}"))?;
    let key = percent_encoding::percent_decode_str(key)
        .decode_utf8()
        .map_err(|e| internal_datafusion_err!("invalid staged partition name: {e}"))?;
    let value = percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map_err(|e| internal_datafusion_err!("invalid staged partition value: {e}"))?;
    crate::listing::partition_write::append_partition_directory(base, &key, &value)
}

fn attempt_object_path(attempt_prefix: &Path, relative: &str) -> Result<Path> {
    relative
        .split('/')
        .try_fold(attempt_prefix.clone(), |path, segment| {
            if segment.contains('=')
                && let Ok(partition) = append_staged_partition(path.clone(), segment)
            {
                return Ok(partition);
            }
            join_raw_path(&path, segment)
        })
}

impl AttemptStagingObjectStore {
    fn rewrite_location(&self, location: &Path) -> Option<(Path, String)> {
        let rel = strip_prefix_relative(&self.staging_path, location).ok()?;
        let rewritten = attempt_object_path(&self.attempt_prefix, rel).ok()?;
        Some((rewritten, rel.to_string()))
    }
}

impl Display for AttemptStagingObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "AttemptStagingObjectStore({})", self.inner)
    }
}

#[derive(Debug)]
struct AttemptMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    staged_path: Path,
    relative_path: String,
    written: Arc<Mutex<Vec<(Path, String)>>>,
}

#[async_trait]
impl MultipartUpload for AttemptMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let result = self.inner.complete().await?;
        self.written
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((self.staged_path.clone(), self.relative_path.clone()));
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for AttemptStagingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let Some((rewritten, rel)) = self.rewrite_location(location) {
            let result = self.inner.put_opts(&rewritten, payload, opts).await?;
            self.written
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((rewritten, rel));
            Ok(result)
        } else {
            self.inner.put_opts(location, payload, opts).await
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if let Some((rewritten, rel)) = self.rewrite_location(location) {
            let inner = self.inner.put_multipart_opts(&rewritten, opts).await?;
            Ok(Box::new(AttemptMultipartUpload {
                inner,
                staged_path: rewritten,
                relative_path: rel,
                written: Arc::clone(&self.written),
            }))
        } else {
            self.inner.put_multipart_opts(location, opts).await
        }
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if let Some((rewritten, _)) = self.rewrite_location(location) {
            self.inner.get_opts(&rewritten, options).await
        } else {
            self.inner.get_opts(location, options).await
        }
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        if let Some((rewritten, _)) = self.rewrite_location(location) {
            self.inner.get_ranges(&rewritten, ranges).await
        } else {
            self.inner.get_ranges(location, ranges).await
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let staging_path = self.staging_path.clone();
        let attempt_prefix = self.attempt_prefix.clone();
        let mapped = locations.map(move |item| {
            item.map(|loc| {
                strip_prefix_relative(&staging_path, &loc)
                    .ok()
                    .and_then(|rel| attempt_object_path(&attempt_prefix, rel).ok())
                    .unwrap_or(loc)
            })
        });
        self.inner.delete_stream(Box::pin(mapped))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Some(p) = prefix
            && let Some((rewritten, _)) = self.rewrite_location(p)
        {
            return self.inner.list(Some(&rewritten));
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let rewritten_prefix = prefix
            .and_then(|p| self.rewrite_location(p))
            .map(|(p, _)| p);
        let rewritten_offset = self
            .rewrite_location(offset)
            .map(|(p, _)| p)
            .unwrap_or_else(|| offset.clone());
        self.inner
            .list_with_offset(rewritten_prefix.as_ref().or(prefix), &rewritten_offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        if let Some(p) = prefix
            && let Some((rewritten, _)) = self.rewrite_location(p)
        {
            return self.inner.list_with_delimiter(Some(&rewritten)).await;
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let from = self
            .rewrite_location(from)
            .map(|(p, _)| p)
            .unwrap_or_else(|| from.clone());
        let to = self
            .rewrite_location(to)
            .map(|(p, _)| p)
            .unwrap_or_else(|| to.clone());
        self.inner.copy_opts(&from, &to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        let from = self
            .rewrite_location(from)
            .map(|(p, _)| p)
            .unwrap_or_else(|| from.clone());
        let to = self
            .rewrite_location(to)
            .map(|(p, _)| p)
            .unwrap_or_else(|| to.clone());
        self.inner.rename_opts(&from, &to, options).await
    }
}

struct StagedCommitAbandonGuard {
    store: Arc<dyn ObjectStore>,
    staging_path: Path,
    local_fs_root: bool,
    gate: Option<Arc<WriteCommitGate>>,
    runtime: RuntimeHandle,
    reported_files: Vec<Path>,
    armed: bool,
}

enum AbandonAction {
    None,
    DeleteFiles(Vec<Path>),
    SweepStaging { path: Path, local_fs_root: bool },
}

impl StagedCommitAbandonGuard {
    fn new(
        store: Arc<dyn ObjectStore>,
        staging_path: Path,
        local_fs_root: bool,
        gate: Option<Arc<WriteCommitGate>>,
        runtime: RuntimeHandle,
    ) -> Self {
        Self {
            store,
            staging_path,
            local_fs_root,
            gate,
            runtime,
            reported_files: Vec::new(),
            armed: true,
        }
    }

    fn record_files(&mut self, files: &[(Path, String)], start: usize) {
        for (path, _) in &files[start..] {
            self.reported_files.push(path.clone());
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.reported_files.clear();
    }

    fn take_abandon_action(&mut self) -> AbandonAction {
        if !self.armed {
            return AbandonAction::None;
        }
        self.armed = false;
        let files = std::mem::take(&mut self.reported_files);
        if let Some(gate) = &self.gate {
            // In distributed mode, never wipe the shared staging directory from a single
            // attempt because concurrent retries or an active publisher share `staging_path`.
            // Job-wide staging cleanup is handled by `AbortedWriteCleanup` on job abort and
            // by post-publish `cleanup_staging` on commit completion.
            if !gate.persisted_input() && !gate.is_publishing() && !files.is_empty() {
                AbandonAction::DeleteFiles(files)
            } else {
                AbandonAction::None
            }
        } else {
            AbandonAction::SweepStaging {
                path: self.staging_path.clone(),
                local_fs_root: self.local_fs_root,
            }
        }
    }

    async fn cleanup(&mut self) {
        match self.take_abandon_action() {
            AbandonAction::None => {}
            AbandonAction::DeleteFiles(files) => {
                let _ = delete_store_paths(&self.store, files).await;
            }
            AbandonAction::SweepStaging {
                path,
                local_fs_root,
            } => {
                cleanup_staging(&self.store, &path, local_fs_root).await;
            }
        }
    }
}

impl Drop for StagedCommitAbandonGuard {
    fn drop(&mut self) {
        let action = self.take_abandon_action();
        if matches!(action, AbandonAction::None) {
            return;
        }
        let store = Arc::clone(&self.store);
        self.runtime.primary().spawn_detached(async move {
            match action {
                AbandonAction::None => {}
                AbandonAction::DeleteFiles(files) => {
                    let _ = delete_store_paths(&store, files).await;
                }
                AbandonAction::SweepStaging {
                    path,
                    local_fs_root,
                } => {
                    cleanup_staging(&store, &path, local_fs_root).await;
                }
            }
        });
    }
}

/// Commits files reported by successful [`StagedFileWriteExec`] attempts, applying
/// full, static-partition, or dynamic-partition overwrite semantics and synchronizing
/// external catalog table and partition metadata before deleting old files.
#[derive(Debug, Clone)]
pub struct StagedFileWriteCommitExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    table_path: Path,
    write_id: Uuid,
    overwrite: FileWriteOverwriteMode,
    catalog_commit: Option<CatalogFileCommit>,
    properties: Arc<PlanProperties>,
}

impl StagedFileWriteCommitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        table_path: Path,
        write_id: Uuid,
        overwrite: FileWriteOverwriteMode,
        catalog_commit: Option<CatalogFileCommit>,
    ) -> Self {
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(count_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )
            .with_evaluation_type(EvaluationType::Eager)
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Self {
            input,
            object_store_url,
            table_path,
            write_id,
            overwrite,
            catalog_commit,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    pub fn table_path(&self) -> &Path {
        &self.table_path
    }

    pub fn write_id(&self) -> &Uuid {
        &self.write_id
    }

    pub fn overwrite_mode(&self) -> &FileWriteOverwriteMode {
        &self.overwrite
    }

    pub fn catalog_commit(&self) -> Option<&CatalogFileCommit> {
        self.catalog_commit.as_ref()
    }
}

impl DisplayAs for StagedFileWriteCommitExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}: path={}", self.name(), self.table_path)?;
        match &self.overwrite {
            FileWriteOverwriteMode::None => {}
            FileWriteOverwriteMode::Full => write!(f, ", overwrite")?,
            FileWriteOverwriteMode::Static { prefix } => {
                write!(f, ", overwrite_static={prefix}")?;
            }
            FileWriteOverwriteMode::Dynamic => write!(f, ", overwrite_dynamic")?,
        }
        Ok(())
    }
}

impl ExecutionPlan for StagedFileWriteCommitExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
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
        let [input] = children.as_slice() else {
            return internal_err!("{} must have exactly one child", self.name());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(input),
            self.object_store_url.clone(),
            self.table_path.clone(),
            self.write_id,
            self.overwrite.clone(),
            self.catalog_commit.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return exec_err!(
                "{} expects only partition 0 but got {}",
                self.name(),
                partition
            );
        }
        let store = context.runtime_env().object_store(&self.object_store_url)?;
        let table_store_url = self.object_store_url.clone();
        let local_fs_root = table_store_url.as_str() == "file:///";
        let table_path = self.table_path.clone();
        let write_id = self.write_id;
        let overwrite = self.overwrite.clone();
        let catalog_commit = self.catalog_commit.clone();
        let gate = WriteCommitGates::for_write(&context, &write_id);
        let runtime = context.runtime_handle();
        let input = self.input.execute(0, Arc::clone(&context))?;
        let schema = self.schema();

        let output = stream::once(async move {
            let staging_path = staging_directory_path(&table_path, &write_id);
            // Declare `guard` before `input` so `input` drops first on cancellation
            // or error, stopping writer tasks before `guard` cleans up staged files.
            let mut guard = StagedCommitAbandonGuard::new(
                Arc::clone(&store),
                staging_path.clone(),
                local_fs_root,
                gate.clone(),
                runtime.clone(),
            );
            let mut input = input;
            let mut total_rows: u64 = 0;
            let mut expected_tasks: Option<usize> = None;
            let mut seen_partitions: HashSet<usize> = HashSet::new();
            let mut reported_files: Vec<(Path, String)> = Vec::new();
            let mut read_error = None;
            while let Some(item) = input.next().await {
                match item {
                    Ok(batch) => {
                        let start = reported_files.len();
                        if let Err(error) = collect_staged_writer_batch(
                            &batch,
                            &mut expected_tasks,
                            &mut seen_partitions,
                            &mut total_rows,
                            &mut reported_files,
                        ) {
                            guard.record_files(&reported_files, start);
                            read_error = Some(error);
                            break;
                        }
                        guard.record_files(&reported_files, start);
                    }
                    Err(error) => {
                        read_error = Some(error);
                        break;
                    }
                }
            }
            drop(input);
            if let Some(error) = read_error {
                guard.cleanup().await;
                return Err(error);
            }
            match expected_tasks {
                None => {
                    guard.cleanup().await;
                    return internal_err!(
                        "StagedFileWriteCommitExec received no writer partition output"
                    );
                }
                Some(expected) if seen_partitions.len() != expected => {
                    guard.cleanup().await;
                    return internal_err!(
                        "StagedFileWriteCommitExec received {} of {} writer partitions",
                        seen_partitions.len(),
                        expected
                    );
                }
                Some(_) => {}
            }

            // Prepare destinations, validate catalog metadata, and resolve all target stores
            // before acquiring the publish gate so cancellation or transient errors preserve
            // persisted-shuffle retries and abort cleanup.
            let prepared = match prepare_staged_commit(
                &context,
                &store,
                &table_store_url,
                &table_path,
                &staging_path,
                &write_id,
                &overwrite,
                catalog_commit.as_ref(),
                reported_files,
            )
            .await
            {
                Ok(prepared) => prepared,
                Err(error) => {
                    guard.cleanup().await;
                    return Err(error);
                }
            };

            if let Some(gate) = &gate
                && let Err(error) = gate.begin_publish()
            {
                if gate.is_publishing() {
                    guard.disarm();
                } else {
                    guard.cleanup().await;
                }
                return Err(error);
            }
            guard.disarm();

            // Run publication and staging cleanup in a detached task so dropping the
            // result stream cannot interrupt publication between file moves.
            let cache_invalidation = match &prepared.catalog {
                Some(catalog) => catalog_commit_cache_invalidation(
                    &context,
                    &table_store_url,
                    &table_path,
                    catalog,
                ),
                None => ListingCacheInvalidation::new(
                    &context,
                    table_store_url.clone(),
                    table_path.clone(),
                ),
            };
            run_to_end(&runtime, async move {
                let _invalidate = cache_invalidation.map(ListingCacheInvalidation::guard);
                let result = publish_staged_commit(
                    &context,
                    &store,
                    &table_store_url,
                    &table_path,
                    &write_id,
                    prepared,
                )
                .await;
                cleanup_staging(&store, &staging_path, local_fs_root).await;
                result
            })
            .await
            .map_err(NonRetryableError::wrap)?;

            let count = Arc::new(UInt64Array::from(vec![total_rows]));
            Ok(RecordBatch::try_new(count_schema(), vec![count])?)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

fn collect_staged_writer_batch(
    batch: &RecordBatch,
    expected_tasks: &mut Option<usize>,
    seen_partitions: &mut HashSet<usize>,
    total_rows: &mut u64,
    reported_files: &mut Vec<(Path, String)>,
) -> Result<()> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    if batch.num_columns() < 5 {
        return internal_err!(
            "expected 5 columns from StagedFileWriteExec, got {}",
            batch.num_columns()
        );
    }
    let partitions = as_uint64_array(batch.column(0))?;
    let tasks = as_uint64_array(batch.column(1))?;
    let counts = as_uint64_array(batch.column(2))?;
    let staged_paths = as_string_array(batch.column(3))?;
    let rel_paths = as_string_array(batch.column(4))?;
    for i in 0..batch.num_rows() {
        let task_count = usize::try_from(tasks.value(i))
            .map_err(|_| internal_datafusion_err!("invalid writer task count"))?;
        let partition = usize::try_from(partitions.value(i))
            .map_err(|_| internal_datafusion_err!("invalid writer partition index"))?;
        if task_count == 0 || partition >= task_count {
            return internal_err!(
                "invalid writer partition {partition} for task count {task_count}"
            );
        }
        match *expected_tasks {
            None => *expected_tasks = Some(task_count),
            Some(existing) if existing != task_count => {
                return internal_err!(
                    "inconsistent writer task counts: {existing} vs {task_count}"
                );
            }
            Some(_) => {}
        }
        seen_partitions.insert(partition);
        if !counts.is_null(i) {
            *total_rows = total_rows.saturating_add(counts.value(i));
        }
        if !staged_paths.is_null(i) && !rel_paths.is_null(i) {
            let src = Path::parse(staged_paths.value(i))
                .map_err(|e| internal_datafusion_err!("invalid staged file path: {e}"))?;
            reported_files.push((src, rel_paths.value(i).to_string()));
        }
    }
    Ok(())
}

fn strip_prefix_relative<'a>(prefix: &Path, location: &'a Path) -> Result<&'a str> {
    let raw = location.as_ref();
    let rel = if prefix.as_ref().is_empty() {
        Some(raw)
    } else {
        raw.strip_prefix(prefix.as_ref())
            .and_then(|s| s.strip_prefix('/'))
    };
    rel.filter(|s| !s.is_empty()).ok_or_else(|| {
        internal_datafusion_err!("staged file {location} is outside staging directory {prefix}")
    })
}

struct PreparedStagedCommit {
    staged_sources: Vec<Path>,
    destinations: Vec<(ObjectStoreUrl, Path)>,
    stores: BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    old_files: BTreeMap<ObjectStoreUrl, Vec<Path>>,
    catalog: Option<PreparedCatalogCommit>,
}

#[expect(clippy::too_many_arguments)]
async fn prepare_staged_commit(
    context: &TaskContext,
    table_store: &Arc<dyn ObjectStore>,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    staging_path: &Path,
    write_id: &Uuid,
    overwrite: &FileWriteOverwriteMode,
    catalog_commit: Option<&CatalogFileCommit>,
    reported_files: Vec<(Path, String)>,
) -> Result<PreparedStagedCommit> {
    let mut staged_sources = Vec::with_capacity(reported_files.len());
    let mut seen_sources: HashSet<Path> = HashSet::with_capacity(reported_files.len());
    let mut unique_rels = Vec::with_capacity(reported_files.len());
    let mut seen_rels: HashSet<String> = HashSet::with_capacity(reported_files.len());
    for (src, rel) in reported_files {
        if !seen_sources.insert(src.clone()) {
            return internal_err!("duplicate staged source file '{src}' in commit");
        }
        // Prefix the leaf file name with `write_id` so concurrent or repeated appends
        // never overwrite existing files in the same partition directory.
        let unique_rel = match rel.rsplit_once('/') {
            Some((dir, file)) => {
                let path = dir
                    .split('/')
                    .try_fold(Path::ROOT, append_staged_partition)?;
                format!("{path}/part-{write_id}-{file}")
            }
            None => format!("part-{write_id}-{rel}"),
        };
        if !seen_rels.insert(unique_rel.clone()) {
            return internal_err!("duplicate destination relative path '{unique_rel}' in commit");
        }
        staged_sources.push(src);
        unique_rels.push(unique_rel);
    }

    if let Some(config) = catalog_commit {
        let prepared = prepare_catalog_commit(
            context,
            config,
            table_store_url,
            table_path,
            overwrite,
            &unique_rels,
            None,
            false,
        )
        .await?;
        let mut seen_dests: HashSet<((String, String), &Path)> =
            HashSet::with_capacity(prepared.destinations.len());
        for (store_url, dst) in &prepared.destinations {
            if !seen_dests.insert((canonical_store_identity(store_url), dst)) {
                return internal_err!(
                    "duplicate destination '{}/{}' in staged catalog commit",
                    store_url.as_str().trim_end_matches('/'),
                    dst
                );
            }
        }
        let destinations = prepared.destinations.clone();
        let stores = prepared.stores.clone();
        let old_files = prepared.old_files.clone();
        return Ok(PreparedStagedCommit {
            staged_sources,
            destinations,
            stores,
            old_files,
            catalog: Some(prepared),
        });
    }

    let destinations: Vec<(ObjectStoreUrl, Path)> = unique_rels
        .iter()
        .map(|rel| Ok((table_store_url.clone(), join_raw_path(table_path, rel)?)))
        .collect::<Result<Vec<_>>>()?;
    let paths = list_plain_old_files(
        table_store,
        table_path,
        staging_path,
        overwrite,
        &destinations,
    )
    .await?;
    let mut old_files = BTreeMap::new();
    if !paths.is_empty() {
        old_files.insert(table_store_url.clone(), paths);
    }
    let mut stores = BTreeMap::new();
    stores.insert(table_store_url.clone(), Arc::clone(table_store));

    Ok(PreparedStagedCommit {
        staged_sources,
        destinations,
        stores,
        old_files,
        catalog: None,
    })
}

async fn publish_staged_commit(
    context: &TaskContext,
    table_store: &Arc<dyn ObjectStore>,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    write_id: &Uuid,
    prepared: PreparedStagedCommit,
) -> Result<()> {
    let PreparedStagedCommit {
        staged_sources,
        destinations,
        stores,
        mut old_files,
        catalog,
    } = prepared;

    // Publish all replacement files before updating catalog metadata or deleting old files
    // so any publish failure can roll back cleanly and preserve existing table data.
    let use_atomic_rename = matches!(
        Publisher::try_new_for_path(context, table_store_url, table_path),
        Ok(Publisher::Rename { .. })
    );

    let moved_aside = match stage_aside_blockers_by_store(
        &stores,
        context,
        table_store_url,
        table_path,
        write_id,
        use_atomic_rename,
        &destinations,
        &mut old_files,
    )
    .await
    {
        Ok(moved) => moved,
        Err((error, moved)) => {
            return match restore_moved_aside_by_store(&stores, context, &[], moved).await {
                Ok(()) => Err(error),
                Err(restore_err) => Err(commit_state_unknown(
                    format!(
                        "the write could not prepare the table directory ({error}), \
                        and the previous content could not be restored"
                    ),
                    restore_err,
                )),
            };
        }
    };

    enum StagedPublishOutcome {
        Published(ObjectStoreUrl, Path),
        Failed {
            error: datafusion_common::DataFusionError,
            uncertain: Option<(Arc<dyn ObjectStore>, ObjectStoreUrl, Path)>,
        },
    }

    let publish_items: Vec<(Path, ObjectStoreUrl, Path)> = staged_sources
        .into_iter()
        .zip(destinations.iter().cloned())
        .map(|(src, (dest_store_url, dst))| (src, dest_store_url, dst))
        .collect();
    let stores_ref = &stores;

    let outcomes: Vec<StagedPublishOutcome> = stream::iter(publish_items)
        .map(|(src, dest_store_url, dst)| async move {
            let (effective_store, effective_store_url) = match resolve_effective_store(
                table_store,
                table_store_url,
                stores_ref,
                context,
                dest_store_url,
            ) {
                Ok(resolved) => resolved,
                Err(err) => {
                    return StagedPublishOutcome::Failed {
                        error: err,
                        uncertain: None,
                    };
                }
            };
            match publish_object_to_store(
                table_store,
                table_store_url,
                &src,
                &effective_store,
                &effective_store_url,
                &dst,
                use_atomic_rename,
            )
            .await
            {
                Ok(outcome) => {
                    if outcome == PublishMoveOutcome::Copied {
                        // Best-effort source removal. `cleanup_staging` sweeps the staging tree.
                        let _ = table_store.delete(&src).await;
                    }
                    StagedPublishOutcome::Published(effective_store_url, dst)
                }
                Err(err) => StagedPublishOutcome::Failed {
                    error: err,
                    uncertain: Some((effective_store, effective_store_url, dst)),
                },
            }
        })
        .buffer_unordered(PUBLISH_CONCURRENCY)
        .collect()
        .await;

    let mut published: BTreeMap<ObjectStoreUrl, Vec<Path>> = BTreeMap::new();
    let mut publish_error: Option<datafusion_common::DataFusionError> = None;
    let mut uncertain_dests: Vec<(Arc<dyn ObjectStore>, ObjectStoreUrl, Path)> = Vec::new();
    for outcome in outcomes {
        match outcome {
            StagedPublishOutcome::Published(store_url, dst) => {
                published.entry(store_url).or_default().push(dst);
            }
            StagedPublishOutcome::Failed { error, uncertain } => {
                if publish_error.is_none() {
                    publish_error = Some(error);
                }
                if let Some(u) = uncertain {
                    uncertain_dests.push(u);
                }
            }
        }
    }

    if let Some(err) = publish_error {
        let probe_error = probe_uncertain_destinations(uncertain_dests, &mut published).await;
        let deleted = delete_objects_by_store(&stores, context, &published).await;
        let restored_aside =
            restore_moved_aside_by_store(&stores, context, &destinations, moved_aside).await;
        let had_probe_error = probe_error.is_some();
        return Err(
            match combine_rollback_errors(deleted, restored_aside, probe_error) {
                Ok(()) => err,
                Err(restore_err) => {
                    let context_msg = if had_probe_error {
                        format!(
                            "the files of the write could not be published ({err}), \
                            and the destination state could not be verified"
                        )
                    } else {
                        format!(
                            "the files of the write could not be published ({err}), \
                            and the partial publication could not be undone"
                        )
                    };
                    commit_state_unknown(context_msg, restore_err)
                }
            },
        );
    }

    // Execute any deferred catalog table replacement before synchronizing partitions or deleting old files.
    if let Some(prep) = &catalog
        && let Err(err) = execute_catalog_table_replace(context, prep).await
    {
        if is_commit_state_unknown(&err) {
            return Err(err);
        }
        return Err(rollback_staged_publish(
            &stores,
            context,
            &destinations,
            &published,
            moved_aside,
            err,
        )
        .await);
    }

    // Register new partitions and drop removed partitions before deleting old data files.
    if let Some(prep) = &catalog {
        finalize_catalog_partitions(context, prep)
            .await
            .map_err(|e| {
                commit_state_unknown(
                    "the files of the write are published, but catalog partition metadata \
                    could not be synchronized",
                    e,
                )
            })?;
    }

    delete_objects_by_store(&stores, context, &old_files)
        .await
        .map_err(|e| {
            commit_state_unknown(
                "the files of the write are published, but the old content \
                could not be deleted",
                e,
            )
        })?;

    Ok(())
}

async fn rollback_staged_publish(
    stores: &BTreeMap<ObjectStoreUrl, Arc<dyn ObjectStore>>,
    context: &TaskContext,
    destinations: &[(ObjectStoreUrl, Path)],
    published: &BTreeMap<ObjectStoreUrl, Vec<Path>>,
    moved_aside: BTreeMap<ObjectStoreUrl, Vec<(Path, Path)>>,
    error: datafusion_common::DataFusionError,
) -> datafusion_common::DataFusionError {
    let deleted = delete_objects_by_store(stores, context, published).await;
    let restored = restore_moved_aside_by_store(stores, context, destinations, moved_aside).await;
    match combine_rollback_errors(deleted, restored, None) {
        Ok(()) => error,
        Err(restore_err) => commit_state_unknown(
            format!(
                "the files of the write could not be published ({error}), \
                and the partial publication could not be undone"
            ),
            restore_err,
        ),
    }
}

async fn list_plain_old_files(
    store: &Arc<dyn ObjectStore>,
    table_path: &Path,
    _staging_path: &Path,
    overwrite: &FileWriteOverwriteMode,
    destinations: &[(ObjectStoreUrl, Path)],
) -> Result<Vec<Path>> {
    let own: HashSet<&Path> = destinations.iter().map(|(_, dst)| dst).collect();
    let mut old_files = Vec::new();
    match overwrite {
        FileWriteOverwriteMode::None => {}
        FileWriteOverwriteMode::Full => {
            let mut objects = store.list(Some(table_path));
            while let Some(object) = objects.try_next().await? {
                if !is_staged_object(&object.location) && !own.contains(&object.location) {
                    old_files.push(object.location);
                }
            }
        }
        FileWriteOverwriteMode::Static { prefix } => {
            let target = if prefix.as_ref().is_empty() {
                table_path.clone()
            } else {
                join_raw_path(table_path, prefix.as_ref())?
            };
            let mut objects = store.list(Some(&target));
            while let Some(object) = objects.try_next().await? {
                if !is_staged_object(&object.location) && !own.contains(&object.location) {
                    old_files.push(object.location);
                }
            }
        }
        FileWriteOverwriteMode::Dynamic => {
            let mut partition_dirs: HashSet<Path> = HashSet::new();
            for (_, dst) in destinations {
                if let Some(parent) = dst.parent()
                    && parent != *table_path
                {
                    partition_dirs.insert(parent);
                }
            }
            for dir in partition_dirs {
                // List recursively so stale nested files under a touched partition
                // directory are removed during dynamic overwrite, matching Spark.
                let mut objects = store.list(Some(&dir));
                while let Some(object) = objects.try_next().await? {
                    if !is_staged_object(&object.location) && !own.contains(&object.location) {
                        old_files.push(object.location);
                    }
                }
            }
        }
    }
    Ok(old_files)
}

async fn cleanup_staging(store: &Arc<dyn ObjectStore>, staging_path: &Path, local_fs_root: bool) {
    let files = store
        .list(Some(staging_path))
        .map_ok(|meta| meta.location)
        .boxed();
    let mut results = store.delete_stream(files);
    while let Some(result) = results.next().await {
        if let Err(err) = result
            && !is_not_found_or_not_dir_error(&err)
        {
            log::warn!(
                "failed to delete staged object under {}: {err}",
                staging_path
            );
        }
    }
    if local_fs_root {
        let local = object_store::local::LocalFileSystem::new();
        if let Ok(fs_path) = local.path_to_filesystem(staging_path) {
            let _ = tokio::fs::remove_dir_all(fs_path).await;
        }
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use std::sync::Arc;

    use datafusion::arrow::array::{RecordBatch, StringArray, UInt64Array};
    use datafusion::execution::TaskContext;
    use datafusion::execution::object_store::{
        DefaultObjectStoreRegistry, ObjectStoreRegistry, ObjectStoreUrl,
    };
    use datafusion::physical_plan::collect;
    use datafusion_datasource::memory::MemorySourceConfig;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use url::Url;
    use uuid::Uuid;

    use super::{
        AttemptObjectStoreRegistry, StagedFileWriteCommitExec, staged_writer_output_schema,
        staging_directory_path,
    };
    use crate::listing::commit::FileWriteOverwriteMode;

    #[test]
    fn attempt_registry_distinguishes_azure_containers_on_same_account() {
        let target_url =
            ObjectStoreUrl::parse("abfss://container-a@account.dfs.core.windows.net").unwrap();
        let fallback = Arc::new(DefaultObjectStoreRegistry::new());
        let other_url = Url::parse("abfss://container-b@account.dfs.core.windows.net/").unwrap();
        let other_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        fallback.register_store(&other_url, Arc::clone(&other_store));

        let wrapped_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let registry = AttemptObjectStoreRegistry {
            target_url: target_url.clone(),
            wrapped_store: Arc::clone(&wrapped_store),
            fallback,
        };

        let same_container =
            Url::parse("abfss://container-a@account.dfs.core.windows.net/table/file.json").unwrap();
        let diff_container =
            Url::parse("abfss://container-b@account.dfs.core.windows.net/input/file.json").unwrap();
        assert!(registry.matches_target(&same_container));
        assert!(!registry.matches_target(&diff_container));
        assert!(Arc::ptr_eq(
            &registry.get_store(&same_container).unwrap(),
            &wrapped_store,
        ));
        assert!(Arc::ptr_eq(
            &registry.get_store(&diff_container).unwrap(),
            &other_store,
        ));
    }

    #[tokio::test]
    async fn staged_commit_publishes_only_reported_attempt_files() {
        let store = Arc::new(InMemory::new());
        let store_url = ObjectStoreUrl::parse("memory://test").unwrap();
        let table_path = Path::from("tbl");
        let write_id = Uuid::new_v4();
        let staging = staging_directory_path(&table_path, &write_id);

        // Orphaned file from a failed earlier attempt in the shared staging directory.
        let orphan = staging.clone().join("attempt-failed/p=a/stale.json");
        store
            .put(&orphan, b"{\"id\":999}\n".as_slice().into())
            .await
            .unwrap();

        // File written by the successful attempt.
        let good = staging.clone().join("attempt-ok/p=a/good.json");
        store
            .put(&good, b"{\"id\":1}\n".as_slice().into())
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            staged_writer_output_schema(),
            vec![
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some(good.as_ref())])),
                Arc::new(StringArray::from(vec![Some("p=a/good.json")])),
            ],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], staged_writer_output_schema(), None)
                .unwrap();

        let commit = Arc::new(StagedFileWriteCommitExec::new(
            input,
            store_url.clone(),
            table_path.clone(),
            write_id,
            FileWriteOverwriteMode::None,
            None,
        ));
        let context = Arc::new(TaskContext::default());
        context.runtime_env().register_object_store(
            store_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );

        let result = collect(commit, context).await.unwrap();
        assert_eq!(result.len(), 1);

        let objects: Vec<Path> = store
            .list(Some(&table_path))
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(objects.len(), 1);
        assert_eq!(
            objects[0],
            Path::parse(format!("tbl/p=a/part-{write_id}-good.json")).unwrap()
        );
    }

    #[tokio::test]
    async fn staged_commit_preserves_staging_on_persisted_input_error() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::{
            DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
        };
        use datafusion_common::exec_err;
        use futures::stream;

        use crate::listing::commit::AbortedWriteCleanup;

        #[derive(Debug)]
        struct FailingInputExec {
            properties: Arc<PlanProperties>,
        }

        impl DisplayAs for FailingInputExec {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter,
            ) -> std::fmt::Result {
                write!(f, "FailingInputExec")
            }
        }

        impl ExecutionPlan for FailingInputExec {
            fn name(&self) -> &'static str {
                "FailingInputExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(
                    &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                ) -> datafusion_common::Result<
                    datafusion_common::tree_node::TreeNodeRecursion,
                >,
            ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion>
            {
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            }

            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn execute(
                &self,
                _partition: usize,
                _context: Arc<TaskContext>,
            ) -> datafusion_common::Result<datafusion::execution::SendableRecordBatchStream>
            {
                let s = stream::once(async { exec_err!("transient shuffle fetch failure") });
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    staged_writer_output_schema(),
                    s,
                )))
            }
        }

        let store = Arc::new(InMemory::new());
        let store_url = ObjectStoreUrl::parse("memory://test").unwrap();
        let table_path = Path::from("tbl");
        let write_id = Uuid::new_v4();
        let staging = staging_directory_path(&table_path, &write_id);
        let good = staging.clone().join("attempt-ok/p=a/good.json");
        store
            .put(&good, b"{\"id\":1}\n".as_slice().into())
            .await
            .unwrap();

        let failing_input = Arc::new(FailingInputExec {
            properties: Arc::new(PlanProperties::new(
                datafusion::physical_expr::EquivalenceProperties::new(staged_writer_output_schema()),
                datafusion::physical_plan::Partitioning::UnknownPartitioning(1),
                datafusion::physical_plan::execution_plan::EmissionType::Final,
                datafusion::physical_plan::execution_plan::Boundedness::Bounded,
            )),
        });
        let commit = Arc::new(StagedFileWriteCommitExec::new(
            failing_input,
            store_url.clone(),
            table_path.clone(),
            write_id,
            FileWriteOverwriteMode::None,
            None,
        ));
        let base_ctx = Arc::new(TaskContext::default());
        base_ctx.runtime_env().register_object_store(
            store_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let (ctx, _cleanups) = AbortedWriteCleanup::from_writes_and_staged(
            std::iter::empty(),
            std::iter::once((commit.as_ref(), true)),
            &base_ctx,
        )
        .unwrap();

        assert!(collect(commit, ctx).await.is_err());
        // The staged file must survive the failed commit attempt on a persisted shuffle.
        assert!(store.head(&good).await.is_ok());
    }

    #[tokio::test]
    async fn staged_commit_rolls_back_destination_written_before_move_error() {
        use std::fmt::{Display, Formatter};

        use async_trait::async_trait;
        use futures::stream::BoxStream;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
        };

        /// Wraps `InMemory` so `rename_opts` copies `from` to `to` and then fails (like S3
        /// copy-then-delete failing on delete) so we verify rollback removes `to`.
        #[derive(Debug)]
        struct FailingAfterCopyStore {
            inner: Arc<InMemory>,
        }

        impl Display for FailingAfterCopyStore {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                write!(f, "FailingAfterCopyStore")
            }
        }

        #[async_trait]
        impl ObjectStore for FailingAfterCopyStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &Path,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<Path>>,
            ) -> BoxStream<'static, object_store::Result<Path>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }

            async fn rename_opts(
                &self,
                from: &Path,
                to: &Path,
                _options: RenameOptions,
            ) -> object_store::Result<()> {
                self.inner.copy(from, to).await?;
                Err(object_store::Error::Generic {
                    store: "FailingAfterCopyStore",
                    source: "injected source delete failure after copy".into(),
                })
            }
        }

        let inner = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::new(FailingAfterCopyStore {
            inner: Arc::clone(&inner),
        });
        let store_url = ObjectStoreUrl::parse("memory://fail-rename").unwrap();
        let table_path = Path::from("tbl");
        let write_id = Uuid::new_v4();
        let staging = staging_directory_path(&table_path, &write_id);
        let good = staging.clone().join("attempt-ok/p=a/good.json");
        inner
            .put(&good, b"{\"id\":1}\n".as_slice().into())
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            staged_writer_output_schema(),
            vec![
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some(good.as_ref())])),
                Arc::new(StringArray::from(vec![Some("p=a/good.json")])),
            ],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], staged_writer_output_schema(), None)
                .unwrap();

        let commit = Arc::new(StagedFileWriteCommitExec::new(
            input,
            store_url.clone(),
            table_path.clone(),
            write_id,
            FileWriteOverwriteMode::None,
            None,
        ));
        let context = Arc::new(TaskContext::default());
        context
            .runtime_env()
            .register_object_store(store_url.as_ref(), store);

        assert!(collect(commit, context).await.is_err());

        // Rollback must have probed and deleted the destination written before `rename` failed.
        let remaining: Vec<Path> = inner
            .list(Some(&table_path))
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        assert!(remaining.is_empty(), "leaked objects: {remaining:?}");
    }

    #[tokio::test]
    async fn staged_commit_guard_preserves_other_attempt_files_in_distributed_mode() {
        use crate::listing::commit::{AbortedWriteCleanup, WriteCommitGates};

        let store = Arc::new(InMemory::new());
        let store_url = ObjectStoreUrl::parse("memory://dist-guard").unwrap();
        let table_path = Path::from("tbl");
        let write_id = Uuid::new_v4();
        let staging = staging_directory_path(&table_path, &write_id);

        let attempt_a = staging.clone().join("attempt-a/p=1/a.json");
        let attempt_b = staging.clone().join("attempt-b/p=1/b.json");
        store
            .put(&attempt_a, b"{\"id\":1}\n".as_slice().into())
            .await
            .unwrap();
        store
            .put(&attempt_b, b"{\"id\":2}\n".as_slice().into())
            .await
            .unwrap();

        let batch = RecordBatch::try_new(
            staged_writer_output_schema(),
            vec![
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(UInt64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some(attempt_a.as_ref())])),
                Arc::new(StringArray::from(vec![Some("p=1/a.json")])),
            ],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], staged_writer_output_schema(), None)
                .unwrap();
        let commit = Arc::new(StagedFileWriteCommitExec::new(
            input,
            store_url.clone(),
            table_path.clone(),
            write_id,
            FileWriteOverwriteMode::None,
            None,
        ));
        let base_ctx = Arc::new(TaskContext::default());
        base_ctx.runtime_env().register_object_store(
            store_url.as_ref(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        // Register pipelined (non-persisted) gate and transition it to Publishing to simulate
        // another attempt actively publishing from the shared staging directory.
        let (ctx, _cleanups) = AbortedWriteCleanup::from_writes_and_staged(
            std::iter::empty(),
            std::iter::once((commit.as_ref(), false)),
            &base_ctx,
        )
        .unwrap();
        let gate = WriteCommitGates::for_write(&ctx, &write_id).unwrap();
        gate.begin_publish().unwrap();

        assert!(collect(commit, ctx).await.is_err());
        // Losing attempt must not wipe the shared staging directory or the active publisher files.
        assert!(store.head(&attempt_a).await.is_ok());
        assert!(store.head(&attempt_b).await.is_ok());
    }

    #[tokio::test]
    async fn staged_commit_rejects_missing_writer_partitions() {
        let store = Arc::new(InMemory::new());
        let store_url = ObjectStoreUrl::parse("memory://missing-part").unwrap();
        let table_path = Path::from("tbl");
        let write_id = Uuid::new_v4();

        // Only partition 0 of 2 reports.
        let batch = RecordBatch::try_new(
            staged_writer_output_schema(),
            vec![
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![2])),
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(StringArray::from(vec![Option::<&str>::None])),
                Arc::new(StringArray::from(vec![Option::<&str>::None])),
            ],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], staged_writer_output_schema(), None)
                .unwrap();
        let commit = Arc::new(StagedFileWriteCommitExec::new(
            input,
            store_url.clone(),
            table_path.clone(),
            write_id,
            FileWriteOverwriteMode::Full,
            None,
        ));
        let context = Arc::new(TaskContext::default());
        context
            .runtime_env()
            .register_object_store(store_url.as_ref(), store);

        let err = collect(commit, context).await.unwrap_err().to_string();
        assert!(
            err.contains("1 of 2 writer partitions"),
            "unexpected error: {err}"
        );
    }
}
