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
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
};
use sail_common_datafusion::datasource::CatalogFileCommit;
use url::Url;
use uuid::Uuid;

use crate::listing::catalog_commit::{
    delete_objects_by_store, delete_store_paths, execute_catalog_table_replace,
    finalize_catalog_partitions, is_staged_object, join_raw_path, move_object_across_stores,
    prepare_catalog_commit,
};
use crate::listing::commit::{FileWriteOverwriteMode, WriteCommitGates, count_schema};

/// Returns the hidden staging directory path for a staged listing write.
pub fn staging_directory_path(table_path: &Path, write_id: &Uuid) -> Path {
    table_path
        .clone()
        .join(format!("._sail_staging_{write_id}"))
}

/// Output schema emitted by [`StagedFileWriteExec`] to [`StagedFileWriteCommitExec`].
pub(crate) fn staged_writer_output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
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
            staged_writer_output_batch(total_rows, &files)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
}

fn staged_writer_output_batch(total_rows: u64, files: &[(Path, String)]) -> Result<RecordBatch> {
    if files.is_empty() {
        let mut staged = StringBuilder::with_capacity(1, 0);
        let mut relative = StringBuilder::with_capacity(1, 0);
        staged.append_null();
        relative.append_null();
        return Ok(RecordBatch::try_new(
            staged_writer_output_schema(),
            vec![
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
        url.scheme() == target.scheme()
            && url.host_str() == target.host_str()
            && url.port() == target.port()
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

impl AttemptStagingObjectStore {
    fn rewrite_location(&self, location: &Path) -> Option<(Path, String)> {
        let rel = strip_prefix_relative(&self.staging_path, location).ok()?;
        let rewritten = join_raw_path(&self.attempt_prefix, rel).ok()?;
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
                    .and_then(|rel| join_raw_path(&attempt_prefix, rel).ok())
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
        self.inner.list_with_offset(prefix, offset)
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
        let input = self.input.execute(0, Arc::clone(&context))?;
        let schema = self.schema();

        let output = stream::once(async move {
            let staging_path = staging_directory_path(&table_path, &write_id);
            let mut input = input;
            let mut total_rows: u64 = 0;
            let mut reported_files: Vec<(Path, String)> = Vec::new();
            while let Some(item) = input.next().await {
                match item {
                    Ok(batch) => {
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        if batch.num_columns() < 3 {
                            cleanup_staging(&store, &staging_path, local_fs_root).await;
                            return internal_err!(
                                "expected 3 columns from StagedFileWriteExec, got {}",
                                batch.num_columns()
                            );
                        }
                        let counts = as_uint64_array(batch.column(0))?;
                        let staged_paths = as_string_array(batch.column(1))?;
                        let rel_paths = as_string_array(batch.column(2))?;
                        for i in 0..batch.num_rows() {
                            if !counts.is_null(i) {
                                total_rows = total_rows.saturating_add(counts.value(i));
                            }
                            if !staged_paths.is_null(i) && !rel_paths.is_null(i) {
                                let src = Path::parse(staged_paths.value(i)).map_err(|e| {
                                    internal_datafusion_err!("invalid staged file path: {e}")
                                })?;
                                reported_files.push((src, rel_paths.value(i).to_string()));
                            }
                        }
                    }
                    Err(error) => {
                        cleanup_staging(&store, &staging_path, local_fs_root).await;
                        return Err(error);
                    }
                }
            }
            drop(input);
            if let Some(gate) = &gate
                && let Err(error) = gate.begin_publish()
            {
                cleanup_staging(&store, &staging_path, local_fs_root).await;
                return Err(error);
            }

            let commit_result = commit_staged_files(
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
            .await;
            cleanup_staging(&store, &staging_path, local_fs_root).await;
            commit_result?;

            let count = Arc::new(UInt64Array::from(vec![total_rows]));
            Ok(RecordBatch::try_new(count_schema(), vec![count])?)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }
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

#[expect(clippy::too_many_arguments)]
async fn commit_staged_files(
    context: &TaskContext,
    table_store: &Arc<dyn ObjectStore>,
    table_store_url: &ObjectStoreUrl,
    table_path: &Path,
    staging_path: &Path,
    write_id: &Uuid,
    overwrite: &FileWriteOverwriteMode,
    catalog_commit: Option<&CatalogFileCommit>,
    reported_files: Vec<(Path, String)>,
) -> Result<()> {
    let mut staged_sources = Vec::with_capacity(reported_files.len());
    let mut unique_rels = Vec::with_capacity(reported_files.len());
    for (src, rel) in reported_files {
        // Prefix the leaf file name with `write_id` so concurrent or repeated appends
        // never overwrite existing files in the same partition directory.
        let unique_rel = match rel.rsplit_once('/') {
            Some((dir, file)) => format!("{dir}/part-{write_id}-{file}"),
            None => format!("part-{write_id}-{rel}"),
        };
        staged_sources.push(src);
        unique_rels.push(unique_rel);
    }

    let prepared = match catalog_commit {
        Some(config) => Some(
            prepare_catalog_commit(
                context,
                config,
                table_store_url,
                table_path,
                overwrite,
                &unique_rels,
                None,
            )
            .await?,
        ),
        None => None,
    };

    let destinations: Vec<(ObjectStoreUrl, Path)> = match &prepared {
        Some(prep) => prep.destinations.clone(),
        None => unique_rels
            .iter()
            .map(|rel| Ok((table_store_url.clone(), join_raw_path(table_path, rel)?)))
            .collect::<Result<Vec<_>>>()?,
    };

    let old_files: BTreeMap<ObjectStoreUrl, Vec<Path>> = match &prepared {
        Some(prep) => prep.old_files.clone(),
        None => {
            let paths = list_plain_old_files(
                table_store,
                table_path,
                staging_path,
                overwrite,
                &destinations,
            )
            .await?;
            let mut map = BTreeMap::new();
            if !paths.is_empty() {
                map.insert(table_store_url.clone(), paths);
            }
            map
        }
    };

    // Publish all replacement files BEFORE deleting any old files so a partial
    // publish failure can roll back cleanly and preserve existing table data.
    let mut published: BTreeMap<ObjectStoreUrl, Vec<Path>> = BTreeMap::new();
    for (src, (dest_store_url, dst)) in staged_sources.into_iter().zip(destinations) {
        let dest_store = if &dest_store_url == table_store_url {
            Arc::clone(table_store)
        } else {
            context.runtime_env().object_store(&dest_store_url)?
        };
        if let Err(err) = move_object_across_stores(
            table_store,
            table_store_url,
            &src,
            &dest_store,
            &dest_store_url,
            &dst,
        )
        .await
        {
            let _ = delete_objects_by_store(context, &published).await;
            return Err(err);
        }
        published.entry(dest_store_url).or_default().push(dst);
    }

    // Execute any deferred catalog table replacement before removing old files.
    if let Some(prep) = &prepared
        && let Err(err) = execute_catalog_table_replace(context, prep).await
    {
        let _ = delete_objects_by_store(context, &published).await;
        return Err(err);
    }

    delete_objects_by_store(context, &old_files).await?;

    if let Some(prep) = &prepared {
        finalize_catalog_partitions(context, prep).await?;
    }

    Ok(())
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
    let _ = store
        .delete_stream(files)
        .try_for_each(|_| futures::future::ready(Ok(())))
        .await;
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
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::collect;
    use datafusion_datasource::memory::MemorySourceConfig;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use uuid::Uuid;

    use super::{StagedFileWriteCommitExec, staged_writer_output_schema, staging_directory_path};
    use crate::listing::commit::FileWriteOverwriteMode;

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
}
