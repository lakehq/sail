// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::{ObjectStoreRegistry, ObjectStoreUrl};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::{DataFusionError, Result, exec_err, internal_datafusion_err};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use url::Url;

/// Overwrites a listing table output path with the files that its input writes.
///
/// The files to replace are listed when the plan is created. The node runs its input,
/// the write, to completion, and only then deletes these files. So the write can read
/// the files that it replaces, and files that appear under the path during the write are kept.
/// When the write fails or is cancelled, the node deletes the files that the write created,
/// and keeps the files that it was to replace.
#[derive(Debug, Clone)]
pub struct FileOverwriteExec {
    input: Arc<dyn ExecutionPlan>,
    object_store_url: ObjectStoreUrl,
    files: Vec<Path>,
    properties: Arc<PlanProperties>,
}

impl FileOverwriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        object_store_url: ObjectStoreUrl,
        files: Vec<Path>,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(input.schema()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            object_store_url,
            files,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn object_store_url(&self) -> &ObjectStoreUrl {
        &self.object_store_url
    }

    /// The files that the write replaces.
    pub fn files(&self) -> &[Path] {
        &self.files
    }
}

impl DisplayAs for FileOverwriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}: files={}", self.name(), self.files.len())
    }
}

impl ExecutionPlan for FileOverwriteExec {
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

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children
            .try_into()
            .map_err(|_| internal_datafusion_err!("{} expects one child", self.name()))?;
        Ok(Arc::new(Self::new(
            input,
            self.object_store_url.clone(),
            self.files.clone(),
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
        let created = Arc::new(CreatedFiles::default());
        let input = self.input.execute(
            0,
            record_created_files(&context, &self.object_store_url, &store, &created)?,
        )?;
        let mut files = self.files.clone();
        let stream = futures::stream::once(async move {
            let mut cleanup = DeleteOnDrop {
                store: Arc::clone(&store),
                created: Some(Arc::clone(&created)),
            };
            let written = input.try_collect::<Vec<_>>().await;
            // The write has stopped, so the deletion below runs instead.
            cleanup.created = None;
            match written {
                Ok(batches) => {
                    // A file that the write replaced in place holds new data.
                    let created = created.take().into_iter().collect::<HashSet<_>>();
                    files.retain(|file| !created.contains(file));
                    spawn_delete(store, files).await?;
                    Ok(futures::stream::iter(batches.into_iter().map(Ok)))
                }
                Err(e) => {
                    if let Err(cleanup) = spawn_delete(store, created.take()).await {
                        log::warn!("failed to delete the files of a failed overwrite: {cleanup}");
                    }
                    Err(e)
                }
            }
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// Deletes the files in a task of its own, so that the deletion completes
/// even if the statement is cancelled while it waits.
async fn spawn_delete(store: Arc<dyn ObjectStore>, files: Vec<Path>) -> Result<()> {
    tokio::spawn(delete_files(store, files))
        .await
        .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?
}

async fn delete_files(store: Arc<dyn ObjectStore>, files: Vec<Path>) -> Result<()> {
    let mut deleted = store.delete_stream(futures::stream::iter(files.into_iter().map(Ok)).boxed());
    while let Some(result) = deleted.next().await {
        match result {
            // Another process may have removed the file in the meantime.
            Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Deletes the files that a write created when the write stops before it completes,
/// which happens when the statement is cancelled.
struct DeleteOnDrop {
    store: Arc<dyn ObjectStore>,
    created: Option<Arc<CreatedFiles>>,
}

impl Drop for DeleteOnDrop {
    fn drop(&mut self) {
        let Some(created) = self.created.take() else {
            return;
        };
        let files = created.take();
        if files.is_empty() {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(delete_files(Arc::clone(&self.store), files));
            }
            Err(_) => log::warn!("cannot delete the files of a cancelled overwrite"),
        }
    }
}

/// The files that a write creates in an object store.
#[derive(Debug, Default)]
struct CreatedFiles {
    paths: Mutex<Vec<Path>>,
}

impl CreatedFiles {
    fn record(&self, path: &Path) {
        self.paths
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(path.clone());
    }

    fn take(&self) -> Vec<Path> {
        std::mem::take(&mut *self.paths.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Returns a task context in which the object store of the URL records the files
/// that are written to it.
fn record_created_files(
    context: &Arc<TaskContext>,
    url: &ObjectStoreUrl,
    store: &Arc<dyn ObjectStore>,
    created: &Arc<CreatedFiles>,
) -> Result<Arc<TaskContext>> {
    let runtime = context.runtime_env();
    let registry = Arc::new(RecordingObjectStoreRegistry {
        inner: Arc::clone(&runtime.object_store_registry),
        url: url.clone(),
        store: Arc::new(RecordingObjectStore {
            inner: Arc::clone(store),
            created: Arc::clone(created),
        }),
    });
    let runtime = RuntimeEnvBuilder::from_runtime_env(&runtime)
        .with_object_store_registry(registry)
        .build_arc()?;
    Ok(Arc::new(TaskContext::new(
        context.task_id(),
        context.session_id(),
        context.session_config().clone(),
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        runtime,
    )))
}

#[derive(Debug)]
struct RecordingObjectStoreRegistry {
    inner: Arc<dyn ObjectStoreRegistry>,
    url: ObjectStoreUrl,
    store: Arc<dyn ObjectStore>,
}

impl ObjectStoreRegistry for RecordingObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.inner.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.inner.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        let target: &Url = self.url.as_ref();
        if url.scheme() == target.scheme() && url.authority() == target.authority() {
            Ok(Arc::clone(&self.store))
        } else {
            self.inner.get_store(url)
        }
    }
}

/// An object store that records the paths that are written to it.
#[derive(Debug)]
struct RecordingObjectStore {
    inner: Arc<dyn ObjectStore>,
    created: Arc<CreatedFiles>,
}

impl std::fmt::Display for RecordingObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingObjectStore({})", self.inner)
    }
}

#[async_trait::async_trait]
#[warn(clippy::missing_trait_methods)]
impl ObjectStore for RecordingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.created.record(location);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.created.record(location);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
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
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.created.record(to);
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.created.record(to);
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datafusion::arrow::array::{RecordBatch, UInt64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::physical_plan::collect;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;

    const URL: &str = "memory://";
    const OLD: [&str; 2] = ["t/old-1.parquet", "t/old-2.parquet"];

    #[derive(Debug, Clone, Copy)]
    enum Outcome {
        Complete,
        Fail,
        Hang,
    }

    /// A write that creates a file through the object store of its task context,
    /// while another writer adds a file to the store directly.
    #[derive(Debug)]
    struct WriteExec {
        path: &'static str,
        store: Arc<dyn ObjectStore>,
        outcome: Outcome,
        properties: Arc<PlanProperties>,
    }

    fn count_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]))
    }

    impl DisplayAs for WriteExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "WriteExec")
        }
    }

    impl ExecutionPlan for WriteExec {
        fn name(&self) -> &'static str {
            "WriteExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            let path = Path::from(self.path);
            let store = Arc::clone(&self.store);
            let outcome = self.outcome;
            let stream = futures::stream::once(async move {
                let target = context
                    .runtime_env()
                    .object_store(ObjectStoreUrl::parse(URL)?)?;
                target.put(&path, PutPayload::from_static(b"new")).await?;
                store
                    .put(
                        &Path::from("t/other.parquet"),
                        PutPayload::from_static(b"other"),
                    )
                    .await?;
                match outcome {
                    Outcome::Complete => Ok(RecordBatch::try_new(
                        count_schema(),
                        vec![Arc::new(UInt64Array::from(vec![1]))],
                    )?),
                    Outcome::Fail => exec_err!("boom"),
                    Outcome::Hang => futures::future::pending().await,
                }
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                count_schema(),
                stream,
            )))
        }
    }

    async fn setup(
        outcome: Outcome,
        path: &'static str,
    ) -> Result<(
        Arc<dyn ObjectStore>,
        Arc<dyn ExecutionPlan>,
        Arc<TaskContext>,
    )> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for path in OLD {
            store
                .put(&Path::from(path), PutPayload::from_static(b"old"))
                .await?;
        }
        let runtime = Arc::new(RuntimeEnv::default());
        runtime.register_object_store(ObjectStoreUrl::parse(URL)?.as_ref(), Arc::clone(&store));
        let input = Arc::new(WriteExec {
            path,
            store: Arc::clone(&store),
            outcome,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(count_schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        });
        // The plan lists a file that is gone by the time it is deleted.
        let files = [OLD[0], OLD[1], "t/gone.parquet"]
            .into_iter()
            .map(Path::from)
            .collect();
        let plan = Arc::new(FileOverwriteExec::new(
            input,
            ObjectStoreUrl::parse(URL)?,
            files,
        ));
        let context = Arc::new(TaskContext::default().with_runtime(runtime));
        Ok((store, plan, context))
    }

    async fn files(store: &Arc<dyn ObjectStore>) -> Result<Vec<String>> {
        let mut files = store
            .list(None)
            .map_ok(|meta| meta.location.to_string())
            .try_collect::<Vec<_>>()
            .await?;
        files.sort();
        Ok(files)
    }

    #[tokio::test]
    async fn test_overwrite_deletes_the_listed_files_after_the_write() -> Result<()> {
        let (store, plan, context) = setup(Outcome::Complete, "t/new.parquet").await?;
        let batches = collect(plan, context).await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(files(&store).await?, ["t/new.parquet", "t/other.parquet"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_overwrite_keeps_a_listed_file_that_the_write_replaced() -> Result<()> {
        let (store, plan, context) = setup(Outcome::Complete, OLD[0]).await?;
        collect(plan, context).await?;
        assert_eq!(files(&store).await?, [OLD[0], "t/other.parquet"]);
        let content = store.get(&Path::from(OLD[0])).await?.bytes().await?;
        assert_eq!(content.as_ref(), b"new");
        Ok(())
    }

    #[tokio::test]
    async fn test_failed_overwrite_deletes_only_the_files_that_it_wrote() -> Result<()> {
        let (store, plan, context) = setup(Outcome::Fail, "t/new.parquet").await?;
        let result = collect(plan, context).await;
        assert!(result.is_err_and(|e| e.to_string().contains("boom")));
        assert_eq!(files(&store).await?, [OLD[0], OLD[1], "t/other.parquet"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_cancelled_overwrite_deletes_only_the_files_that_it_wrote() -> Result<()> {
        let (store, plan, context) = setup(Outcome::Hang, "t/new.parquet").await?;
        let mut stream = plan.execute(0, context)?;
        // The write creates its file and then waits.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stream.next())
                .await
                .is_err()
        );
        drop(stream);
        let expected = [OLD[0], OLD[1], "t/other.parquet"];
        for _ in 0..100 {
            if files(&store).await? == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(files(&store).await?, expected);
        Ok(())
    }
}
