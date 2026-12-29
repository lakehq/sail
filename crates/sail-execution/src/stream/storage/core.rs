// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::sync::{Arc, Mutex, MutexGuard};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use url::Url;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskStreamKey};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamWriteState};

const MAX_BROADCAST_CACHE_ENTRY_BYTES: usize = 64 * 1024 * 1024;
const MAX_BROADCAST_CACHE_TOTAL_BYTES: usize = 256 * 1024 * 1024;

type CachedBatches = std::result::Result<Option<Arc<Vec<RecordBatch>>>, TaskStreamError>;
type SharedFetch = Shared<BoxFuture<'static, CachedBatches>>;

struct BroadcastCacheEntry {
    id: u64,
    fetch: SharedFetch,
    bytes: Option<usize>,
}

#[derive(Default)]
struct BroadcastCacheState {
    next_id: u64,
    entries: HashMap<TaskStreamKey, BroadcastCacheEntry>,
    /// FIFO admission order for retained completed entries (broadcast streams within a job
    /// are read in waves, so FIFO is simple and predictable).
    order: VecDeque<TaskStreamKey>,
    total_bytes: usize,
}

/// Bounded single-flight cache for replicated storage shuffle streams.
///
/// `max_total_bytes` bounds retained completed entries; in-flight fetches may temporarily
/// buffer up to `max_entry_bytes` before admission or fallback.
struct StorageBroadcastCache {
    max_entry_bytes: usize,
    max_total_bytes: usize,
    state: Mutex<BroadcastCacheState>,
}

impl StorageBroadcastCache {
    fn new() -> Self {
        Self::with_limits(
            MAX_BROADCAST_CACHE_ENTRY_BYTES,
            MAX_BROADCAST_CACHE_TOTAL_BYTES,
        )
    }

    fn with_limits(max_entry_bytes: usize, max_total_bytes: usize) -> Self {
        Self {
            max_entry_bytes: max_entry_bytes.min(max_total_bytes),
            max_total_bytes,
            state: Mutex::new(BroadcastCacheState::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BroadcastCacheState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn get_or_spawn(
        self: &Arc<Self>,
        key: TaskStreamKey,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> SharedFetch {
        let mut state = self.lock();
        if let Some(existing) = state.entries.get(&key) {
            return existing.fetch.clone();
        }
        let id = state.next_id;
        state.next_id = state.next_id.wrapping_add(1);
        let max_entry_bytes = self.max_entry_bytes;
        let cache = Arc::downgrade(self);
        let key_for_task = key.clone();
        // Spawn a detached task so completion bookkeeping runs even if all consumers cancel,
        // and capture `Weak<Self>` to avoid an `Arc` cycle while the fetch is in flight.
        let handle = tokio::spawn(async move {
            let result = async {
                let mut stream = StorageStreamManager::stream_from_storage(store, prefix);
                let mut batches = Vec::new();
                let mut total_bytes = 0usize;
                while let Some(batch) = stream.try_next().await? {
                    // `get_array_memory_size()` is a fast heuristic (it may overcount shared
                    // buffers, which is acceptable for a cache admission threshold).
                    total_bytes = total_bytes.saturating_add(batch.get_array_memory_size());
                    if total_bytes > max_entry_bytes {
                        // Negative-cache oversized streams as `Ok(None)` until `close_job`
                        // so sibling consumers stream directly from storage without re-buffering.
                        return Ok::<_, TaskStreamError>(None);
                    }
                    batches.push(batch);
                }
                Ok(Some((Arc::new(batches), total_bytes)))
            }
            .await;
            if let Some(cache) = cache.upgrade() {
                let outcome = result
                    .as_ref()
                    .map(|opt| opt.as_ref().map(|(_, bytes)| *bytes))
                    .map_err(|_| ());
                cache.finish(&key_for_task, id, outcome);
            }
            result.map(|opt| opt.map(|(batches, _)| batches))
        });
        let cache_on_panic = Arc::downgrade(self);
        let key_on_panic = key.clone();
        let fut: BoxFuture<'static, CachedBatches> = Box::pin(async move {
            match handle.await {
                Ok(result) => result,
                Err(join_err) => {
                    if let Some(cache) = cache_on_panic.upgrade() {
                        cache.finish(&key_on_panic, id, Err(()));
                    }
                    Err(TaskStreamError::External(Arc::new(
                        DataFusionError::External(Box::new(join_err)),
                    )))
                }
            }
        });
        let fetch = fut.shared();
        state.entries.insert(
            key,
            BroadcastCacheEntry {
                id,
                fetch: fetch.clone(),
                bytes: None,
            },
        );
        fetch
    }

    fn finish(
        &self,
        key: &TaskStreamKey,
        id: u64,
        outcome: std::result::Result<Option<usize>, ()>,
    ) {
        let mut state = self.lock();
        let Some(entry) = state.entries.get_mut(key) else {
            return;
        };
        if entry.id != id {
            return;
        }
        match outcome {
            Ok(Some(bytes)) => {
                entry.bytes = Some(bytes);
                state.total_bytes = state.total_bytes.saturating_add(bytes);
                state.order.push_back(key.clone());
                while state.total_bytes > self.max_total_bytes && state.order.front() != Some(key) {
                    let Some(oldest) = state.order.pop_front() else {
                        break;
                    };
                    if let Some(removed) = state.entries.remove(&oldest) {
                        state.total_bytes =
                            state.total_bytes.saturating_sub(removed.bytes.unwrap_or(0));
                    }
                }
            }
            Ok(None) => {}
            Err(()) => {
                state.entries.remove(key);
            }
        }
    }

    fn close_job(&self, job_id: JobId) {
        let mut state = self.lock();
        let mut removed_bytes = 0usize;
        state.entries.retain(|k, entry| {
            if k.job_id == job_id {
                removed_bytes = removed_bytes.saturating_add(entry.bytes.unwrap_or(0));
                false
            } else {
                true
            }
        });
        state.order.retain(|k| k.job_id != job_id);
        state.total_bytes = state.total_bytes.saturating_sub(removed_bytes);
    }

    #[cfg(test)]
    fn entry_count(&self) -> usize {
        self.lock().entries.len()
    }
}

/// Object-storage implementation for a blocking shuffle stream. Every task attempt owns a
/// directory, allowing retries to be selected by the task scheduler without overwriting an
/// earlier attempt.
#[derive(Clone)]
pub(crate) struct StorageStreamManager {
    path: Option<String>,
    session_id: String,
    max_file_size: usize,
    compression: ShuffleCompression,
    broadcast_cache: Arc<StorageBroadcastCache>,
}

impl StorageStreamManager {
    pub(crate) fn new(
        path: Option<String>,
        session_id: String,
        max_file_size: usize,
        compression: ShuffleCompression,
    ) -> Self {
        Self {
            path,
            session_id,
            max_file_size,
            compression,
            broadcast_cache: Arc::new(StorageBroadcastCache::new()),
        }
    }

    pub(crate) fn close_job(&self, job_id: JobId) {
        self.broadcast_cache.close_job(job_id);
    }

    pub(crate) fn create_stream(
        &self,
        key: TaskStreamKey,
        schema: SchemaRef,
        context: &TaskContext,
    ) -> ExecutionResult<Box<dyn TaskStreamChannelSink>> {
        if self.max_file_size == 0 {
            return Err(ExecutionError::InvalidArgument(
                "cluster.shuffle_backend.storage.max_file_size must be greater than zero"
                    .to_string(),
            ));
        }
        let (store, prefix) = self.store_and_prefix(&key, context)?;
        let options = self
            .compression
            .ipc_write_options()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(Box::new(StorageStreamSink::new(
            store,
            prefix,
            schema,
            options,
            self.max_file_size,
        )?))
    }

    pub(crate) fn fetch_stream(
        &self,
        key: TaskStreamKey,
        replicated: bool,
        _schema: SchemaRef,
        context: &TaskContext,
    ) -> ExecutionResult<TaskStreamSource> {
        let (store, prefix) = self.store_and_prefix(&key, context)?;
        if replicated {
            return Ok(self.fetch_replicated_stream(key, store, prefix));
        }
        Ok(Self::stream_from_storage(store, prefix))
    }

    fn fetch_replicated_stream(
        &self,
        key: TaskStreamKey,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
    ) -> TaskStreamSource {
        let cache = Arc::clone(&self.broadcast_cache);
        Box::pin(
            futures::stream::once(async move {
                let fetch = cache.get_or_spawn(key, Arc::clone(&store), prefix.clone());
                let stream: TaskStreamSource = match fetch.await? {
                    Some(batches) => {
                        Box::pin(futures::stream::iter(Arc::unwrap_or_clone(batches)).map(Ok))
                    }
                    None => Self::stream_from_storage(store, prefix),
                };
                Ok::<_, TaskStreamError>(stream)
            })
            .try_flatten(),
        )
    }

    fn stream_from_storage(store: Arc<dyn ObjectStore>, prefix: Path) -> TaskStreamSource {
        let list_store = Arc::clone(&store);
        let output = futures::stream::once(async move {
            let mut locations = list_store
                .list(Some(&prefix))
                .map_err(|e| TaskStreamError::External(Arc::new(e)))
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .map(|meta| meta.location)
                .collect::<Vec<_>>();
            locations.sort();
            Ok::<_, TaskStreamError>(locations)
        })
        .flat_map(move |result| -> TaskStreamSource {
            match result {
                Ok(locations) => Box::pin(futures::stream::try_unfold(
                    StorageReadState {
                        store: Arc::clone(&store),
                        locations: locations.into_iter(),
                        reader: None,
                    },
                    |mut state| async move {
                        loop {
                            if let Some(reader) = state.reader.as_mut() {
                                match reader.next() {
                                    Some(Ok(batch)) => return Ok(Some((batch, state))),
                                    Some(Err(error)) => {
                                        return Err(TaskStreamError::External(Arc::new(error)));
                                    }
                                    None => state.reader = None,
                                }
                            }
                            let Some(location) = state.locations.next() else {
                                return Ok(None);
                            };
                            let bytes = state
                                .store
                                .get(&location)
                                .await
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?
                                .bytes()
                                .await
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                            let reader = StreamReader::try_new(Cursor::new(bytes), None)
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                            state.reader = Some(Box::new(reader));
                        }
                    },
                )),
                Err(error) => Box::pin(futures::stream::iter(vec![Err(error)])),
            }
        });
        Box::pin(output)
    }

    pub(crate) async fn remove_streams(
        &self,
        job_id: JobId,
        stage: Option<usize>,
        context: &TaskContext,
    ) -> Result<()> {
        // All shuffle data for a job is beneath this prefix, so terminal job cleanup removes
        // every attempt. Stage cleanup can safely reclaim data once all of its consumers finish.
        let Some((store, prefix)) = self
            .store_and_cleanup_prefix(job_id, stage, context)
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        else {
            return Ok(());
        };
        let locations = store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .boxed();
        store
            .delete_stream(locations)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }

    fn store_and_prefix(
        &self,
        key: &TaskStreamKey,
        context: &TaskContext,
    ) -> ExecutionResult<(Arc<dyn ObjectStore>, Path)> {
        let path = self.path.as_deref().ok_or_else(|| {
            ExecutionError::InvalidArgument("missing shuffle storage path".to_string())
        })?;
        let url = Url::parse(path).map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
        let store = context
            .runtime_env()
            .object_store_registry
            .get_store(&url)?;
        Ok((store, stream_prefix(&url, key, &self.session_id)?))
    }

    fn store_and_cleanup_prefix(
        &self,
        job_id: JobId,
        stage: Option<usize>,
        context: &TaskContext,
    ) -> ExecutionResult<Option<(Arc<dyn ObjectStore>, Path)>> {
        let Some(path) = self.path.as_deref() else {
            return Ok(None);
        };
        let url = Url::parse(path).map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?;
        let store = context
            .runtime_env()
            .object_store_registry
            .get_store(&url)?;
        Ok(Some((
            store,
            shuffle_prefix(&url, &self.session_id, job_id, stage)?,
        )))
    }
}

struct StorageReadState {
    store: Arc<dyn ObjectStore>,
    locations: std::vec::IntoIter<Path>,
    reader: Option<StorageBatchReader>,
}

type StorageBatchReader =
    Box<dyn Iterator<Item = std::result::Result<RecordBatch, ArrowError>> + Send>;

struct StorageStreamSink {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    schema: SchemaRef,
    options: IpcWriteOptions,
    max_file_size: usize,
    writer: Option<StreamWriter<Vec<u8>>>,
    file_index: usize,
    has_batches: bool,
}

impl StorageStreamSink {
    fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
    ) -> Result<Self> {
        let writer =
            StreamWriter::try_new_with_options(Vec::new(), schema.as_ref(), options.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(Self {
            store,
            prefix,
            schema,
            options,
            max_file_size,
            writer: Some(writer),
            file_index: 0,
            has_batches: false,
        })
    }

    fn new_writer(&self) -> Result<StreamWriter<Vec<u8>>> {
        StreamWriter::try_new_with_options(Vec::new(), self.schema.as_ref(), self.options.clone())
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    async fn flush_file(&mut self) -> Result<()> {
        if !self.has_batches {
            return Ok(());
        }
        let mut writer = self.writer.take().ok_or_else(|| {
            DataFusionError::Internal("storage shuffle writer is not present".to_string())
        })?;
        writer
            .finish()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let bytes = writer
            .into_inner()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let path = self
            .prefix
            .clone()
            .join(format!("part-{:020}.arrow", self.file_index));
        self.store
            .put(&path, PutPayload::from(bytes))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        self.file_index += 1;
        self.has_batches = false;
        self.writer = Some(self.new_writer()?);
        Ok(())
    }
}

#[tonic::async_trait]
impl TaskStreamChannelSink for StorageStreamSink {
    async fn write(&mut self, batch: RecordBatch) -> Result<TaskStreamWriteState> {
        let result = (|| -> Result<bool> {
            let writer = self.writer.as_mut().ok_or_else(|| {
                DataFusionError::Internal("storage shuffle writer is not present".to_string())
            })?;
            writer
                .write(&batch)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            self.has_batches = true;
            Ok(writer.get_ref().len() >= self.max_file_size)
        })();
        if result? {
            self.flush_file().await?;
        }
        Ok(TaskStreamWriteState::Active)
    }

    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.flush_file().await
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        let locations = self
            .store
            .list(Some(&self.prefix))
            .map_ok(|meta| meta.location)
            .boxed();
        self.store
            .delete_stream(locations)
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }
}

fn stream_prefix(url: &Url, key: &TaskStreamKey, session_id: &str) -> ExecutionResult<Path> {
    Ok(
        shuffle_prefix(url, session_id, key.job_id, Some(key.stage))?
            .join(format!("partition-{}", key.partition))
            .join(format!("attempt-{}", key.attempt))
            .join(format!("channel-{}", key.channel)),
    )
}

fn shuffle_prefix(
    url: &Url,
    session_id: &str,
    job_id: JobId,
    stage: Option<usize>,
) -> ExecutionResult<Path> {
    let mut prefix = Path::from_url_path(url.path())
        .map_err(|e| ExecutionError::InvalidArgument(e.to_string()))?
        .join(session_id)
        .join(format!("job-{job_id}"));
    if let Some(stage) = stage {
        prefix = prefix.join(format!("stage-{stage}"));
    }
    Ok(prefix)
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shuffle_prefix_decodes_url_path() {
        let url = Url::parse("file:///tmp/sail%20shuffle").unwrap();
        assert_eq!(
            shuffle_prefix(&url, "session-1", JobId::from(1), Some(2)).unwrap(),
            Path::from("tmp/sail shuffle/session-1/job-1/stage-2")
        );
    }

    #[test]
    fn stream_prefix_includes_channel() {
        let url = Url::parse("memory:///shuffle").unwrap();
        let key = TaskStreamKey {
            job_id: JobId::from(1),
            stage: 2,
            partition: 3,
            attempt: 4,
            channel: 5,
        };
        let prefix = stream_prefix(&url, &key, "session-1").unwrap();
        assert_eq!(
            prefix,
            Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-5")
        );
    }

    #[test]
    fn missing_storage_path_is_invalid() {
        let manager =
            StorageStreamManager::new(None, "session-1".to_string(), 1, ShuffleCompression::None);
        let key = TaskStreamKey {
            job_id: JobId::from(1),
            stage: 2,
            partition: 3,
            attempt: 4,
            channel: 5,
        };
        let error = manager
            .store_and_prefix(&key, &TaskContext::default())
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid argument: missing shuffle storage path"
        );
    }

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use tokio::sync::Notify;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]))
    }

    fn test_batch(values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(test_schema(), vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    fn test_key(channel: usize) -> TaskStreamKey {
        TaskStreamKey {
            job_id: JobId::from(1),
            stage: 2,
            partition: 3,
            attempt: 0,
            channel,
        }
    }

    #[derive(Debug, Default)]
    struct GetGate {
        entered: Notify,
        release: Notify,
    }

    #[derive(Debug, Default)]
    struct CountingObjectStore {
        inner: object_store::memory::InMemory,
        list_calls: AtomicUsize,
        get_calls: AtomicUsize,
        fail_next_get: AtomicBool,
        get_gate: Mutex<Option<Arc<GetGate>>>,
    }

    impl CountingObjectStore {
        fn calls(&self) -> (usize, usize) {
            (
                self.list_calls.load(Ordering::SeqCst),
                self.get_calls.load(Ordering::SeqCst),
            )
        }

        fn install_gate(&self) -> Arc<GetGate> {
            let gate = Arc::new(GetGate::default());
            *self.get_gate.lock().unwrap() = Some(Arc::clone(&gate));
            gate
        }
    }

    impl std::fmt::Display for CountingObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingObjectStore")
        }
    }

    #[tonic::async_trait]
    impl ObjectStore for CountingObjectStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
            let should_fail = self.fail_next_get.swap(false, Ordering::SeqCst);
            let gate = self.get_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.entered.notify_one();
                gate.release.notified().await;
            }
            if should_fail {
                return Err(object_store::Error::Generic {
                    store: "CountingObjectStore",
                    source: Box::new(std::io::Error::other("injected get error")),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct TestHarness {
        store: Arc<CountingObjectStore>,
        context: TaskContext,
        manager: StorageStreamManager,
    }

    impl TestHarness {
        fn new(compression: ShuffleCompression, limits: Option<(usize, usize)>) -> Self {
            let store = Arc::new(CountingObjectStore::default());
            let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                .build_arc()
                .unwrap();
            runtime.register_object_store(
                &Url::parse("memory:///").unwrap(),
                Arc::clone(&store) as Arc<dyn ObjectStore>,
            );
            let context = TaskContext::new(
                None,
                "session-1".to_string(),
                datafusion::prelude::SessionConfig::new(),
                HashMap::new(),
                HashMap::new(),
                HashMap::new(),
                HashMap::new(),
                runtime,
            );
            let mut manager = StorageStreamManager::new(
                Some("memory:///shuffle".to_string()),
                "session-1".to_string(),
                1024 * 1024,
                compression,
            );
            if let Some((max_entry, max_total)) = limits {
                manager.broadcast_cache =
                    Arc::new(StorageBroadcastCache::with_limits(max_entry, max_total));
            }
            Self {
                store,
                context,
                manager,
            }
        }

        fn calls(&self) -> (usize, usize) {
            self.store.calls()
        }

        fn entries(&self) -> usize {
            self.manager.broadcast_cache.entry_count()
        }

        async fn write(&self, key: &TaskStreamKey, batches: &[RecordBatch]) {
            let mut sink = self
                .manager
                .create_stream(key.clone(), test_schema(), &self.context)
                .unwrap();
            for batch in batches {
                sink.write(batch.clone()).await.unwrap();
            }
            sink.commit().await.unwrap();
        }

        fn stream(&self, key: &TaskStreamKey, replicated: bool) -> TaskStreamSource {
            self.manager
                .fetch_stream(key.clone(), replicated, test_schema(), &self.context)
                .unwrap()
        }

        async fn fetch(
            &self,
            key: &TaskStreamKey,
            replicated: bool,
        ) -> std::result::Result<Vec<RecordBatch>, TaskStreamError> {
            self.stream(key, replicated).try_collect::<Vec<_>>().await
        }
    }

    #[tokio::test]
    async fn broadcast_cache_coalesces_concurrent_reads_and_clears_on_close_job() {
        let h = TestHarness::new(ShuffleCompression::Lz4, None);
        let k1 = test_key(0);
        let mut k2 = test_key(0);
        k2.job_id = JobId::from(2);
        let expected = vec![
            test_batch((0..64).collect()),
            test_batch((64..128).collect()),
        ];
        h.write(&k1, &expected).await;
        h.write(&k2, &expected).await;

        // 8 concurrent replicated fetches for job 1 coalesce into a single LIST + GET.
        for actual in futures::future::join_all((0..8).map(|_| h.fetch(&k1, true))).await {
            assert_eq!(actual.unwrap(), expected);
        }
        assert_eq!((h.calls(), h.entries()), ((1, 1), 1));

        // Cache job 2, then verify non-replicated fetch bypasses the cache.
        assert_eq!(h.fetch(&k2, true).await.unwrap(), expected);
        assert_eq!((h.calls(), h.entries()), ((2, 2), 2));
        assert_eq!(h.fetch(&k1, false).await.unwrap(), expected);
        assert_eq!(h.calls(), (3, 3));

        // Closing job 1 evicts job 1 only; job 2 still hits cache, job 1 misses.
        h.manager.close_job(JobId::from(1));
        assert_eq!(h.entries(), 1);
        h.fetch(&k2, true).await.unwrap();
        assert_eq!(h.calls(), (3, 3));
        h.fetch(&k1, true).await.unwrap();
        assert_eq!(h.calls(), (4, 4));
    }

    #[tokio::test]
    async fn broadcast_cache_detached_fetch_survives_all_consumers_canceling() {
        let h = TestHarness::new(ShuffleCompression::None, None);
        let key = test_key(0);
        let expected = vec![test_batch((0..32).collect())];
        h.write(&key, &expected).await;

        let gate = h.store.install_gate();
        let (mut s1, mut s2) = (h.stream(&key, true), h.stream(&key, true));
        let h1 = tokio::spawn(async move { s1.try_next().await });
        let h2 = tokio::spawn(async move { s2.try_next().await });
        gate.entered.notified().await;

        // Cancel every consumer while GET is in flight, then release the detached fetch.
        h1.abort();
        h2.abort();
        assert!(h1.await.is_err() && h2.await.is_err());
        gate.release.notify_one();

        assert_eq!(h.fetch(&key, true).await.unwrap(), expected);
        assert_eq!(h.calls(), (1, 1));
    }

    #[tokio::test]
    async fn broadcast_cache_negative_caches_oversized_entries() {
        let batch = test_batch((0..64).collect());
        let b = batch.get_array_memory_size();
        let h = TestHarness::new(ShuffleCompression::None, Some((b / 2, b * 4)));
        let key = test_key(0);
        h.write(&key, std::slice::from_ref(&batch)).await;

        // First fetch attempts admission (1 GET), exceeds limit, and falls back (2nd GET).
        assert_eq!(h.fetch(&key, true).await.unwrap(), vec![batch.clone()]);
        assert_eq!((h.calls(), h.entries()), ((2, 2), 1));

        // Second fetch hits negative cache and streams directly from storage (1 GET).
        assert_eq!(h.fetch(&key, true).await.unwrap(), vec![batch]);
        assert_eq!(h.calls(), (3, 3));
    }

    #[tokio::test]
    async fn broadcast_cache_retries_after_error_and_ignores_stale_completion() {
        let h = TestHarness::new(ShuffleCompression::None, None);
        let batch = test_batch((0..64).collect());
        let key = test_key(1);
        h.write(&key, std::slice::from_ref(&batch)).await;

        // Error is not cached; immediate retry succeeds.
        h.store.fail_next_get.store(true, Ordering::SeqCst);
        assert!(h.fetch(&key, true).await.is_err());
        assert_eq!(h.entries(), 0);
        assert_eq!(h.fetch(&key, true).await.unwrap(), vec![batch.clone()]);
        assert_eq!(h.entries(), 1);
        h.manager.close_job(key.job_id);

        // Stale failure from an old generation must not evict a newer entry for the same key.
        h.store.fail_next_get.store(true, Ordering::SeqCst);
        let gate = h.store.install_gate();
        let mut stale_stream = h.stream(&key, true);
        let stale_task = tokio::spawn(async move { stale_stream.try_next().await });
        gate.entered.notified().await;

        h.manager.close_job(key.job_id);
        assert_eq!(h.fetch(&key, true).await.unwrap(), vec![batch]);
        let calls_after_fresh = h.calls();

        gate.release.notify_one();
        assert!(stale_task.await.unwrap().is_err());
        assert_eq!(h.entries(), 1);
        h.fetch(&key, true).await.unwrap();
        assert_eq!(h.calls(), calls_after_fresh);
    }

    #[tokio::test]
    async fn broadcast_cache_evicts_oldest_entry_fifo() {
        let batch = test_batch((0..64).collect());
        let b = batch.get_array_memory_size();
        let h = TestHarness::new(ShuffleCompression::None, Some((b * 2, b * 2)));
        let keys = [test_key(1), test_key(2), test_key(3)];
        for key in &keys {
            h.write(key, std::slice::from_ref(&batch)).await;
            assert_eq!(h.fetch(key, true).await.unwrap(), vec![batch.clone()]);
        }
        // Capacity holds 2 entries, so inserting keys[2] evicted the oldest (keys[0]).
        assert_eq!((h.calls(), h.entries()), ((3, 3), 2));

        // Survivors hit cache; evicted oldest key misses and re-reads from storage.
        for key in [&keys[1], &keys[2]] {
            h.fetch(key, true).await.unwrap();
        }
        assert_eq!(h.calls(), (3, 3));
        h.fetch(&keys[0], true).await.unwrap();
        assert_eq!(h.calls(), (4, 4));
    }
}
