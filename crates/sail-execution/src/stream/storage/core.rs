// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use url::Url;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskStreamKey};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamWriteState};

/// Object-storage implementation for a blocking shuffle stream. Every task attempt owns a
/// directory, allowing retries to be selected by the task scheduler without overwriting an
/// earlier attempt.
#[derive(Clone)]
pub(crate) struct StorageStreamManager {
    path: Option<String>,
    session_id: String,
    max_file_size: usize,
    compression: ShuffleCompression,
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
        }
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
        let reservation = MemoryConsumer::new(format!(
            "StorageStreamSink[{}:{}]",
            key.partition, key.channel
        ))
        .register(context.memory_pool());
        Ok(Box::new(StorageStreamSink::new(
            store,
            prefix,
            schema,
            options,
            self.max_file_size,
            reservation,
        )))
    }

    pub(crate) fn fetch_stream(
        &self,
        key: TaskStreamKey,
        _schema: SchemaRef,
        context: &TaskContext,
    ) -> ExecutionResult<TaskStreamSource> {
        let (store, prefix) = self.store_and_prefix(&key, context)?;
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
        Ok(Box::pin(output))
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
    reservation: MemoryReservation,
}

impl StorageStreamSink {
    fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
        reservation: MemoryReservation,
    ) -> Self {
        Self {
            store,
            prefix,
            schema,
            options,
            max_file_size,
            writer: None,
            file_index: 0,
            has_batches: false,
            reservation,
        }
    }

    fn new_writer(&self) -> Result<StreamWriter<Vec<u8>>> {
        StreamWriter::try_new_with_options(Vec::new(), self.schema.as_ref(), self.options.clone())
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    fn clear_buffer(&mut self) {
        self.writer = None;
        self.has_batches = false;
        self.reservation.free();
    }

    fn update_reservation(&mut self, buffer_bytes: usize) -> Result<()> {
        if let Err(error) = self.reservation.try_resize(buffer_bytes) {
            self.clear_buffer();
            return Err(error);
        }
        Ok(())
    }

    async fn flush_file(&mut self) -> Result<()> {
        if !self.has_batches {
            self.clear_buffer();
            return Ok(());
        }
        let Some(mut writer) = self.writer.take() else {
            self.clear_buffer();
            return Err(DataFusionError::Internal(
                "storage shuffle writer is not present".to_string(),
            ));
        };
        self.has_batches = false;
        if let Err(error) = writer.finish() {
            drop(writer);
            self.reservation.free();
            return Err(DataFusionError::External(Box::new(error)));
        }
        let bytes = match writer.into_inner() {
            Ok(bytes) => bytes,
            Err(error) => {
                self.reservation.free();
                return Err(DataFusionError::External(Box::new(error)));
            }
        };
        if let Err(error) = self.reservation.try_resize(bytes.capacity()) {
            drop(bytes);
            self.reservation.free();
            return Err(error);
        }
        let path = self
            .prefix
            .clone()
            .join(format!("part-{:020}.arrow", self.file_index));
        let put_result = self
            .store
            .put(&path, PutPayload::from(bytes))
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)));
        self.reservation.free();
        put_result?;
        self.file_index += 1;
        Ok(())
    }
}

impl Drop for StorageStreamSink {
    fn drop(&mut self) {
        self.clear_buffer();
    }
}

#[tonic::async_trait]
impl TaskStreamChannelSink for StorageStreamSink {
    async fn write(&mut self, batch: RecordBatch) -> Result<TaskStreamWriteState> {
        if self.writer.is_none() {
            self.writer = Some(self.new_writer()?);
        }
        let (buffer_len, buffer_capacity) = {
            let writer = self.writer.as_mut().ok_or_else(|| {
                DataFusionError::Internal("storage shuffle writer is not present".to_string())
            })?;
            if let Err(error) = writer.write(&batch) {
                self.clear_buffer();
                return Err(DataFusionError::External(Box::new(error)));
            }
            self.has_batches = true;
            let buf = writer.get_ref();
            (buf.len(), buf.capacity())
        };
        self.update_reservation(buffer_capacity)?;
        if buffer_len >= self.max_file_size {
            self.flush_file().await?;
        }
        Ok(TaskStreamWriteState::Active)
    }

    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.flush_file().await
    }

    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.clear_buffer();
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

    fn test_schema() -> SchemaRef {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]))
    }

    fn test_batch(values: Vec<i32>) -> RecordBatch {
        use datafusion::arrow::array::Int32Array;

        let schema = test_schema();
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    fn test_key(channel: usize) -> TaskStreamKey {
        TaskStreamKey {
            job_id: JobId::from(1),
            stage: 2,
            partition: 3,
            attempt: 4,
            channel,
        }
    }

    fn test_context(
        store: Arc<object_store::memory::InMemory>,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> TaskContext {
        use std::collections::HashMap;

        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()
            .unwrap();
        let url = Url::parse("memory:///").unwrap();
        runtime.register_object_store(&url, store);
        TaskContext::new(
            None,
            "session-1".to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime,
        )
    }

    #[tokio::test]
    async fn memory_pool_reservation_tracks_buffer_and_enforces_limit() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use object_store::memory::InMemory;

        let store = Arc::new(InMemory::new());
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let context = test_context(Arc::clone(&store), Arc::clone(&pool));
        let schema = test_schema();
        let batch = test_batch((0..256).collect());

        // Measure the buffered size of a single batch so max_file_size triggers on the 2nd batch.
        let probe_manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let mut probe_sink = probe_manager
            .create_stream(test_key(10), Arc::clone(&schema), &context)
            .unwrap();
        assert_eq!(pool.reserved(), 0);
        probe_sink.write(batch.clone()).await.unwrap();
        let one_batch_reserved = pool.reserved();
        assert!(one_batch_reserved > 0);
        // Dropping the sink without commit frees the reservation.
        drop(probe_sink);
        assert_eq!(pool.reserved(), 0);

        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            one_batch_reserved + 1,
            ShuffleCompression::None,
        );
        let mut sink = manager
            .create_stream(test_key(11), Arc::clone(&schema), &context)
            .unwrap();
        assert_eq!(pool.reserved(), 0);

        // First write buffers without flushing.
        sink.write(batch.clone()).await.unwrap();
        assert_eq!(pool.reserved(), one_batch_reserved);

        // Second write exceeds max_file_size and flushes to ObjectStore, releasing memory.
        sink.write(batch.clone()).await.unwrap();
        assert_eq!(pool.reserved(), 0);

        // Third write buffers again, then commit flushes and releases memory.
        sink.write(batch.clone()).await.unwrap();
        assert_eq!(pool.reserved(), one_batch_reserved);
        sink.commit().await.unwrap();
        assert_eq!(pool.reserved(), 0);

        // Verify the lazily-created multi-part files decode back to all 3 batches.
        let decoded = manager
            .fetch_stream(test_key(11), Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(decoded, vec![batch.clone(), batch.clone(), batch.clone()]);

        // Empty commit (0 writes) leaves 0 reserved and writes no objects.
        let empty_sink = probe_manager
            .create_stream(test_key(15), Arc::clone(&schema), &context)
            .unwrap();
        empty_sink.commit().await.unwrap();
        assert_eq!(pool.reserved(), 0);
        let empty_decoded = probe_manager
            .fetch_stream(test_key(15), Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(empty_decoded.is_empty());

        // Compressed streams (LZ4) also track and release reservations cleanly.
        let lz4_manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::Lz4,
        );
        let mut lz4_sink = lz4_manager
            .create_stream(test_key(16), Arc::clone(&schema), &context)
            .unwrap();
        lz4_sink.write(batch.clone()).await.unwrap();
        assert!(pool.reserved() > 0);
        lz4_sink.commit().await.unwrap();
        assert_eq!(pool.reserved(), 0);

        // Aborting a buffered sink frees the reservation.
        let mut abort_sink = probe_manager
            .create_stream(test_key(12), Arc::clone(&schema), &context)
            .unwrap();
        abort_sink.write(batch.clone()).await.unwrap();
        assert_eq!(pool.reserved(), one_batch_reserved);
        abort_sink.abort().await.unwrap();
        assert_eq!(pool.reserved(), 0);

        // A subsequent write exceeding the pool budget frees the prior reservation cleanly.
        let tight_pool: Arc<dyn MemoryPool> =
            Arc::new(GreedyMemoryPool::new(one_batch_reserved + 64));
        let tight_context = test_context(Arc::clone(&store), Arc::clone(&tight_pool));
        let mut tight_sink = probe_manager
            .create_stream(test_key(14), Arc::clone(&schema), &tight_context)
            .unwrap();
        tight_sink.write(batch.clone()).await.unwrap();
        assert_eq!(tight_pool.reserved(), one_batch_reserved);
        let large_batch = test_batch((0..4096).collect());
        let error = tight_sink.write(large_batch).await.unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got: {error}"
        );
        assert_eq!(tight_pool.reserved(), 0);

        // A tiny memory pool rejects the first write and leaves 0 reserved.
        let tiny_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16));
        let tiny_context = test_context(store, Arc::clone(&tiny_pool));
        let mut tiny_sink = probe_manager
            .create_stream(test_key(13), schema, &tiny_context)
            .unwrap();
        let error = tiny_sink.write(batch).await.unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got: {error}"
        );
        assert_eq!(tiny_pool.reserved(), 0);
    }

    #[tokio::test]
    async fn flush_updates_reservation_when_finish_reallocates_buffer() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        use object_store::memory::InMemory;

        let store = Arc::new(InMemory::new());
        let schema = test_schema();
        let batch = test_batch((0..64).collect());
        let options = ShuffleCompression::None.ipc_write_options().unwrap();

        // Measure the exact tight buffer size after writing one batch.
        let probe_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let mut probe_sink = StorageStreamSink::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-0/channel-20"),
            Arc::clone(&schema),
            options.clone(),
            1024 * 1024,
            MemoryConsumer::new("StorageStreamSink").register(&probe_pool),
        );
        probe_sink.write(batch.clone()).await.unwrap();
        let tight_cap = {
            let buf = probe_sink.writer.as_mut().unwrap().get_mut();
            buf.shrink_to_fit();
            buf.capacity()
        };
        drop(probe_sink);
        assert_eq!(probe_pool.reserved(), 0);

        // Cap the pool at the exact pre-finish capacity: `finish()` appends the IPC EOS
        // marker and reallocates the Vec, so `try_resize` must reject and free all memory.
        let tight_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(tight_cap));
        let mut sink = StorageStreamSink::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-0/channel-21"),
            Arc::clone(&schema),
            options,
            1024 * 1024,
            MemoryConsumer::new("StorageStreamSink").register(&tight_pool),
        );
        let mut writer = StreamWriter::try_new_with_options(
            Vec::with_capacity(tight_cap),
            &schema,
            sink.options.clone(),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.get_mut().shrink_to_fit();
        let pre_finish_cap = writer.get_ref().capacity();
        assert_eq!(pre_finish_cap, tight_cap);
        assert_eq!(writer.get_ref().len(), pre_finish_cap);
        sink.writer = Some(writer);
        sink.has_batches = true;
        sink.reservation.try_resize(pre_finish_cap).unwrap();
        assert_eq!(tight_pool.reserved(), pre_finish_cap);

        let error = Box::new(sink).commit().await.unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted when finish() reallocates beyond pool limit, got: {error}"
        );
        assert_eq!(tight_pool.reserved(), 0);
    }
}
