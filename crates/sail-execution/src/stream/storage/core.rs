// SPDX-License-Identifier: Apache-2.0

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::StreamDecoder;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use log::warn;
use object_store::path::Path;
use object_store::{
    GetResult, GetResultPayload, MultipartUpload, ObjectStore, ObjectStoreExt, PutPayload,
};
use url::Url;

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskStreamKey};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamWriteState};

/// Default multipart upload part size (5 MiB, S3's minimum). Files within `chunk_size` use a
/// single `put()`; larger files promote to uniform-part `put_multipart()` (required by R2/S3).
const DEFAULT_MULTIPART_CHUNK_SIZE: usize = 5 * 1024 * 1024;

/// Default maximum number of parts per multipart upload (S3's hard limit).
const DEFAULT_MAX_MULTIPART_PARTS: usize = 10_000;

/// Arrow IPC stream end-of-stream continuation marker size written by `finish()`.
const ARROW_IPC_EOS_BYTES: usize = 8;

/// Chunk size (1 MiB) for streaming reads from `GetResultPayload::File`.
const LOCAL_FILE_READ_CHUNK_SIZE: usize = 1024 * 1024;

fn stream_err(err: impl std::error::Error + Send + Sync + 'static) -> TaskStreamError {
    TaskStreamError::External(Arc::new(err))
}

fn df_ext(err: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(err))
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
        Ok(Box::new(StorageStreamSink::new(
            store,
            prefix,
            schema,
            options,
            self.max_file_size,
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
                .map_err(stream_err)
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .map(|meta| meta.location)
                .collect::<Vec<_>>();
            locations.sort();
            Ok::<_, TaskStreamError>(locations)
        })
        .map_ok(move |locations| {
            let store = Arc::clone(&store);
            futures::stream::iter(locations)
                .then(move |location| {
                    let store = Arc::clone(&store);
                    async move {
                        let result = store.get(&location).await.map_err(stream_err)?;
                        Ok::<_, TaskStreamError>(decode_ipc_stream(into_chunked_byte_stream(
                            result,
                        )))
                    }
                })
                .try_flatten()
        })
        .try_flatten();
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

fn decode_ipc_stream(
    bytes: BoxStream<'static, object_store::Result<Bytes>>,
) -> impl futures::Stream<Item = std::result::Result<RecordBatch, TaskStreamError>> {
    futures::stream::try_unfold(
        (bytes, StreamDecoder::new(), Buffer::from(&[][..])),
        |(mut bytes, mut decoder, mut pending)| async move {
            loop {
                if let Some(batch) = decoder.decode(&mut pending).map_err(stream_err)? {
                    return Ok(Some((batch, (bytes, decoder, pending))));
                }
                match bytes.next().await {
                    Some(Ok(chunk)) if !chunk.is_empty() => {
                        debug_assert!(pending.is_empty());
                        pending = Buffer::from(chunk);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(err)) => return Err(stream_err(err)),
                    None => {
                        decoder.finish().map_err(stream_err)?;
                        if decoder.schema().is_none() {
                            return Err(stream_err(DataFusionError::Execution(
                                "storage shuffle file missing Arrow IPC schema".to_string(),
                            )));
                        }
                        return Ok(None);
                    }
                }
            }
        },
    )
}

fn into_chunked_byte_stream(result: GetResult) -> BoxStream<'static, object_store::Result<Bytes>> {
    match result.payload {
        GetResultPayload::Stream(stream) => stream,
        GetResultPayload::File(file, path) => {
            let remaining = result.range.end.saturating_sub(result.range.start);
            let seek_to = Some(result.range.start);
            Box::pin(futures::stream::try_unfold(
                (file, path, seek_to, remaining),
                |(mut file, path, seek_to, remaining)| async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let to_read = remaining.min(LOCAL_FILE_READ_CHUNK_SIZE as u64) as usize;
                    let (file, path, read_result) = tokio::task::spawn_blocking(move || {
                        let res = (|| -> std::io::Result<Vec<u8>> {
                            if let Some(start) = seek_to {
                                file.seek(SeekFrom::Start(start))?;
                            }
                            let mut buf = vec![0u8; to_read];
                            file.read_exact(&mut buf)?;
                            Ok(buf)
                        })();
                        (file, path, res)
                    })
                    .await
                    .map_err(|e| object_store::Error::Generic {
                        store: "LocalFileSystem",
                        source: Box::new(e),
                    })?;
                    let buf = read_result.map_err(|source| object_store::Error::Generic {
                        store: "LocalFileSystem",
                        source: format!("failed to read {}: {source}", path.display()).into(),
                    })?;
                    let next_remaining = remaining - buf.len() as u64;
                    Ok(Some((Bytes::from(buf), (file, path, None, next_remaining))))
                },
            ))
        }
    }
}

struct StorageStreamSink {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    schema: SchemaRef,
    options: IpcWriteOptions,
    max_file_size: usize,
    chunk_size: usize,
    max_multipart_parts: usize,
    writer: Option<StreamWriter<Vec<u8>>>,
    upload: Option<Box<dyn MultipartUpload>>,
    uploaded_parts: usize,
    file_index: usize,
    failed: bool,
}

impl StorageStreamSink {
    fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
    ) -> Self {
        // Scale chunk size when `max_file_size` exceeds ~48.8 GiB so typical files fit within
        // S3's 10,000-part limit; `write()` and `flush_file()` also enforce the part budget.
        let chunk_size = DEFAULT_MULTIPART_CHUNK_SIZE
            .max(max_file_size.div_ceil(DEFAULT_MAX_MULTIPART_PARTS - 1));
        Self::with_limits(
            store,
            prefix,
            schema,
            options,
            max_file_size,
            chunk_size,
            DEFAULT_MAX_MULTIPART_PARTS,
        )
    }

    fn with_limits(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
        chunk_size: usize,
        max_multipart_parts: usize,
    ) -> Self {
        Self {
            store,
            prefix,
            schema,
            options,
            max_file_size,
            chunk_size: chunk_size.max(1),
            max_multipart_parts: max_multipart_parts.max(1),
            writer: None,
            upload: None,
            uploaded_parts: 0,
            file_index: 0,
            failed: false,
        }
    }

    fn current_file_path(&self) -> Path {
        self.prefix
            .clone()
            .join(format!("part-{:020}.arrow", self.file_index))
    }

    fn new_writer(&self) -> Result<StreamWriter<Vec<u8>>> {
        StreamWriter::try_new_with_options(Vec::new(), self.schema.as_ref(), self.options.clone())
            .map_err(df_ext)
    }

    async fn reset_file_state(&mut self) {
        // Borrow `self.upload` in place until `abort().await` completes so that if this
        // future is cancelled mid-abort, `Drop` still sees `self.upload` and retries abort.
        if let Some(upload) = self.upload.as_mut() {
            if let Err(err) = upload.abort().await {
                warn!("failed to abort storage shuffle multipart upload: {err}");
            }
            self.upload = None;
        }
        self.writer = None;
        self.uploaded_parts = 0;
    }

    async fn fail_and_reset(&mut self) {
        self.failed = true;
        self.reset_file_state().await;
    }

    async fn ensure_multipart_upload(&mut self) -> Result<&mut (dyn MultipartUpload + '_)> {
        if self.upload.is_none() {
            let path = self.current_file_path();
            self.upload = Some(self.store.put_multipart(&path).await.map_err(df_ext)?);
        }
        match self.upload.as_deref_mut() {
            Some(upload) => Ok(upload),
            None => Err(DataFusionError::Internal(
                "storage shuffle multipart upload is not present".to_string(),
            )),
        }
    }

    async fn upload_part(&mut self, part: Bytes) -> Result<()> {
        self.ensure_multipart_upload()
            .await?
            .put_part(PutPayload::from(part))
            .await
            .map_err(df_ext)?;
        self.uploaded_parts += 1;
        Ok(())
    }

    async fn flush_multipart_chunks(&mut self) -> Result<()> {
        let Some(writer) = self.writer.as_mut() else {
            return Ok(());
        };
        if writer.get_ref().len() < self.chunk_size {
            return Ok(());
        }
        let mut bytes = Bytes::from(std::mem::take(writer.get_mut()));
        // Poison the sink before awaiting so cancelling mid-upload cannot silently drop
        // bytes and let a later `commit()` succeed.
        self.failed = true;
        let res = async {
            while bytes.len() >= self.chunk_size {
                let part = bytes.split_to(self.chunk_size);
                self.upload_part(part).await?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => {
                if !bytes.is_empty()
                    && let Some(writer) = self.writer.as_mut()
                {
                    writer.get_mut().extend_from_slice(&bytes);
                }
                self.failed = false;
                Ok(())
            }
            Err(err) => {
                self.fail_and_reset().await;
                Err(err)
            }
        }
    }

    async fn flush_file(&mut self) -> Result<()> {
        if self.writer.is_none() {
            return Ok(());
        }
        // Poison the sink before taking `writer` or awaiting I/O so cancellation leaves the
        // sink failed (preventing a silent `Ok(())` on a subsequent `commit()`), while keeping
        // `self.upload` in place until `complete()` succeeds so `Drop` can still abort it.
        self.failed = true;
        match self.flush_file_inner().await {
            Ok(()) => {
                self.upload = None;
                self.uploaded_parts = 0;
                self.file_index += 1;
                self.failed = false;
                Ok(())
            }
            Err(err) => {
                self.fail_and_reset().await;
                Err(err)
            }
        }
    }

    async fn flush_file_inner(&mut self) -> Result<()> {
        let mut writer = self.writer.take().ok_or_else(|| {
            DataFusionError::Internal("storage shuffle writer is not present".to_string())
        })?;
        writer.finish().map_err(df_ext)?;
        let mut bytes = Bytes::from(writer.into_inner().map_err(df_ext)?);

        // Promote to multipart if an upload is already active or the finalized buffer exceeds
        // `chunk_size`, keeping every non-final part strictly equal to `chunk_size`.
        if self.upload.is_some() || bytes.len() > self.chunk_size {
            let remaining_parts = bytes.len().div_ceil(self.chunk_size);
            if self.uploaded_parts + remaining_parts > self.max_multipart_parts {
                return Err(DataFusionError::Execution(format!(
                    "storage shuffle file exceeds maximum multipart part limit ({})",
                    self.max_multipart_parts
                )));
            }
            while !bytes.is_empty() {
                let n = bytes.len().min(self.chunk_size);
                let part = bytes.split_to(n);
                self.upload_part(part).await?;
            }
            self.ensure_multipart_upload()
                .await?
                .complete()
                .await
                .map_err(df_ext)?;
        } else {
            let path = self.current_file_path();
            self.store
                .put(&path, PutPayload::from(bytes))
                .await
                .map_err(df_ext)?;
        }
        Ok(())
    }
}

impl Drop for StorageStreamSink {
    fn drop(&mut self) {
        // Best-effort abort when dropped inside a Tokio runtime; object-store bucket
        // lifecycle rules should still clean up incomplete uploads on abrupt process exit.
        if let Some(mut upload) = self.upload.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                if let Err(err) = upload.abort().await {
                    warn!("failed to abort storage shuffle multipart upload on drop: {err}");
                }
            });
        }
    }
}

#[tonic::async_trait]
impl TaskStreamChannelSink for StorageStreamSink {
    async fn write(&mut self, batch: RecordBatch) -> Result<TaskStreamWriteState> {
        if self.failed {
            return Err(DataFusionError::Internal(
                "storage shuffle sink is in a failed state".to_string(),
            ));
        }
        if let Some(writer) = self.writer.as_ref() {
            // Heuristic pre-write rotation check (framing slack + 8-byte EOS) so a batch that
            // would push the current file past `max_multipart_parts` rotates proactively.
            let framing_slack = 1024 + batch.num_columns() * 64;
            let est_bytes = writer.get_ref().len()
                + batch.get_array_memory_size()
                + framing_slack
                + ARROW_IPC_EOS_BYTES;
            if self.uploaded_parts + est_bytes.div_ceil(self.chunk_size) >= self.max_multipart_parts
            {
                self.flush_file().await?;
            }
        }
        let buffer_len = {
            let writer = match self.writer.as_mut() {
                Some(writer) => writer,
                None => match self.new_writer() {
                    Ok(writer) => self.writer.insert(writer),
                    Err(err) => {
                        self.fail_and_reset().await;
                        return Err(err);
                    }
                },
            };
            if let Err(error) = writer.write(&batch) {
                self.fail_and_reset().await;
                return Err(df_ext(error));
            }
            writer.get_ref().len()
        };
        let total_file_bytes = self.uploaded_parts * self.chunk_size + buffer_len;
        // Reserve room for the trailing partial chunk plus the 8-byte Arrow IPC EOS marker
        // so finalizing this file never exceeds `max_multipart_parts`.
        let projected_final_parts =
            self.uploaded_parts + (buffer_len + ARROW_IPC_EOS_BYTES).div_ceil(self.chunk_size);
        if total_file_bytes >= self.max_file_size
            || projected_final_parts >= self.max_multipart_parts
        {
            self.flush_file().await?;
        } else if buffer_len >= self.chunk_size {
            self.flush_multipart_chunks().await?;
        }
        Ok(TaskStreamWriteState::Active)
    }

    async fn commit(mut self: Box<Self>) -> Result<()> {
        if self.failed {
            return Err(DataFusionError::Internal(
                "storage shuffle sink is in a failed state".to_string(),
            ));
        }
        self.flush_file().await
    }

    async fn abort(mut self: Box<Self>) -> Result<()> {
        self.reset_file_state().await;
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
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;
    use object_store::memory::InMemory;

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]))
    }

    fn test_batch(values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(test_schema(), vec![Arc::new(Int32Array::from(values))]).unwrap()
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

    fn test_channel_prefix(channel: usize) -> Path {
        Path::from(format!(
            "shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-{channel}"
        ))
    }

    fn test_context_for(url: &Url, store: Arc<dyn ObjectStore>) -> TaskContext {
        let runtime = RuntimeEnvBuilder::new().build_arc().unwrap();
        runtime.register_object_store(url, store);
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

    fn test_context(store: Arc<dyn ObjectStore>) -> TaskContext {
        test_context_for(&Url::parse("memory:///").unwrap(), store)
    }

    fn test_manager(max_file_size: usize, compression: ShuffleCompression) -> StorageStreamManager {
        StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            max_file_size,
            compression,
        )
    }

    fn test_sink(
        store: &Arc<ChunkedObjectStore>,
        channel: usize,
        max_file_size: usize,
        chunk_size: usize,
        max_parts: usize,
        compression: ShuffleCompression,
    ) -> Box<StorageStreamSink> {
        Box::new(StorageStreamSink::with_limits(
            Arc::clone(store) as Arc<dyn ObjectStore>,
            test_channel_prefix(channel),
            test_schema(),
            compression.ipc_write_options().unwrap(),
            max_file_size,
            chunk_size,
            max_parts,
        ))
    }

    async fn write_commit_read(
        mut sink: Box<dyn TaskStreamChannelSink>,
        manager: &StorageStreamManager,
        key: TaskStreamKey,
        context: &TaskContext,
        batches: &[RecordBatch],
    ) -> Vec<RecordBatch> {
        for batch in batches {
            sink.write(batch.clone()).await.unwrap();
        }
        sink.commit().await.unwrap();
        manager
            .fetch_stream(key, test_schema(), context)
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    async fn wait_for_aborts(store: &ChunkedObjectStore, expected: usize) {
        for _ in 0..200 {
            if store.tracker.abort_calls.load(Ordering::SeqCst) == expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(store.tracker.abort_calls.load(Ordering::SeqCst), expected);
    }

    fn assert_uniform_part_sizes(sizes: &[Vec<usize>], chunk_size: usize) {
        for parts in sizes {
            assert!(!parts.is_empty());
            for &size in &parts[..parts.len() - 1] {
                assert_eq!(size, chunk_size);
            }
            assert!((1..=chunk_size).contains(parts.last().unwrap()));
        }
    }

    async fn fetch_raw_file_err(channel: usize, bytes: Vec<u8>) -> TaskStreamError {
        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let manager = test_manager(1024 * 1024, ShuffleCompression::None);
        let key = test_key(channel);
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from(bytes))
            .await
            .unwrap();
        manager
            .fetch_stream(key, test_schema(), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
    }

    #[derive(Debug, Default)]
    struct UploadTracker {
        put_calls: AtomicUsize,
        multipart_calls: AtomicUsize,
        part_calls: AtomicUsize,
        abort_calls: AtomicUsize,
        part_sizes: Mutex<Vec<Vec<usize>>>,
        fail_put_part_on_call: AtomicUsize,
        stall_put_part_on_call: AtomicUsize,
        stall_abort_on_call: AtomicUsize,
        fail_complete: AtomicBool,
    }

    #[derive(Debug)]
    struct CountingUpload {
        inner: Box<dyn MultipartUpload>,
        upload_index: usize,
        tracker: Arc<UploadTracker>,
    }

    #[tonic::async_trait]
    impl MultipartUpload for CountingUpload {
        fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
            let call = self.tracker.part_calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.tracker.part_sizes.lock().unwrap()[self.upload_index].push(data.content_length());
            if self.tracker.stall_put_part_on_call.load(Ordering::SeqCst) == call {
                return Box::pin(std::future::pending());
            }
            if self.tracker.fail_put_part_on_call.load(Ordering::SeqCst) == call {
                return Box::pin(async {
                    Err(object_store::Error::Generic {
                        store: "ChunkedObjectStore",
                        source: "injected put_part failure".into(),
                    })
                });
            }
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            if self.tracker.fail_complete.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "ChunkedObjectStore",
                    source: "injected complete failure".into(),
                });
            }
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            let call = self.tracker.abort_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.tracker.stall_abort_on_call.load(Ordering::SeqCst) == call {
                std::future::pending::<()>().await;
            }
            self.inner.abort().await
        }
    }

    #[derive(Debug)]
    struct ChunkedObjectStore {
        inner: Arc<InMemory>,
        read_chunk_bytes: usize,
        tracker: Arc<UploadTracker>,
    }

    impl ChunkedObjectStore {
        fn new(read_chunk_bytes: usize) -> Self {
            Self {
                inner: Arc::new(InMemory::new()),
                read_chunk_bytes,
                tracker: Arc::new(UploadTracker::default()),
            }
        }
    }

    impl std::fmt::Display for ChunkedObjectStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ChunkedObjectStore")
        }
    }

    #[tonic::async_trait]
    impl ObjectStore for ChunkedObjectStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.tracker.put_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.tracker.multipart_calls.fetch_add(1, Ordering::SeqCst);
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            let upload_index = {
                let mut sizes = self.tracker.part_sizes.lock().unwrap();
                let idx = sizes.len();
                sizes.push(Vec::new());
                idx
            };
            Ok(Box::new(CountingUpload {
                inner,
                upload_index,
                tracker: Arc::clone(&self.tracker),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let mut res = self.inner.get_opts(location, options).await?;
            let GetResultPayload::Stream(stream) = std::mem::replace(
                &mut res.payload,
                GetResultPayload::Stream(Box::pin(futures::stream::empty())),
            ) else {
                return Ok(res);
            };
            let full = Bytes::from(stream.try_collect::<Vec<_>>().await?.concat());
            let step = self.read_chunk_bytes.max(1);
            let chunks: Vec<_> = (0..full.len())
                .step_by(step)
                .map(|start| Ok(full.slice(start..(start + step).min(full.len()))))
                .collect();
            res.payload = GetResultPayload::Stream(Box::pin(futures::stream::iter(chunks)));
            Ok(res)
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
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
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
        let key = test_key(5);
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
        let key = test_key(5);
        let error = manager
            .store_and_prefix(&key, &TaskContext::default())
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid argument: missing shuffle storage path"
        );
    }

    #[tokio::test]
    async fn small_file_uses_single_put_and_streams_back_for_all_compressions() {
        for compression in [
            ShuffleCompression::None,
            ShuffleCompression::Lz4,
            ShuffleCompression::Zstd,
        ] {
            let store = Arc::new(ChunkedObjectStore::new(19));
            let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
            let manager = test_manager(1024 * 1024, compression);
            let key = test_key(0);
            let expected = vec![
                test_batch((0..128).collect()),
                test_batch((128..256).collect()),
            ];
            let sink = manager
                .create_stream(key.clone(), test_schema(), &context)
                .unwrap();
            let actual = write_commit_read(sink, &manager, key, &context, &expected).await;
            assert_eq!(store.tracker.put_calls.load(Ordering::SeqCst), 1);
            assert_eq!(store.tracker.multipart_calls.load(Ordering::SeqCst), 0);
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn multipart_rotates_multiple_files_and_streams_all_back() {
        let store = Arc::new(ChunkedObjectStore::new(23));
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let key = test_key(10);
        let manager = test_manager(2048, ShuffleCompression::Lz4);
        let sink = test_sink(
            &store,
            10,
            2048,
            512,
            DEFAULT_MAX_MULTIPART_PARTS,
            ShuffleCompression::Lz4,
        );
        let expected: Vec<RecordBatch> = (0..10)
            .map(|i| test_batch(((i * 300)..((i + 1) * 300)).collect()))
            .collect();
        let actual = write_commit_read(sink, &manager, key, &context, &expected).await;

        assert_eq!(store.tracker.put_calls.load(Ordering::SeqCst), 0);
        assert!(store.tracker.multipart_calls.load(Ordering::SeqCst) >= 2);
        assert!(store.tracker.part_calls.load(Ordering::SeqCst) >= 4);
        let sizes = store.tracker.part_sizes.lock().unwrap().clone();
        assert_uniform_part_sizes(&sizes, 512);
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn upload_failures_abort_and_poison_sink() {
        enum Fault {
            PutPart,
            Complete,
            TooManyParts,
        }
        for (channel, fault, max_file_size, chunk_size, max_parts, rows, expected_err, aborts) in [
            (
                11,
                Fault::PutPart,
                64 * 1024,
                512,
                DEFAULT_MAX_MULTIPART_PARTS,
                500,
                "injected put_part failure",
                1,
            ),
            (
                12,
                Fault::Complete,
                1024,
                512,
                DEFAULT_MAX_MULTIPART_PARTS,
                400,
                "injected complete failure",
                1,
            ),
            (
                18,
                Fault::TooManyParts,
                64 * 1024,
                64,
                2,
                256,
                "maximum multipart part limit",
                0,
            ),
        ] {
            let store = Arc::new(ChunkedObjectStore::new(64));
            match fault {
                Fault::PutPart => store
                    .tracker
                    .fail_put_part_on_call
                    .store(2, Ordering::SeqCst),
                Fault::Complete => store.tracker.fail_complete.store(true, Ordering::SeqCst),
                Fault::TooManyParts => {}
            }
            let mut sink = test_sink(
                &store,
                channel,
                max_file_size,
                chunk_size,
                max_parts,
                ShuffleCompression::None,
            );
            let err = sink
                .write(test_batch((0..rows).collect()))
                .await
                .unwrap_err();
            assert!(
                err.to_string().contains(expected_err),
                "channel {channel}: unexpected error {err}"
            );
            assert_eq!(store.tracker.abort_calls.load(Ordering::SeqCst), aborts);
            assert!(
                sink.write(test_batch(vec![1]))
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("failed state")
            );
            assert!(sink.commit().await.is_err());
        }
    }

    #[tokio::test]
    async fn explicit_abort_cleans_up_in_flight_multipart_upload() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        let mut sink = test_sink(
            &store,
            2,
            64 * 1024,
            256,
            DEFAULT_MAX_MULTIPART_PARTS,
            ShuffleCompression::None,
        );
        sink.write(test_batch((0..200).collect())).await.unwrap();
        assert!(sink.upload.is_some());
        sink.abort().await.unwrap();
        assert_eq!(store.tracker.abort_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn invalid_shuffle_files_return_error() {
        let mut writer = StreamWriter::try_new(Vec::new(), test_schema().as_ref()).unwrap();
        writer.write(&test_batch((0..128).collect())).unwrap();
        writer.finish().unwrap();
        let full = writer.into_inner().unwrap();
        let truncated = full[..full.len() / 2].to_vec();
        let eos_only = vec![0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00];

        for (channel, bytes, expected_msg) in [
            (4, Vec::new(), "missing Arrow IPC schema"),
            (15, eos_only, "missing Arrow IPC schema"),
            (3, truncated, "Unexpected End of Stream"),
        ] {
            let err = fetch_raw_file_err(channel, bytes).await;
            assert!(
                err.to_string().contains(expected_msg),
                "channel {channel}: unexpected error {err}"
            );
        }
    }

    #[tokio::test]
    async fn cancelled_abort_preserves_upload_for_drop_cleanup() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        store.tracker.stall_abort_on_call.store(1, Ordering::SeqCst);
        let mut sink = test_sink(
            &store,
            16,
            64 * 1024,
            256,
            DEFAULT_MAX_MULTIPART_PARTS,
            ShuffleCompression::None,
        );
        sink.write(test_batch((0..200).collect())).await.unwrap();
        assert!(sink.upload.is_some());

        // Cancel `reset_file_state()` mid-abort; `self.upload` must remain intact so `Drop`
        // spawns a retry abort.
        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(20),
            sink.reset_file_state(),
        )
        .await;
        assert!(timed_out.is_err());
        assert_eq!(store.tracker.abort_calls.load(Ordering::SeqCst), 1);
        assert!(sink.upload.is_some());

        drop(sink);
        wait_for_aborts(&store, 2).await;
    }

    #[tokio::test]
    async fn multipart_rotates_before_exceeding_max_parts_budget() {
        let store = Arc::new(ChunkedObjectStore::new(31));
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let key = test_key(17);
        let manager = test_manager(1024 * 1024, ShuffleCompression::None);
        let max_parts = 4;
        // `max_file_size` is huge (1 MiB), so rotation must be driven purely by `max_parts = 4`.
        let sink = test_sink(
            &store,
            17,
            1024 * 1024,
            512,
            max_parts,
            ShuffleCompression::None,
        );
        let expected: Vec<RecordBatch> = (0..12)
            .map(|i| test_batch(((i * 100)..((i + 1) * 100)).collect()))
            .collect();
        let actual = write_commit_read(sink, &manager, key, &context, &expected).await;

        let sizes = store.tracker.part_sizes.lock().unwrap().clone();
        assert!(sizes.len() >= 2);
        for parts in &sizes {
            assert!(parts.len() <= max_parts);
        }
        assert_uniform_part_sizes(&sizes, 512);
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn cancelled_flush_poisons_sink_and_aborts_upload_on_drop() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        store
            .tracker
            .stall_put_part_on_call
            .store(2, Ordering::SeqCst);
        let mut sink = test_sink(
            &store,
            13,
            1024,
            512,
            DEFAULT_MAX_MULTIPART_PARTS,
            ShuffleCompression::None,
        );

        // Cancel `write()` mid-flush while part 2 is stalled.
        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(20),
            sink.write(test_batch((0..400).collect())),
        )
        .await;
        assert!(timed_out.is_err());

        // Subsequent commit() must fail rather than silently returning Ok(()).
        let err = sink.commit().await.unwrap_err();
        assert!(err.to_string().contains("failed state"));

        // Dropping the sink after commit() returns must abort the in-flight upload.
        wait_for_aborts(&store, 1).await;
    }

    #[tokio::test]
    async fn local_filesystem_streaming_read_round_trip() {
        let dir =
            std::env::temp_dir().join(format!("sail-storage-shuffle-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(object_store::local::LocalFileSystem::new());
        let url = Url::from_directory_path(&dir).unwrap();
        let context = test_context_for(&url, store);
        let manager = StorageStreamManager::new(
            Some(url.to_string()),
            "session-1".to_string(),
            4 * 1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(14);
        // ~1.6 MiB of uncompressed i32 data spans >1 LOCAL_FILE_READ_CHUNK_SIZE (1 MiB) block.
        let expected = vec![
            test_batch((0..200_000).collect()),
            test_batch((200_000..400_000).collect()),
        ];
        let sink = manager
            .create_stream(key.clone(), test_schema(), &context)
            .unwrap();
        let actual = write_commit_read(sink, &manager, key, &context, &expected).await;
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn local_file_stream_seeks_range_and_errors_on_premature_eof() {
        let file_path = std::env::temp_dir().join(format!(
            "sail-storage-shuffle-eof-test-{}.bin",
            std::process::id()
        ));
        std::fs::write(&file_path, b"0123456789").unwrap();
        let meta = object_store::ObjectMeta {
            location: Path::from("test.bin"),
            last_modified: chrono::Utc::now(),
            size: 10,
            e_tag: None,
            version: None,
        };

        // 1. Non-zero range start must seek to `range.start`.
        let range_res = GetResult {
            payload: GetResultPayload::File(
                std::fs::File::open(&file_path).unwrap(),
                file_path.clone(),
            ),
            meta: meta.clone(),
            range: 3..8,
            attributes: Default::default(),
            extensions: Default::default(),
        };
        let sliced = into_chunked_byte_stream(range_res)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat();
        assert_eq!(sliced, b"34567");

        // 2. Truncated file / range exceeding actual bytes must return an explicit error.
        let eof_res = GetResult {
            payload: GetResultPayload::File(
                std::fs::File::open(&file_path).unwrap(),
                file_path.clone(),
            ),
            meta,
            range: 0..20,
            attributes: Default::default(),
            extensions: Default::default(),
        };
        let err = into_chunked_byte_stream(eof_res)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        let _ = std::fs::remove_file(&file_path);
        assert!(err.to_string().contains("failed to read"));
    }
}
