// SPDX-License-Identifier: Apache-2.0

use std::io::{ErrorKind, Read};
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

/// Default multipart upload part size (5 MiB, matching S3's minimum part size).
/// A file promotes to `put_multipart()` as soon as its in-progress buffer reaches `chunk_size`
/// (or when finalized above `chunk_size`), uploading uniform `chunk_size`-byte parts sequentially
/// (required by S3-compatible stores such as Cloudflare R2, with only the final part allowed to
/// be smaller) to bound per-channel write memory. Files that stay within `chunk_size` use a
/// single `put()` RPC.
const DEFAULT_MULTIPART_CHUNK_SIZE: usize = 5 * 1024 * 1024;

/// Default maximum number of parts per multipart upload (S3's hard limit).
const DEFAULT_MAX_MULTIPART_PARTS: usize = 10_000;

/// Size in bytes of the Arrow IPC stream end-of-stream continuation marker written by `finish()`.
const ARROW_IPC_EOS_BYTES: usize = 8;

/// Chunk size (1 MiB) for streaming reads from `GetResultPayload::File`.
/// `GetResult::into_stream()` reads local files in 8 KiB `spawn_blocking` hops; larger blocks
/// keep memory bounded while avoiding excessive blocking-pool overhead on `file://` shuffle paths.
const LOCAL_FILE_READ_CHUNK_SIZE: usize = 1024 * 1024;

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
                        byte_stream: None,
                        decoder: StreamDecoder::new(),
                        pending: Buffer::from(&[][..]),
                        saw_bytes: false,
                    },
                    |mut state| async move {
                        loop {
                            if let Some(byte_stream) = state.byte_stream.as_mut() {
                                match state.decoder.decode(&mut state.pending) {
                                    Ok(Some(batch)) => return Ok(Some((batch, state))),
                                    Ok(None) => {}
                                    Err(error) => {
                                        return Err(TaskStreamError::External(Arc::new(error)));
                                    }
                                }
                                match byte_stream.next().await {
                                    Some(Ok(chunk)) => {
                                        if !chunk.is_empty() {
                                            debug_assert!(state.pending.is_empty());
                                            state.saw_bytes = true;
                                            state.pending = Buffer::from(chunk);
                                        }
                                    }
                                    Some(Err(error)) => {
                                        return Err(TaskStreamError::External(Arc::new(error)));
                                    }
                                    None => {
                                        if !state.saw_bytes {
                                            return Err(TaskStreamError::External(Arc::new(
                                                DataFusionError::Execution(
                                                    "empty storage shuffle file".to_string(),
                                                ),
                                            )));
                                        }
                                        state
                                            .decoder
                                            .finish()
                                            .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                                        if state.decoder.schema().is_none() {
                                            return Err(TaskStreamError::External(Arc::new(
                                                DataFusionError::Execution(
                                                    "storage shuffle file missing Arrow IPC schema"
                                                        .to_string(),
                                                ),
                                            )));
                                        }
                                        state.byte_stream = None;
                                        state.pending = Buffer::from(&[][..]);
                                        state.saw_bytes = false;
                                    }
                                }
                                continue;
                            }
                            let Some(location) = state.locations.next() else {
                                return Ok(None);
                            };
                            let get_result = state
                                .store
                                .get(&location)
                                .await
                                .map_err(|e| TaskStreamError::External(Arc::new(e)))?;
                            state.byte_stream = Some(into_chunked_byte_stream(get_result));
                            state.decoder = StreamDecoder::new();
                            state.pending = Buffer::from(&[][..]);
                            state.saw_bytes = false;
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

fn into_chunked_byte_stream(result: GetResult) -> BoxStream<'static, object_store::Result<Bytes>> {
    match result.payload {
        GetResultPayload::Stream(stream) => stream,
        GetResultPayload::File(file, path) => {
            let remaining = (result.range.end.saturating_sub(result.range.start)) as usize;
            Box::pin(futures::stream::try_unfold(
                (file, path, remaining),
                |(mut file, path, remaining)| async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let to_read = remaining.min(LOCAL_FILE_READ_CHUNK_SIZE);
                    let (file, path, read_result) = tokio::task::spawn_blocking(move || {
                        let mut buf = vec![0u8; to_read];
                        let res = loop {
                            match file.read(&mut buf) {
                                Ok(n) => {
                                    buf.truncate(n);
                                    if n < to_read {
                                        buf.shrink_to_fit();
                                    }
                                    break Ok(buf);
                                }
                                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                                Err(err) => break Err(err),
                            }
                        };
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
                    if buf.is_empty() {
                        Ok(None)
                    } else {
                        let next_remaining = remaining.saturating_sub(buf.len());
                        Ok(Some((Bytes::from(buf), (file, path, next_remaining))))
                    }
                },
            ))
        }
    }
}

struct StorageReadState {
    store: Arc<dyn ObjectStore>,
    locations: std::vec::IntoIter<Path>,
    byte_stream: Option<BoxStream<'static, object_store::Result<Bytes>>>,
    decoder: StreamDecoder,
    pending: Buffer,
    saw_bytes: bool,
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
    written_file_bytes: usize,
    uploaded_parts: usize,
    file_index: usize,
    has_batches: bool,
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

    #[cfg(test)]
    fn with_chunk_size(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
        chunk_size: usize,
    ) -> Self {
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
            written_file_bytes: 0,
            uploaded_parts: 0,
            file_index: 0,
            has_batches: false,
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
            .map_err(|e| DataFusionError::External(Box::new(e)))
    }

    fn clear_buffer(&mut self) {
        self.writer = None;
        self.has_batches = false;
        self.written_file_bytes = 0;
        self.uploaded_parts = 0;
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
        self.clear_buffer();
    }

    async fn fail_and_reset(&mut self) {
        self.failed = true;
        self.reset_file_state().await;
    }

    async fn ensure_multipart_upload(&mut self) -> Result<()> {
        if self.upload.is_none() {
            let path = self.current_file_path();
            match self.store.put_multipart(&path).await {
                Ok(upload) => self.upload = Some(upload),
                Err(error) => {
                    self.fail_and_reset().await;
                    return Err(DataFusionError::External(Box::new(error)));
                }
            }
        }
        Ok(())
    }

    async fn flush_multipart_chunks(&mut self) -> Result<()> {
        let mut bytes = {
            let Some(writer) = self.writer.as_mut() else {
                return Ok(());
            };
            let buf = writer.get_mut();
            if buf.len() < self.chunk_size {
                return Ok(());
            }
            Bytes::from(std::mem::take(buf))
        };
        // Poison the sink before awaiting so cancelling mid-upload cannot silently drop
        // bytes and let a later `commit()` succeed.
        self.failed = true;
        while bytes.len() >= self.chunk_size {
            let part = bytes.split_to(self.chunk_size);
            let part_len = part.len();
            self.ensure_multipart_upload().await?;
            if let Some(upload) = self.upload.as_mut()
                && let Err(error) = upload.put_part(PutPayload::from(part)).await
            {
                self.fail_and_reset().await;
                return Err(DataFusionError::External(Box::new(error)));
            }
            self.written_file_bytes = self.written_file_bytes.saturating_add(part_len);
            self.uploaded_parts = self.uploaded_parts.saturating_add(1);
        }
        if !bytes.is_empty()
            && let Some(writer) = self.writer.as_mut()
        {
            writer.get_mut().extend_from_slice(&bytes);
        }
        self.failed = false;
        Ok(())
    }

    async fn flush_file(&mut self) -> Result<()> {
        if !self.has_batches {
            self.reset_file_state().await;
            return Ok(());
        }
        // Poison the sink before taking `writer` or awaiting I/O so cancellation leaves the
        // sink failed (preventing a silent `Ok(())` on a subsequent `commit()`), while keeping
        // `self.upload` in place until `complete()` succeeds so `Drop` can still abort it.
        self.failed = true;
        let Some(mut writer) = self.writer.take() else {
            self.fail_and_reset().await;
            return Err(DataFusionError::Internal(
                "storage shuffle writer is not present".to_string(),
            ));
        };
        self.has_batches = false;
        if let Err(error) = writer.finish() {
            self.fail_and_reset().await;
            return Err(DataFusionError::External(Box::new(error)));
        }
        let mut bytes = match writer.into_inner() {
            Ok(bytes) => Bytes::from(bytes),
            Err(error) => {
                self.fail_and_reset().await;
                return Err(DataFusionError::External(Box::new(error)));
            }
        };

        // Promote to multipart if an upload is already active or the finalized buffer exceeds
        // `chunk_size`, keeping every non-final part strictly equal to `chunk_size`.
        if self.upload.is_none() && bytes.len() > self.chunk_size {
            self.ensure_multipart_upload().await?;
        }

        if self.upload.is_some() {
            let remaining_parts = bytes.len().div_ceil(self.chunk_size);
            if self.uploaded_parts.saturating_add(remaining_parts) > self.max_multipart_parts {
                self.fail_and_reset().await;
                return Err(DataFusionError::Execution(format!(
                    "storage shuffle file exceeds maximum multipart part limit ({})",
                    self.max_multipart_parts
                )));
            }
        }

        let result = if let Some(upload) = self.upload.as_mut() {
            let mut upload_res = Ok(());
            while bytes.len() > self.chunk_size {
                let part = bytes.split_to(self.chunk_size);
                if let Err(err) = upload.put_part(PutPayload::from(part)).await {
                    upload_res = Err(DataFusionError::External(Box::new(err)));
                    break;
                }
                self.uploaded_parts = self.uploaded_parts.saturating_add(1);
            }
            if upload_res.is_ok() && !bytes.is_empty() {
                upload_res = upload
                    .put_part(PutPayload::from(bytes))
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)));
                if upload_res.is_ok() {
                    self.uploaded_parts = self.uploaded_parts.saturating_add(1);
                }
            }
            match upload_res {
                Ok(()) => upload
                    .complete()
                    .await
                    .map(|_| ())
                    .map_err(|e| DataFusionError::External(Box::new(e))),
                Err(err) => Err(err),
            }
        } else {
            let path = self.current_file_path();
            self.store
                .put(&path, PutPayload::from(bytes))
                .await
                .map(|_| ())
                .map_err(|e| DataFusionError::External(Box::new(e)))
        };

        match result {
            Ok(()) => {
                self.upload = None;
                self.written_file_bytes = 0;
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
        if self.has_batches
            && let Some(writer) = self.writer.as_ref()
        {
            // Estimate whether appending this batch could reach `max_multipart_parts`
            // (accounting for per-column IPC framing + 8-byte EOS) and rotate proactively
            // before writing if so. Note: `get_array_memory_size()` may overestimate for
            // sliced batches, which only triggers an earlier safe rotation.
            let framing_slack = 1024usize.saturating_add(batch.num_columns().saturating_mul(64));
            let est_bytes = writer
                .get_ref()
                .len()
                .saturating_add(batch.get_array_memory_size())
                .saturating_add(framing_slack)
                .saturating_add(ARROW_IPC_EOS_BYTES);
            let est_parts = self
                .uploaded_parts
                .saturating_add(est_bytes.div_ceil(self.chunk_size));
            if est_parts >= self.max_multipart_parts {
                self.flush_file().await?;
            }
        }
        if self.writer.is_none() {
            match self.new_writer() {
                Ok(writer) => self.writer = Some(writer),
                Err(err) => {
                    self.fail_and_reset().await;
                    return Err(err);
                }
            }
        }
        let buffer_len = {
            let writer = self.writer.as_mut().ok_or_else(|| {
                DataFusionError::Internal("storage shuffle writer is not present".to_string())
            })?;
            if let Err(error) = writer.write(&batch) {
                self.fail_and_reset().await;
                return Err(DataFusionError::External(Box::new(error)));
            }
            self.has_batches = true;
            writer.get_ref().len()
        };
        let total_file_bytes = self.written_file_bytes.saturating_add(buffer_len);
        // Reserve room for the trailing partial chunk plus the 8-byte Arrow IPC EOS marker
        // so finalizing this file never exceeds `max_multipart_parts`.
        let projected_final_parts = self.uploaded_parts.saturating_add(
            buffer_len
                .saturating_add(ARROW_IPC_EOS_BYTES)
                .div_ceil(self.chunk_size),
        );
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

    fn test_context(store: Arc<dyn ObjectStore>) -> TaskContext {
        let runtime = RuntimeEnvBuilder::new().build_arc().unwrap();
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

    #[derive(Debug)]
    struct CountingUpload {
        inner: Box<dyn MultipartUpload>,
        part_calls: Arc<AtomicUsize>,
        abort_calls: Arc<AtomicUsize>,
        upload_index: usize,
        part_sizes: Arc<Mutex<Vec<Vec<usize>>>>,
        fail_put_part_on_call: Arc<AtomicUsize>,
        stall_put_part_on_call: Arc<AtomicUsize>,
        stall_abort_on_call: Arc<AtomicUsize>,
        fail_complete: Arc<AtomicBool>,
    }

    #[tonic::async_trait]
    impl MultipartUpload for CountingUpload {
        fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
            let call = self.part_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let len = data.content_length();
            self.part_sizes.lock().unwrap()[self.upload_index].push(len);
            let stall_on = self.stall_put_part_on_call.load(Ordering::SeqCst);
            if stall_on != 0 && call == stall_on {
                return Box::pin(std::future::pending());
            }
            let fail_on = self.fail_put_part_on_call.load(Ordering::SeqCst);
            if fail_on != 0 && call == fail_on {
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
            if self.fail_complete.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "ChunkedObjectStore",
                    source: "injected complete failure".into(),
                });
            }
            self.inner.complete().await
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            let call = self.abort_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let stall_on = self.stall_abort_on_call.load(Ordering::SeqCst);
            if stall_on != 0 && call == stall_on {
                std::future::pending::<()>().await;
            }
            self.inner.abort().await
        }
    }

    #[derive(Debug)]
    struct ChunkedObjectStore {
        inner: Arc<InMemory>,
        read_chunk_bytes: usize,
        multipart_calls: AtomicUsize,
        put_calls: AtomicUsize,
        part_calls: Arc<AtomicUsize>,
        abort_calls: Arc<AtomicUsize>,
        part_sizes: Arc<Mutex<Vec<Vec<usize>>>>,
        fail_put_part_on_call: Arc<AtomicUsize>,
        stall_put_part_on_call: Arc<AtomicUsize>,
        stall_abort_on_call: Arc<AtomicUsize>,
        fail_complete: Arc<AtomicBool>,
    }

    impl ChunkedObjectStore {
        fn new(read_chunk_bytes: usize) -> Self {
            Self {
                inner: Arc::new(InMemory::new()),
                read_chunk_bytes,
                multipart_calls: AtomicUsize::new(0),
                put_calls: AtomicUsize::new(0),
                part_calls: Arc::new(AtomicUsize::new(0)),
                abort_calls: Arc::new(AtomicUsize::new(0)),
                part_sizes: Arc::new(Mutex::new(Vec::new())),
                fail_put_part_on_call: Arc::new(AtomicUsize::new(0)),
                stall_put_part_on_call: Arc::new(AtomicUsize::new(0)),
                stall_abort_on_call: Arc::new(AtomicUsize::new(0)),
                fail_complete: Arc::new(AtomicBool::new(false)),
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
            self.put_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.multipart_calls.fetch_add(1, Ordering::SeqCst);
            let inner = self.inner.put_multipart_opts(location, opts).await?;
            let upload_index = {
                let mut sizes = self.part_sizes.lock().unwrap();
                let idx = sizes.len();
                sizes.push(Vec::new());
                idx
            };
            Ok(Box::new(CountingUpload {
                inner,
                part_calls: Arc::clone(&self.part_calls),
                abort_calls: Arc::clone(&self.abort_calls),
                upload_index,
                part_sizes: Arc::clone(&self.part_sizes),
                fail_put_part_on_call: Arc::clone(&self.fail_put_part_on_call),
                stall_put_part_on_call: Arc::clone(&self.stall_put_part_on_call),
                stall_abort_on_call: Arc::clone(&self.stall_abort_on_call),
                fail_complete: Arc::clone(&self.fail_complete),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let res = self.inner.get_opts(location, options).await?;
            let meta = res.meta.clone();
            let range = res.range.clone();
            let attributes = res.attributes.clone();
            let extensions = res.extensions.clone();
            let full = res.bytes().await?;
            let step = self.read_chunk_bytes.max(1);
            let chunks: Vec<object_store::Result<Bytes>> = (0..full.len())
                .step_by(step)
                .map(|start| Ok(full.slice(start..(start + step).min(full.len()))))
                .collect();
            Ok(object_store::GetResult {
                payload: object_store::GetResultPayload::Stream(Box::pin(futures::stream::iter(
                    chunks,
                ))),
                meta,
                range,
                attributes,
                extensions,
            })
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
            let manager = StorageStreamManager::new(
                Some("memory:///shuffle".to_string()),
                "session-1".to_string(),
                1024 * 1024,
                compression,
            );
            let key = test_key(0);
            let schema = test_schema();
            let expected = vec![
                test_batch((0..128).collect()),
                test_batch((128..256).collect()),
            ];

            let mut sink = manager
                .create_stream(key.clone(), Arc::clone(&schema), &context)
                .unwrap();
            for batch in &expected {
                sink.write(batch.clone()).await.unwrap();
            }
            sink.commit().await.unwrap();
            assert_eq!(store.put_calls.load(Ordering::SeqCst), 1);
            assert_eq!(store.multipart_calls.load(Ordering::SeqCst), 0);

            let actual = manager
                .fetch_stream(key, schema, &context)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[tokio::test]
    async fn multipart_streaming_write_and_chunked_streaming_read() {
        let store = Arc::new(ChunkedObjectStore::new(17));
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let schema = test_schema();
        let key = test_key(1);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            64 * 1024,
            ShuffleCompression::Lz4,
        );
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let options = ShuffleCompression::Lz4.ipc_write_options().unwrap();
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            Arc::clone(&schema),
            options,
            64 * 1024,
            512,
        ));
        let expected: Vec<RecordBatch> = (0..6)
            .map(|i| test_batch(((i * 200)..((i + 1) * 200)).collect()))
            .collect();
        for batch in &expected {
            sink.write(batch.clone()).await.unwrap();
        }
        sink.commit().await.unwrap();
        assert_eq!(store.multipart_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.put_calls.load(Ordering::SeqCst), 0);
        assert!(store.part_calls.load(Ordering::SeqCst) >= 2);

        // Verify every non-final part is strictly equal to chunk_size (512) and the final
        // part is <= chunk_size (required by S3-compatible stores such as Cloudflare R2).
        let sizes = store.part_sizes.lock().unwrap().clone();
        assert_eq!(sizes.len(), 1);
        let parts = &sizes[0];
        assert!(parts.len() >= 2);
        for &size in &parts[..parts.len() - 1] {
            assert_eq!(size, 512);
        }
        assert!((1..=512).contains(parts.last().unwrap()));

        let actual = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn multipart_rotates_multiple_files_and_streams_all_back() {
        let store = Arc::new(ChunkedObjectStore::new(23));
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let schema = test_schema();
        let key = test_key(10);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            2048,
            ShuffleCompression::None,
        );
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            Arc::clone(&schema),
            options,
            2048,
            512,
        ));
        let expected: Vec<RecordBatch> = (0..10)
            .map(|i| test_batch(((i * 300)..((i + 1) * 300)).collect()))
            .collect();
        for batch in &expected {
            sink.write(batch.clone()).await.unwrap();
        }
        sink.commit().await.unwrap();

        let multipart_count = store.multipart_calls.load(Ordering::SeqCst);
        assert!(
            multipart_count >= 2,
            "expected file rotation across >= 2 multipart files"
        );
        let sizes = store.part_sizes.lock().unwrap().clone();
        for parts in &sizes {
            assert!(!parts.is_empty());
            for &size in &parts[..parts.len() - 1] {
                assert_eq!(size, 512);
            }
            assert!((1..=512).contains(parts.last().unwrap()));
        }

        let actual = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn put_part_failure_aborts_upload_and_fails_subsequent_commit() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        store.fail_put_part_on_call.store(2, Ordering::SeqCst);
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-11");
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            64 * 1024,
            512,
        ));

        let err = sink
            .write(test_batch((0..500).collect()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected put_part failure"));
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);

        // A failed sink must refuse both further writes and commit() rather than silently succeeding.
        assert!(sink.write(test_batch(vec![1])).await.is_err());
        assert!(sink.commit().await.is_err());
    }

    #[tokio::test]
    async fn complete_failure_aborts_upload_and_fails_subsequent_commit() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        store.fail_complete.store(true, Ordering::SeqCst);
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-12");
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            1024,
            512,
        ));

        let err = sink
            .write(test_batch((0..400).collect()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected complete failure"));
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);
        assert!(sink.commit().await.is_err());
    }

    #[tokio::test]
    async fn abort_and_drop_clean_up_in_flight_multipart_upload() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-2");

        // 1. Explicit abort() invokes upload.abort().
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix.clone(),
            Arc::clone(&schema),
            options.clone(),
            64 * 1024,
            256,
        ));
        sink.write(test_batch((0..200).collect())).await.unwrap();
        assert!(sink.upload.is_some());
        sink.abort().await.unwrap();
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);

        // 2. Dropping a sink with an in-flight multipart upload spawns upload.abort().
        let mut drop_sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            64 * 1024,
            256,
        ));
        drop_sink
            .write(test_batch((0..200).collect()))
            .await
            .unwrap();
        assert!(drop_sink.upload.is_some());
        drop(drop_sink);
        for _ in 0..200 {
            if store.abort_calls.load(Ordering::SeqCst) == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn empty_shuffle_file_returns_error() {
        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(4);
        let schema = test_schema();
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from(Vec::<u8>::new()))
            .await
            .unwrap();

        let err = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("empty storage shuffle file"));
    }

    #[tokio::test]
    async fn eos_only_ipc_stream_without_schema_returns_error() {
        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(15);
        let schema = test_schema();
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        // Arrow IPC stream EOS continuation marker with no schema message preceding it.
        let eos_only = vec![0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00];
        store
            .put(&file_path, PutPayload::from(eos_only))
            .await
            .unwrap();

        let err = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("missing Arrow IPC schema"));
    }

    #[tokio::test]
    async fn cancelled_abort_preserves_upload_for_drop_cleanup() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        store.stall_abort_on_call.store(1, Ordering::SeqCst);
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-16");
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            64 * 1024,
            256,
        ));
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
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);
        assert!(sink.upload.is_some());

        drop(sink);
        for _ in 0..200 {
            if store.abort_calls.load(Ordering::SeqCst) == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn multipart_rotates_before_exceeding_max_parts_budget() {
        let store = Arc::new(ChunkedObjectStore::new(31));
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let schema = test_schema();
        let key = test_key(17);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let max_parts = 4;
        // `max_file_size` is huge (1 MiB), so rotation must be driven purely by `max_parts = 4`.
        let mut sink = Box::new(StorageStreamSink::with_limits(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            Arc::clone(&schema),
            options,
            1024 * 1024,
            512,
            max_parts,
        ));
        let expected: Vec<RecordBatch> = (0..12)
            .map(|i| test_batch(((i * 100)..((i + 1) * 100)).collect()))
            .collect();
        for batch in &expected {
            sink.write(batch.clone()).await.unwrap();
        }
        sink.commit().await.unwrap();

        let sizes = store.part_sizes.lock().unwrap().clone();
        assert!(
            sizes.len() >= 2,
            "expected rotation into >= 2 files when capped at {max_parts} parts"
        );
        for parts in &sizes {
            assert!(!parts.is_empty());
            assert!(
                parts.len() <= max_parts,
                "upload used {} parts, exceeding limit {max_parts}",
                parts.len()
            );
            for &size in &parts[..parts.len() - 1] {
                assert_eq!(size, 512);
            }
            assert!((1..=512).contains(parts.last().unwrap()));
        }

        let actual = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn single_batch_exceeding_max_parts_fails_aborts_and_poisons_sink() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-18");
        let mut sink = Box::new(StorageStreamSink::with_limits(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            64 * 1024,
            64,
            2,
        ));

        let err = sink
            .write(test_batch((0..256).collect()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("maximum multipart part limit"));
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);

        let next_err = sink.write(test_batch(vec![1])).await.unwrap_err();
        assert!(next_err.to_string().contains("failed state"));
        assert!(sink.commit().await.is_err());
    }

    #[tokio::test]
    async fn cancelled_flush_poisons_sink_and_aborts_upload_on_drop() {
        let store = Arc::new(ChunkedObjectStore::new(64));
        store.stall_put_part_on_call.store(2, Ordering::SeqCst);
        let schema = test_schema();
        let options = ShuffleCompression::None.ipc_write_options().unwrap();
        let prefix = Path::from("shuffle/session-1/job-1/stage-2/partition-3/attempt-4/channel-13");
        let mut sink = Box::new(StorageStreamSink::with_chunk_size(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            prefix,
            schema,
            options,
            1024,
            512,
        ));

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
        for _ in 0..200 {
            if store.abort_calls.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(store.abort_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn local_filesystem_streaming_read_round_trip() {
        let dir =
            std::env::temp_dir().join(format!("sail-storage-shuffle-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(object_store::local::LocalFileSystem::new());
        let runtime = RuntimeEnvBuilder::new().build_arc().unwrap();
        let url = Url::from_directory_path(&dir).unwrap();
        runtime.register_object_store(&url, store);
        let context = TaskContext::new(
            None,
            "session-1".to_string(),
            SessionConfig::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            runtime,
        );
        let manager = StorageStreamManager::new(
            Some(url.to_string()),
            "session-1".to_string(),
            4 * 1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(14);
        let schema = test_schema();
        // ~1.6 MiB of uncompressed i32 data spans >1 LOCAL_FILE_READ_CHUNK_SIZE (1 MiB) block.
        let expected = vec![
            test_batch((0..200_000).collect()),
            test_batch((200_000..400_000).collect()),
        ];

        let mut sink = manager
            .create_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap();
        for batch in &expected {
            sink.write(batch.clone()).await.unwrap();
        }
        sink.commit().await.unwrap();

        let actual = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn truncated_ipc_stream_returns_error() {
        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store) as Arc<dyn ObjectStore>);
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(3);
        let schema = test_schema();
        let batch = test_batch((0..128).collect());
        let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        let full = writer.into_inner().unwrap();
        let truncated = full[..full.len() / 2].to_vec();

        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from(truncated))
            .await
            .unwrap();

        let err = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());
    }
}
