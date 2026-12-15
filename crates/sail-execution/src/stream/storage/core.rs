// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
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

const STORAGE_FRAME_MAGIC: &[u8; 8] = b"SAILSHF1";
const STORAGE_FRAME_HEADER_LEN: usize = STORAGE_FRAME_MAGIC.len() + std::mem::size_of::<u32>();
/// Standard Arrow IPC continuation marker emitted at the start of every `StreamWriter` stream.
const ARROW_IPC_CONTINUATION_MARKER: &[u8; 4] = &[0xFF; 4];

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
        )?))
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
                            let payload = decode_storage_frame(bytes, &location)?;
                            let reader = StreamReader::try_new(Cursor::new(payload), None)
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
}

impl StorageStreamSink {
    fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        schema: SchemaRef,
        options: IpcWriteOptions,
        max_file_size: usize,
    ) -> Result<Self> {
        let mut sink = Self {
            store,
            prefix,
            schema,
            options,
            max_file_size,
            writer: None,
            file_index: 0,
            has_batches: false,
        };
        sink.writer = Some(sink.new_writer()?);
        Ok(sink)
    }

    fn new_writer(&self) -> Result<StreamWriter<Vec<u8>>> {
        let buffer = vec![0u8; STORAGE_FRAME_HEADER_LEN];
        StreamWriter::try_new_with_options(buffer, self.schema.as_ref(), self.options.clone())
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
        let mut bytes = writer
            .into_inner()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        finalize_storage_frame(&mut bytes)?;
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

fn finalize_storage_frame(bytes: &mut [u8]) -> Result<()> {
    if bytes.len() < STORAGE_FRAME_HEADER_LEN {
        return Err(DataFusionError::Internal(format!(
            "storage shuffle frame buffer too small: {} bytes",
            bytes.len()
        )));
    }
    let checksum = crc32fast::hash(&bytes[STORAGE_FRAME_HEADER_LEN..]);
    bytes[..STORAGE_FRAME_MAGIC.len()].copy_from_slice(STORAGE_FRAME_MAGIC);
    bytes[STORAGE_FRAME_MAGIC.len()..STORAGE_FRAME_HEADER_LEN]
        .copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

fn invalid_storage_frame_error(message: String) -> TaskStreamError {
    TaskStreamError::External(Arc::new(DataFusionError::IoError(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))))
}

fn decode_storage_frame(
    bytes: Bytes,
    location: &Path,
) -> std::result::Result<Bytes, TaskStreamError> {
    if !bytes.starts_with(STORAGE_FRAME_MAGIC) {
        if bytes.starts_with(ARROW_IPC_CONTINUATION_MARKER) {
            return Ok(bytes);
        }
        return Err(invalid_storage_frame_error(format!(
            "invalid storage shuffle frame header ({} bytes) for {location}",
            bytes.len()
        )));
    }
    if bytes.len() < STORAGE_FRAME_HEADER_LEN {
        return Err(invalid_storage_frame_error(format!(
            "truncated storage shuffle frame header ({} bytes) for {location}",
            bytes.len()
        )));
    }
    let checksum_bytes: [u8; 4] = bytes[STORAGE_FRAME_MAGIC.len()..STORAGE_FRAME_HEADER_LEN]
        .try_into()
        .map_err(|_| {
            invalid_storage_frame_error(format!(
                "truncated storage shuffle checksum header for {location}"
            ))
        })?;
    let expected = u32::from_le_bytes(checksum_bytes);
    let payload = bytes.slice(STORAGE_FRAME_HEADER_LEN..);
    let actual = crc32fast::hash(&payload);
    if actual != expected {
        return Err(invalid_storage_frame_error(format!(
            "storage shuffle checksum mismatch for {location}: expected {expected:08x}, actual {actual:08x}"
        )));
    }
    Ok(payload)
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

    fn test_context(store: Arc<object_store::memory::InMemory>) -> TaskContext {
        use std::collections::HashMap;

        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;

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

    #[tokio::test]
    async fn round_trip_with_checksum_uncompressed_and_compressed() {
        use object_store::memory::InMemory;

        for compression in [
            ShuffleCompression::None,
            ShuffleCompression::Lz4,
            ShuffleCompression::Zstd,
        ] {
            let store = Arc::new(InMemory::new());
            let context = test_context(Arc::clone(&store));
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

            // Stored object starts with the integrity frame magic header.
            let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
            let file_path = prefix.join("part-00000000000000000000.arrow");
            let stored = store.get(&file_path).await.unwrap().bytes().await.unwrap();
            assert!(stored.starts_with(STORAGE_FRAME_MAGIC));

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
    async fn corrupted_shuffle_file_triggers_checksum_mismatch() {
        use object_store::memory::InMemory;
        use sail_common_datafusion::error::CommonErrorCause;

        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store));
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(1);
        let schema = test_schema();

        let mut sink = manager
            .create_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap();
        sink.write(test_batch(vec![300, 301, 302, 303]))
            .await
            .unwrap();
        sink.commit().await.unwrap();

        // Flip a bit in a data value (300 -> 301) so Arrow IPC would otherwise decode silently.
        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        let mut bytes = store
            .get(&file_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let needle = 300i32.to_le_bytes();
        let payload = &bytes[STORAGE_FRAME_HEADER_LEN..];
        let offset = payload
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap();
        bytes[STORAGE_FRAME_HEADER_LEN + offset] ^= 0x01;
        store
            .put(&file_path, PutPayload::from(bytes))
            .await
            .unwrap();

        let error = manager
            .fetch_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("storage shuffle checksum mismatch"),
            "unexpected error: {error}"
        );
        let cause = CommonErrorCause::from(error);
        assert!(matches!(cause, CommonErrorCause::Io(_)));
        assert!(cause.is_retryable());

        // Flip a bit in the stored CRC32 checksum field [8..12].
        let mut checksum_corrupted = store
            .get(&file_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        checksum_corrupted[STORAGE_FRAME_MAGIC.len()] ^= 0x01;
        store
            .put(&file_path, PutPayload::from(checksum_corrupted))
            .await
            .unwrap();
        let error = manager
            .fetch_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(matches!(
            CommonErrorCause::from(error),
            CommonErrorCause::Io(_)
        ));

        // Truncate payload after a valid 12-byte header.
        let mut payload_truncated = store
            .get(&file_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        payload_truncated.truncate(STORAGE_FRAME_HEADER_LEN + 4);
        store
            .put(&file_path, PutPayload::from(payload_truncated))
            .await
            .unwrap();
        let error = manager
            .fetch_stream(key.clone(), Arc::clone(&schema), &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(matches!(
            CommonErrorCause::from(error),
            CommonErrorCause::Io(_)
        ));
    }

    #[tokio::test]
    async fn truncated_or_invalid_framed_header_triggers_io_error() {
        use object_store::memory::InMemory;
        use sail_common_datafusion::error::CommonErrorCause;

        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store));
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let schema = test_schema();

        for (idx, payload) in [
            (2, &b"SAILSHF1\x01\x02"[..]), // truncated framed header (10 bytes)
            (4, &b"RAILSHF1\x00\x00\x00\x00"[..]), // corrupted magic byte
            (5, &b"SAIL"[..]),             // < 8 bytes truncated file
            (6, &b""[..]),                 // 0-byte file
        ] {
            let key = test_key(idx);
            let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
            let file_path = prefix.join("part-00000000000000000000.arrow");
            store
                .put(&file_path, PutPayload::from_static(payload))
                .await
                .unwrap();

            let error = manager
                .fetch_stream(key, Arc::clone(&schema), &context)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap_err();
            let cause = CommonErrorCause::from(error);
            assert!(
                matches!(cause, CommonErrorCause::Io(_)),
                "expected Io error for case {idx}, got: {cause:?}"
            );
            assert!(cause.is_retryable());
        }
    }

    #[tokio::test]
    async fn legacy_unframed_ipc_file_is_readable() {
        use object_store::memory::InMemory;

        let store = Arc::new(InMemory::new());
        let context = test_context(Arc::clone(&store));
        let manager = StorageStreamManager::new(
            Some("memory:///shuffle".to_string()),
            "session-1".to_string(),
            1024 * 1024,
            ShuffleCompression::None,
        );
        let key = test_key(3);
        let schema = test_schema();
        let batch = test_batch(vec![10, 20, 30]);

        let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        let raw_ipc = writer.into_inner().unwrap();

        let (_, prefix) = manager.store_and_prefix(&key, &context).unwrap();
        let file_path = prefix.join("part-00000000000000000000.arrow");
        store
            .put(&file_path, PutPayload::from(raw_ipc))
            .await
            .unwrap();

        let actual = manager
            .fetch_stream(key, schema, &context)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(actual, vec![batch]);
    }
}
