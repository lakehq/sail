// SPDX-License-Identifier: Apache-2.0

use std::io::Write;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use datafusion_common::Result;
use datafusion_datasource::file_compression_type::FileCompressionType;
use object_store::path::Path;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::listing::staging::{StagedFile, StagedUpload};

/// Target chunk size flushed from the in-memory staging buffer into [`StagedUpload`].
pub(crate) const UPLOAD_CHUNK_BYTES: usize = 1024 * 1024;

/// Initial capacity for reusable per-file serialization scratch buffers.
pub(crate) const INITIAL_SCRATCH_BYTES: usize = 16 * 1024;

/// Clears `scratch`, releasing oversized peak allocations above [`UPLOAD_CHUNK_BYTES`].
pub(crate) fn clear_scratch(scratch: &mut Vec<u8>) {
    scratch.clear();
    if scratch.capacity() > UPLOAD_CHUNK_BYTES {
        *scratch = Vec::with_capacity(INITIAL_SCRATCH_BYTES);
    }
}

/// Shared byte buffer implementing both [`std::io::Write`] (for synchronous Arrow
/// format writers) and [`tokio::io::AsyncWrite`] (for async compression encoders).
#[derive(Clone, Default)]
pub(crate) struct SharedByteBuffer(Arc<Mutex<BytesMut>>);

impl SharedByteBuffer {
    fn lock(&self) -> MutexGuard<'_, BytesMut> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn capacity(&self) -> usize {
        self.lock().capacity()
    }

    pub(crate) fn extend(&self, data: &[u8]) {
        self.lock().extend_from_slice(data);
    }

    pub(crate) fn take_if_at_least(&self, min_bytes: usize) -> Option<Bytes> {
        let mut buf = self.lock();
        if buf.len() >= min_bytes {
            Some(buf.split().freeze())
        } else {
            None
        }
    }

    pub(crate) fn take_all(&self) -> Option<Bytes> {
        let mut buf = self.lock();
        let out = (!buf.is_empty()).then(|| buf.split().freeze());
        if buf.capacity() > UPLOAD_CHUNK_BYTES {
            *buf = BytesMut::new();
        }
        out
    }
}

impl Write for SharedByteBuffer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.extend(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl AsyncWrite for SharedByteBuffer {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.extend(data);
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Streaming byte sink writing optionally compressed chunks into a [`StagedUpload`].
pub(crate) struct ByteStreamSink {
    upload: StagedUpload,
    location: Path,
    buffered_upload: Arc<AtomicUsize>,
    staging_buf: SharedByteBuffer,
    compressor: Option<Box<dyn AsyncWrite + Send + Unpin>>,
}

impl ByteStreamSink {
    pub(crate) fn uncompressed(upload: StagedUpload, location: Path) -> Self {
        let buffered_upload = upload.buffered();
        Self {
            upload,
            location,
            buffered_upload,
            staging_buf: SharedByteBuffer::default(),
            compressor: None,
        }
    }

    pub(crate) fn try_new(
        upload: StagedUpload,
        location: Path,
        compression: FileCompressionType,
        compression_level: Option<u32>,
    ) -> Result<Self> {
        let mut sink = Self::uncompressed(upload, location);
        if compression.is_compressed() {
            sink.compressor = Some(
                compression
                    .convert_async_writer_with_level(sink.staging_buf.clone(), compression_level)?,
            );
        }
        Ok(sink)
    }

    pub(crate) fn staging_buf(&self) -> SharedByteBuffer {
        self.staging_buf.clone()
    }

    pub(crate) fn memory_size(&self) -> usize {
        self.buffered_upload.load(Ordering::Relaxed) + self.staging_buf.capacity()
    }

    pub(crate) fn reaches_size(&self, limit: u64) -> bool {
        self.upload.written() >= limit
    }

    pub(crate) async fn flush_chunk_if_ready(&mut self) -> Result<bool> {
        if let Some(chunk) = self.staging_buf.take_if_at_least(UPLOAD_CHUNK_BYTES) {
            self.upload.put(chunk).await?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Appends `data` (compressing if configured) and flushes chunks of at least
    /// [`UPLOAD_CHUNK_BYTES`] into [`StagedUpload`], returning `true` if any chunk was flushed.
    pub(crate) async fn write_bytes(&mut self, data: &[u8]) -> Result<bool> {
        if data.is_empty() {
            return Ok(false);
        }
        if let Some(compressor) = &mut self.compressor {
            compressor.write_all(data).await?;
        } else {
            self.staging_buf.extend(data);
        }
        self.flush_chunk_if_ready().await
    }

    pub(crate) async fn flush(&mut self) -> Result<()> {
        if let Some(compressor) = &mut self.compressor {
            compressor.flush().await?;
        }
        if let Some(chunk) = self.staging_buf.take_all() {
            self.upload.put(chunk).await?;
        }
        Ok(())
    }

    pub(crate) async fn close(mut self, num_rows: u64) -> Result<StagedFile> {
        if let Some(mut compressor) = self.compressor.take() {
            compressor.shutdown().await?;
        }
        if let Some(chunk) = self.staging_buf.take_all() {
            self.upload.put(chunk).await?;
        }
        let size = self.upload.written();
        let publish = self.upload.finish().await?;
        Ok(StagedFile {
            location: self.location,
            size,
            num_rows,
            publish,
        })
    }
}
