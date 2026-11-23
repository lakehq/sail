// SPDX-License-Identifier: Apache-2.0

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::parquet::arrow::AsyncArrowWriter;
use datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions;
use datafusion::parquet::errors as parquet;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion_common::{Result, not_impl_err};
use futures::FutureExt;
use object_store::path::Path;

use crate::formats::parquet::writer::encoder::ColumnEncoder;
use crate::formats::parquet::writer::list_view::{contains_list_view, with_ordered_list_views};
use crate::formats::parquet::writer::resources::EncodeResources;
use crate::listing::commit::panic_message;
use crate::listing::staging::{StagedFile, StagedUpload};

/// The maximum number of concurrent part uploads for one file.
/// Many files can be written at the same time, so this is lower than
/// the default of the object store writer.
pub(super) const MAX_UPLOAD_CONCURRENCY: usize = 4;

/// A Parquet file that is being written to an object store.
///
/// The file is not visible in the object store when [`Self::close`] succeeds.
/// It becomes visible when the staged file that is returned is published.
/// Dropping the writer before that abandons the upload.
pub struct ParquetFileWriter {
    inner: FileEncoder,
    /// The size of the data that is handed to the upload and not stored.
    uploading: Arc<AtomicUsize>,
    location: Path,
    rows: u64,
    resources: Arc<EncodeResources>,
}

enum FileEncoder {
    /// Encodes the file with content-defined chunking.
    Arrow {
        writer: Box<AsyncArrowWriter<StagedUpload>>,
        /// Whether a column is a list view or has a list view at any depth.
        has_list_views: bool,
    },
    /// Encodes the columns of the file in jobs.
    Columns(Box<ColumnEncoder>),
}

/// Runs the Arrow writer for a file that is encoded with content-defined
/// chunking, and returns a panic of the Arrow writer as an error.
///
/// The Arrow writer of the `parquet` crate in version 59.2.0 panics for some
/// rows of a boolean column with the writer version 2.0, when a chunk ends
/// where a data page ends (https://github.com/apache/arrow-rs/issues/10929,
/// fixed in version 60.2.0). The rows that it panics for are not known before
/// they are encoded, and the file is not written in either case, so the write
/// is reported as not supported. The writer must not be used after the error.
async fn chunked<T>(work: impl Future<Output = parquet::Result<T>>) -> Result<T> {
    match AssertUnwindSafe(work).catch_unwind().await {
        Ok(result) => Ok(result?),
        Err(panic) => not_impl_err!(
            "Parquet write with content-defined chunking does not support this data \
            with these options: the Arrow writer has failed with: {}",
            panic_message(panic.as_ref())
        ),
    }
}

impl ParquetFileWriter {
    /// Creates the writer of the file at the location, with the upload
    /// that was started for it. The encoded data is handed to the upload
    /// in pieces of at most `buffer_size` bytes.
    pub fn try_new(
        writer: StagedUpload,
        location: Path,
        schema: SchemaRef,
        props: WriterProperties,
        skip_arrow_metadata: bool,
        buffer_size: usize,
        resources: Arc<EncodeResources>,
    ) -> Result<Self> {
        let uploading = writer.buffered();
        // Content-defined chunking keeps state across the row groups of a column,
        // which is only available in the Arrow writer.
        let inner = if props.content_defined_chunking().is_none() {
            FileEncoder::Columns(Box::new(ColumnEncoder::try_new(
                writer,
                buffer_size,
                schema,
                props,
                skip_arrow_metadata,
                Arc::clone(&resources),
            )?))
        } else {
            let options = ArrowWriterOptions::new()
                .with_properties(props)
                .with_skip_arrow_metadata(skip_arrow_metadata);
            let has_list_views = schema
                .fields()
                .iter()
                .any(|field| contains_list_view(field.data_type()));
            let writer = AsyncArrowWriter::try_new_with_options(writer, schema, options)?;
            FileEncoder::Arrow {
                writer: Box::new(writer),
                has_list_views,
            }
        };
        Ok(Self {
            inner,
            uploading,
            location,
            rows: 0,
            resources,
        })
    }

    /// Writes a batch to the file.
    /// Returns whether a row group received its last row during the call.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<bool> {
        let flushed = match &mut self.inner {
            FileEncoder::Arrow {
                writer,
                has_list_views,
            } => {
                let _timer = self.resources.elapsed_compute().timer();
                let row_groups = writer.flushed_row_groups().len();
                if *has_list_views {
                    let batch = with_ordered_list_views(batch)?;
                    chunked(writer.write(&batch)).await?;
                } else {
                    chunked(writer.write(batch)).await?;
                }
                writer.flushed_row_groups().len() > row_groups
            }
            FileEncoder::Columns(writer) => {
                let row_groups = writer.row_groups();
                writer.write_batch(batch).await?;
                writer.row_groups() > row_groups
            }
        };
        self.rows += batch.num_rows() as u64;
        Ok(flushed)
    }

    /// The number of rows written to the file so far.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Returns whether the file is expected to have at least the given size in bytes
    /// with the rows written to it so far.
    ///
    /// The rows that are not in a row group of the file are expected to have
    /// the same size for each row as the row groups that are in the file,
    /// so the result depends on how many row groups have been encoded when
    /// this is called. The size is not known before the file has a row group.
    /// This waits for the first row group once the rows that the file has
    /// received have the given size before they are encoded.
    pub async fn reaches_size(&mut self, size: u64) -> Result<bool> {
        let (bytes, rows) = match &mut self.inner {
            FileEncoder::Arrow { writer, .. } => (
                writer.bytes_written(),
                writer
                    .flushed_row_groups()
                    .iter()
                    .map(|x| x.num_rows())
                    .sum::<i64>(),
            ),
            FileEncoder::Columns(writer) => {
                if writer.input_bytes() >= size {
                    writer.wait_for_row_group().await?;
                }
                writer.written()
            }
        };
        let Some(rows) = u64::try_from(rows).ok().filter(|rows| *rows > 0) else {
            return Ok(false);
        };
        let expected = bytes as u128 * self.rows as u128 / rows as u128;
        Ok(expected >= size as u128)
    }

    /// The number of row groups that have rows and are not in the file.
    #[cfg(test)]
    pub fn row_groups_in_flight(&self) -> usize {
        match &self.inner {
            FileEncoder::Arrow { writer, .. } => usize::from(writer.in_progress_rows() > 0),
            FileEncoder::Columns(writer) => writer.row_groups_in_flight(),
        }
    }

    /// The memory of the file that is not in the memory pool.
    ///
    /// For a file that is encoded with content-defined chunking, this is
    /// the memory of the data that the object store has not stored.
    /// Otherwise it is the memory of the column writers, since the file
    /// counts the rest in the memory pool itself: the rows that are not
    /// encoded and the row groups that are encoded and not in the file,
    /// which are taken from the encode budget, and the encoded data that
    /// the object store has not stored.
    pub fn memory_size(&self) -> usize {
        match &self.inner {
            FileEncoder::Arrow { writer, .. } => {
                writer.memory_size() + self.uploading.load(Ordering::Relaxed)
            }
            FileEncoder::Columns(writer) => writer.memory_size(),
        }
    }

    /// Encodes the rows that the file has received and adds them to the file
    /// as row groups, so that the file keeps no rows and no row group in memory.
    /// The rows that the file receives after that are in another row group.
    pub async fn flush(&mut self) -> Result<()> {
        match &mut self.inner {
            FileEncoder::Arrow { writer, .. } => {
                let _timer = self.resources.elapsed_compute().timer();
                chunked(writer.flush()).await
            }
            FileEncoder::Columns(writer) => Ok(writer.flush().await?),
        }
    }

    /// Writes the remaining data and the footer, and uploads what remains.
    pub async fn close(self) -> Result<StagedFile> {
        let (size, publish) = match self.inner {
            FileEncoder::Arrow { mut writer, .. } => {
                let _timer = self.resources.elapsed_compute().timer();
                chunked(writer.finish()).await?;
                let size = writer.bytes_written();
                (size, writer.into_inner().finish().await?)
            }
            FileEncoder::Columns(mut writer) => writer.finish().await?,
        };
        Ok(StagedFile {
            location: self.location,
            size: size as u64,
            num_rows: self.rows,
            publish,
        })
    }
}
