// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, GenericListArray, GenericListViewArray, OffsetSizeTrait,
    RecordBatch, make_array,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, FieldRef, SchemaRef, UnionMode};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_writer::{ArrowRowGroupWriterFactory, compute_leaves};
use datafusion::parquet::errors::{ParquetError, Result};
use datafusion::parquet::file::properties::{DEFAULT_WRITE_BATCH_SIZE, WriterProperties};
use datafusion::parquet::file::writer::SerializedFileWriter;
use datafusion_datasource::write::SharedBuffer;
use sail_common_datafusion::data_type::contains_dictionary;
use sail_common_datafusion::error::panic_message;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;

use crate::formats::parquet::writer::resources::{ActiveFile, EncodeResources, Waiting};
use crate::formats::parquet::writer::zstd_store::{
    EncodedColumnChunk, LeafWriter, ZstdPageStoreFactory, configure_zstd_page_store,
};
use crate::listing::staging::{Publish, StagedUpload, upload_error};

/// The size of the encoded data of a file that is kept in memory
/// before the data is handed to the upload.
const UPLOAD_THRESHOLD: usize = 1024 * 1024;

/// CPU time budget before a column-encode or batch-coalesce task yields to the
/// Tokio worker so concurrent queries and network I/O on the shared runtime run promptly.
const TIME_SLICE: Duration = Duration::from_millis(2);

/// Default uncompressed byte limit on the largest column of a row group, matching
/// Spark's 128 MiB block size so single-column-heavy schemas overlap row groups
/// across threads without forcing tiny row groups on wide tables.
const COLUMN_CHUNK_BYTES: usize = 128 * 1024 * 1024;

/// Row count below which incoming batches are coalesced before slicing or queuing,
/// matching the [`DEFAULT_WRITE_BATCH_SIZE`] granularity of `ArrowColumnWriter`.
const SMALL_BATCH_ROWS: usize = DEFAULT_WRITE_BATCH_SIZE;

/// Two-level coalescing radix (`sqrt(SMALL_BATCH_ROWS)`), copying any small-batch
/// row at most twice while retaining fewer than `2 * SMALL_BATCH_COUNT` batches.
const SMALL_BATCH_COUNT: usize = 32;
const _: () = assert!(SMALL_BATCH_COUNT * SMALL_BATCH_COUNT == SMALL_BATCH_ROWS);

/// Encodes a Parquet file by slicing row groups into slabs and running one
/// job per top-level column per slab on the Tokio runtime, chaining column
/// writers across slabs and appending completed row groups in file order.
///
/// The writer task tracks [`Self::memory_size`] in its `MemoryPool` reservation
/// and drains queued jobs ([`Self::wait_for_jobs`]) or flushes open row groups
/// ([`Self::flush`]) under pool or process memory pressure. Small incoming
/// batches are coalesced beforehand so column writers receive full-sized arrays.
pub(super) struct ColumnEncoder {
    writer: SerializedFileWriter<SharedBuffer>,
    /// The encoded data that has not been handed to the upload.
    buffer: SharedBuffer,
    upload: StagedUpload,
    /// The size of the data that is handed to the upload and not stored.
    uploading: Arc<AtomicUsize>,
    /// The maximum size of the data that is handed to the upload at a time.
    upload_chunk_size: usize,
    schema: SchemaRef,
    /// The last rows of the row group that receives rows, when they have arrived
    /// in batches of few rows that are not combined yet.
    small: SmallBatches,
    /// The rows of the row group that receives rows which no job has received.
    pending: Slab,
    /// The row group that receives rows, once it has column writers.
    open: Option<RowGroup>,
    /// The row groups that have all their rows and are not in the file, in file order.
    sealed: VecDeque<RowGroup>,
    /// The size of the values that the jobs have received and not encoded.
    queued: Arc<AtomicUsize>,
    /// The number of row groups that have received column writers.
    started: usize,
    row_group_writer_factory: ArrowRowGroupWriterFactory,
    max_row_group_row_count: usize,
    /// The size of the rows that the jobs of a row group receive at a time.
    slab_bytes: usize,
    /// The largest size of the values of a row group before they are encoded.
    max_row_group_bytes: usize,
    /// The largest size of the values of a column of a row group before they
    /// are encoded.
    max_column_chunk_bytes: usize,
    /// The size of the values of each top-level column in the row group that
    /// receives rows, without the batches of few rows that are not combined.
    row_group_column_bytes: Vec<usize>,
    /// The size of the values of the row group that receives rows,
    /// without the batches of few rows that are not combined.
    row_group_bytes: usize,
    /// The number of leaf columns of each top-level column.
    leaf_counts: Vec<usize>,
    /// Shared page-store factory for leaf columns compressed via thread-local Zstandard.
    zstd_factory: Option<Arc<ZstdPageStoreFactory>>,
    /// Counts this file among active files while it holds an unflushed row group.
    active: Option<ActiveFile>,
    /// The size of the rows that the file has received,
    /// without the batches of few rows that are not combined.
    input_bytes: u64,
    resources: Arc<EncodeResources>,
    /// Tells the jobs to stop. This is set when the encoder is dropped.
    stop: Arc<AtomicBool>,
    /// The time since which the writer task has encoded or copied data
    /// without letting other tasks run.
    slice: TimeSlice,
}

/// The time for which a task has encoded or copied data without letting
/// the other tasks of the runtime run.
struct TimeSlice(Instant);

impl TimeSlice {
    fn start() -> Self {
        Self(Instant::now())
    }

    /// Lets the other tasks of the runtime run if the time slice has ended.
    async fn end(&mut self) {
        if self.0.elapsed() >= TIME_SLICE {
            tokio::task::yield_now().await;
            self.0 = Instant::now();
        }
    }
}

/// Batches of few rows that are combined before they are encoded.
#[derive(Default)]
struct SmallBatches {
    batches: Vec<RecordBatch>,
    /// The number of batches at the end that are as the file has received them.
    /// The batches before them are combined batches.
    received: usize,
    rows: usize,
    /// The size of the values of the batches. The file has less than
    /// [`SMALL_BATCH_ROWS`] rows in these batches, and they are counted with
    /// the memory of the file.
    bytes: usize,
    /// The size of the values of each top-level column across `batches`.
    column_bytes: Vec<usize>,
}

impl SmallBatches {
    fn column_byte(&self, index: usize) -> usize {
        self.column_bytes.get(index).copied().unwrap_or(0)
    }
}

/// Rows of a row group that are handed to the jobs together.
#[derive(Default)]
struct Slab {
    batches: Vec<RecordBatch>,
    rows: usize,
    /// The size of the values of each top-level column.
    column_bytes: Vec<usize>,
}

impl Slab {
    fn bytes(&self) -> usize {
        self.column_bytes.iter().sum()
    }
}

/// A row group that has column writers.
struct RowGroup {
    /// The state of each top-level column.
    columns: Vec<ColumnState>,
    /// The memory of the column writers of each top-level column, as of
    /// the last slab that the column has encoded, or the size of the encoded
    /// column once the column is completed.
    memory: Arc<[AtomicUsize]>,
    /// The number of rows that the columns have received.
    rows: usize,
}

/// The leaf columns of a top-level column of a row group.
enum ColumnState {
    /// The column writers have encoded all rows that they have received.
    Idle(Vec<LeafWriter>),
    /// The last job of the column.
    Running(Job),
}

/// What the job of a column returns.
enum ColumnOutput {
    /// The column writers, when the row group receives more rows, and the turn
    /// of the job to encode, when the next job of the column has started.
    Open(Vec<LeafWriter>, Option<OwnedSemaphorePermit>),
    /// The encoded leaf columns.
    Closed(Vec<EncodedColumnChunk>),
}

/// A task that is canceled when this is dropped.
struct Job {
    task: JoinHandle<Result<ColumnOutput>>,
    /// Whether the next job of the column has started.
    followed: Arc<AtomicBool>,
}

impl Drop for Job {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Job {
    async fn join(mut self) -> Result<ColumnOutput> {
        match (&mut self.task).await {
            Ok(output) => output,
            Err(e) => Err(ParquetError::General(match e.try_into_panic() {
                Ok(panic) => format!(
                    "the column encoder has panicked: {}",
                    panic_message(panic.as_ref())
                ),
                Err(_) => "the column encoder has been canceled".to_string(),
            })),
        }
    }
}

impl ColumnState {
    fn is_finished(&self) -> bool {
        match self {
            Self::Idle(_) => true,
            Self::Running(job) => job.task.is_finished(),
        }
    }

    /// The column writers, after the jobs of the column have ended,
    /// and the turn to encode that the last job has passed on.
    async fn writers(self) -> Result<(Vec<LeafWriter>, Option<OwnedSemaphorePermit>)> {
        match self {
            Self::Idle(writers) => Ok((writers, None)),
            Self::Running(job) => match job.join().await? {
                ColumnOutput::Open(writers, turn) => Ok((writers, turn)),
                ColumnOutput::Closed(..) => Err(ParquetError::General(
                    "the column of a row group that receives rows is completed".to_string(),
                )),
            },
        }
    }
}

/// What the job of a column needs in addition to its input.
struct JobContext {
    resources: Arc<EncodeResources>,
    stop: Arc<AtomicBool>,
    /// The memory of the column writers of each top-level column of the row group.
    memory: Arc<[AtomicUsize]>,
    /// The index of the top-level column of the job.
    index: usize,
    /// The size of the values that the jobs of the file have received and
    /// not encoded, and the part of it that this job has received.
    queued: Arc<AtomicUsize>,
    bytes: usize,
    /// Whether the next job of the column has started.
    followed: Arc<AtomicBool>,
}

impl ColumnEncoder {
    pub fn try_new(
        upload: StagedUpload,
        upload_chunk_size: usize,
        schema: SchemaRef,
        props: WriterProperties,
        skip_arrow_metadata: bool,
        resources: Arc<EncodeResources>,
    ) -> Result<Self> {
        let max_row_group_row_count = props.max_row_group_row_count().unwrap_or(usize::MAX);
        // The size of a row group is limited by the size of its largest column
        // when the options do not limit the size of the row group as a whole.
        let (max_row_group_bytes, max_column_chunk_bytes) = match props.max_row_group_bytes() {
            Some(bytes) => (bytes, usize::MAX),
            None => (usize::MAX, COLUMN_CHUNK_BYTES),
        };
        // The buffer grows with the data of the file, so that a small file
        // does not have a buffer of the size of the threshold.
        let buffer = SharedBuffer::new(0);
        let (options, zstd_factory) = configure_zstd_page_store(
            &schema,
            props,
            skip_arrow_metadata,
            Arc::clone(resources.zstd_lease()),
        );
        let writer =
            ArrowWriter::try_new_with_options(buffer.clone(), Arc::clone(&schema), options)?;
        let (writer, row_group_writer_factory) = writer.into_serialized_writer()?;
        let mut leaf_counts = vec![0; schema.fields().len()];
        let schema_descr = writer.schema_descr();
        for leaf in 0..schema_descr.num_columns() {
            let column = schema_descr.get_column_root_idx(leaf);
            if let Some(count) = leaf_counts.get_mut(column) {
                *count += 1;
            }
        }
        let slab_bytes = resources.slab_bytes(schema.fields().len()).max(1);
        let row_group_column_bytes = vec![0; schema.fields().len()];
        Ok(Self {
            writer,
            buffer,
            uploading: upload.buffered(),
            upload,
            upload_chunk_size: upload_chunk_size.max(1),
            schema,
            small: SmallBatches::default(),
            pending: Slab::default(),
            open: None,
            sealed: VecDeque::new(),
            queued: Arc::new(AtomicUsize::new(0)),
            started: 0,
            row_group_writer_factory,
            max_row_group_row_count: max_row_group_row_count.max(1),
            slab_bytes,
            max_row_group_bytes: max_row_group_bytes.max(1),
            max_column_chunk_bytes,
            row_group_column_bytes,
            row_group_bytes: 0,
            leaf_counts,
            zstd_factory,
            active: None,
            input_bytes: 0,
            resources,
            stop: Arc::new(AtomicBool::new(false)),
            slice: TimeSlice::start(),
        })
    }

    /// The size in bytes and the number of rows of the row groups in the file.
    pub fn written(&self) -> (usize, i64) {
        let rows = self
            .writer
            .flushed_row_groups()
            .iter()
            .map(|x| x.num_rows())
            .sum();
        (self.writer.bytes_written(), rows)
    }

    /// The size of the rows that the file has received.
    pub fn input_bytes(&self) -> u64 {
        self.input_bytes + self.small.bytes as u64
    }

    /// The number of row groups that have all their rows.
    pub fn row_groups(&self) -> usize {
        self.writer.flushed_row_groups().len() + self.sealed.len()
    }

    /// The number of row groups that have rows and are not in the file.
    #[cfg(test)]
    pub fn row_groups_in_flight(&self) -> usize {
        let rows = self.pending.rows + self.small.rows;
        self.sealed.len() + usize::from(self.open.is_some() || rows > 0)
    }

    /// The memory of the rows and row groups of the file that [`Self::flush`]
    /// adds to the file, excluding the encoded data in the file buffer and upload.
    pub fn flushable_size(&self) -> usize {
        let columns: usize = self
            .open
            .iter()
            .chain(&self.sealed)
            .flat_map(|x| x.memory.iter())
            .map(|x| x.load(Ordering::Relaxed))
            .sum();
        columns + self.small.bytes + self.pending.bytes() + self.queued.load(Ordering::Relaxed)
    }

    /// The memory of the file: the rows that are not encoded, the column
    /// writers, the row groups that are encoded and not in the file, and
    /// the encoded data that the object store has not stored.
    pub fn memory_size(&self) -> usize {
        let buffered = self.buffer.buffer.try_lock().map_or(0, |x| x.capacity());
        self.flushable_size() + buffered + self.uploading.load(Ordering::Relaxed)
    }

    /// Writes a batch to the file.
    pub async fn write_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.slice = TimeSlice::start();
        // The row groups that have been completed since the last batch are added
        // to the file here, so that they do not wait for the next row group
        // to have all its rows.
        self.append_completed().await?;
        if batch.num_columns() != self.schema.fields().len() {
            return Err(ParquetError::ArrowError(format!(
                "Incompatible schema: writer has {} top-level fields but batch has {} columns",
                self.schema.fields().len(),
                batch.num_columns()
            )));
        }
        if batch.num_rows() > 0 && self.active.is_none() {
            self.active = Some(self.resources.enter_file());
        }
        let mut rest = batch.clone();
        while rest.num_rows() > 0 {
            if self.row_group_rows() > 0 && self.is_full() {
                self.flush_small().await?;
                self.seal().await?;
            }
            let mut rows = rest.num_rows().min(self.row_group_room());
            let mut piece = rest.slice(0, rows);
            let mut sizes = column_sizes(&piece);
            let is_small =
                rows < SMALL_BATCH_ROWS && sizes.bytes < self.slab_bytes && !has_dictionary(&rest);
            if !is_small {
                self.flush_small().await?;
                if self.row_group_rows() > 0 && self.is_full() {
                    self.seal().await?;
                }
            }
            // Shared-backing byte rate (`shared_bytes / rows`) measured before
            // `rg_fit` slicing so sub-additive backing buffers do not appear
            // artificially denser inside a row-group-fitted prefix.
            let shared_rate = (sizes.shared_bytes(), rows);
            let rg_fit = self.fit_in_row_group(rows, &sizes.columns, sizes.bytes);
            if rg_fit == 0 && self.row_group_rows() > 0 {
                self.flush_small().await?;
                self.seal().await?;
                continue;
            }
            if rg_fit < rows {
                rows = rg_fit.max(1);
                piece = rest.slice(0, rows);
                sizes = column_sizes(&piece);
                while rows > 1 {
                    let refined =
                        self.fit_in_row_group(rows, sizes.additive_columns(), sizes.additive_bytes);
                    if (refined == 0 && self.row_group_rows() > 0)
                        || (refined as u128) * 4 >= (rows as u128) * 3
                    {
                        break;
                    }
                    rows = refined.max(1);
                    piece = rest.slice(0, rows);
                    sizes = column_sizes(&piece);
                }
                if self.row_group_rows() > 0
                    && self.fit_in_row_group(rows, &sizes.columns, sizes.bytes) == 0
                {
                    self.flush_small().await?;
                    self.seal().await?;
                    continue;
                }
            }
            if is_small {
                rest = rest.slice(rows, rest.num_rows() - rows);
                self.add_small(piece, sizes.columns).await?;
                continue;
            }
            let consumed = self.add_slabs(piece, sizes, shared_rate).await?;
            rest = rest.slice(consumed, rest.num_rows() - consumed);
        }
        Ok(())
    }

    /// Adds a batch of few rows to the row group that receives rows. The batch
    /// is combined with the batches of few rows before and after it.
    async fn add_small(&mut self, piece: RecordBatch, column_bytes: Vec<usize>) -> Result<()> {
        let bytes: usize = column_bytes.iter().sum();
        self.small.bytes += bytes;
        self.small.rows += piece.num_rows();
        if self.small.column_bytes.is_empty() {
            self.small.column_bytes = column_bytes;
        } else {
            for (total, col_bytes) in self.small.column_bytes.iter_mut().zip(column_bytes) {
                *total += col_bytes;
            }
        }
        self.small.batches.push(piece);
        self.small.received += 1;
        if self.small.rows >= SMALL_BATCH_ROWS
            || self.small.bytes >= self.slab_bytes
            || self.is_full()
        {
            return self.flush_small().await;
        }
        if self.small.received >= SMALL_BATCH_COUNT {
            let combined = self.small.batches.len().saturating_sub(self.small.received);
            if let Some(batch) = self.small.batches.get(combined..).and_then(combine) {
                self.small.batches.truncate(combined);
                self.small.batches.push(batch);
            }
            // The batches are not combined again if they cannot be combined.
            self.small.received = 0;
        }
        Ok(())
    }

    /// Adds the batches of few rows to the row group as one batch.
    async fn flush_small(&mut self) -> Result<()> {
        if self.small.batches.is_empty() {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.small).batches;
        let batches = match combine(&batches) {
            Some(batch) => vec![batch],
            // The batches have a data type that cannot be combined.
            None => batches,
        };
        for batch in batches {
            let sizes = column_sizes(&batch);
            self.add(batch, sizes.columns).await?;
        }
        Ok(())
    }

    /// The number of rows that the row group that receives rows can still take.
    fn row_group_room(&self) -> usize {
        self.max_row_group_row_count
            .saturating_sub(self.row_group_rows())
            .max(1)
    }

    /// Returns how many of the `rows` rows fit within the remaining whole-row-group
    /// and per-column byte limits of the currently open row group.
    fn fit_in_row_group(&self, rows: usize, column_bytes: &[usize], bytes: usize) -> usize {
        let byte_limit = self
            .max_row_group_bytes
            .min(self.resources.file_row_group_bytes());
        let byte_room = byte_limit.saturating_sub(self.row_group_bytes + self.small.bytes);
        let used = self
            .row_group_column_bytes
            .iter()
            .enumerate()
            .map(|(i, &b)| b + self.small.column_byte(i));
        row_group_fit(
            rows,
            column_bytes,
            bytes,
            byte_room,
            self.max_column_chunk_bytes,
            used,
        )
    }

    /// The number of rows that the row group that receives rows has.
    fn row_group_rows(&self) -> usize {
        self.open.as_ref().map_or(0, |x| x.rows) + self.pending.rows + self.small.rows
    }

    /// Divides `piece` (already sized to fit the open row group) into slabs of
    /// approximately `self.slab_bytes` so parallel encode jobs stay bounded
    /// without sealing the open row group prematurely.
    ///
    /// Tracks additive bytes directly and sub-additive shared-backing bytes
    /// proportionally from `shared_rate = (shared_bytes, candidate_rows)`,
    /// refining front-loaded skew only on additive bytes and re-anchoring if
    /// an additive tail estimate ever underflows.
    async fn add_slabs(
        &mut self,
        mut piece: RecordBatch,
        sizes: ColumnSizes,
        shared_rate: (usize, usize),
    ) -> Result<usize> {
        let total_rows = piece.num_rows();
        let shared_num = shared_rate.0 as u128;
        let shared_den = shared_rate.1.max(1) as u128;
        let initial_shared = (shared_num * total_rows as u128 / shared_den) as usize;
        let initial_est = sizes.additive_bytes.saturating_add(initial_shared);
        if initial_est <= self.slab_bytes || total_rows <= 1 {
            self.add(piece, sizes.columns).await?;
            return Ok(total_rows);
        }
        let mut consumed = 0;
        let mut rem_add_bytes = sizes.additive_bytes;
        while piece.num_rows() > 0 {
            let rem_rows = piece.num_rows();
            let rem_shared = (shared_num * rem_rows as u128 / shared_den) as usize;
            let rem_est = rem_add_bytes.saturating_add(rem_shared);
            if rem_est <= self.slab_bytes || rem_rows == 1 {
                let tail_sizes = column_sizes(&piece);
                if rem_rows == 1
                    || tail_sizes.additive_bytes.saturating_add(rem_shared)
                        <= self.slab_bytes.saturating_mul(2)
                {
                    self.add(piece, tail_sizes.columns).await?;
                    consumed += rem_rows;
                    break;
                }
                rem_add_bytes = tail_sizes.additive_bytes;
                continue;
            }
            let slab_rows = (rem_rows as u128 * self.slab_bytes as u128)
                .div_ceil(rem_est as u128)
                .min(rem_rows as u128) as usize;
            let mut rows = slab_rows.max(1);
            let mut slab = piece.slice(0, rows);
            let mut slab_sizes = column_sizes(&slab);
            while rows > 1 && slab_sizes.additive_bytes > self.slab_bytes.saturating_mul(2) {
                rows =
                    ((rows as u128 * self.slab_bytes as u128 / slab_sizes.additive_bytes as u128)
                        as usize)
                        .max(1);
                slab = piece.slice(0, rows);
                slab_sizes = column_sizes(&slab);
            }
            rem_add_bytes = rem_add_bytes.saturating_sub(slab_sizes.additive_bytes);
            piece = piece.slice(rows, rem_rows - rows);
            consumed += rows;
            self.add(slab, slab_sizes.columns).await?;
            if self.row_group_rows() == 0 {
                break;
            }
        }
        Ok(consumed)
    }

    /// Adds rows to the row group that receives rows.
    async fn add(&mut self, piece: RecordBatch, column_bytes: Vec<usize>) -> Result<()> {
        let bytes: usize = column_bytes.iter().sum();
        self.input_bytes += bytes as u64;
        self.row_group_bytes += bytes;
        for (total, &col_bytes) in self.row_group_column_bytes.iter_mut().zip(&column_bytes) {
            *total += col_bytes;
        }
        self.pending.rows += piece.num_rows();
        if self.pending.column_bytes.is_empty() {
            self.pending.column_bytes = column_bytes;
        } else {
            for (total, col_bytes) in self.pending.column_bytes.iter_mut().zip(column_bytes) {
                *total += col_bytes;
            }
        }
        self.pending.batches.push(piece);
        if self.is_full() {
            self.seal().await?;
        } else if self.pending.bytes() >= self.slab_bytes {
            self.submit(false).await?;
        }
        Ok(())
    }

    /// Whether the row group that receives rows has all its rows.
    fn is_full(&self) -> bool {
        if self.row_group_rows() >= self.max_row_group_row_count {
            return true;
        }
        let byte_limit = self
            .max_row_group_bytes
            .min(self.resources.file_row_group_bytes());
        if self.row_group_bytes + self.small.bytes >= byte_limit {
            return true;
        }
        self.max_column_chunk_bytes < usize::MAX
            && self
                .row_group_column_bytes
                .iter()
                .enumerate()
                .any(|(i, &used)| used + self.small.column_byte(i) >= self.max_column_chunk_bytes)
    }

    /// Returns the row group that receives rows, with column writers.
    fn open(&mut self) -> Result<&mut RowGroup> {
        match &mut self.open {
            Some(open) => Ok(open),
            open @ None => {
                let mut writers = LeafWriter::create_row_group(
                    &self.row_group_writer_factory,
                    self.started,
                    self.zstd_factory.as_deref(),
                )?
                .into_iter();
                self.started += 1;
                let columns: Vec<_> = self
                    .leaf_counts
                    .iter()
                    .map(|leaves| ColumnState::Idle(writers.by_ref().take(*leaves).collect()))
                    .collect();
                let memory = columns.iter().map(|_| AtomicUsize::new(0)).collect();
                Ok(open.insert(RowGroup {
                    columns,
                    memory,
                    rows: 0,
                }))
            }
        }
    }

    /// Starts the jobs for the rows of the row group that no job has received.
    /// The jobs complete the columns of the row group if these are its last rows.
    ///
    /// This waits while too many jobs of the process wait for their turn
    /// to encode, so that the rows and the column writers of jobs that
    /// cannot run are not kept in memory.
    async fn submit(&mut self, last: bool) -> Result<()> {
        if self.pending.rows == 0 && !last {
            return Ok(());
        }
        self.resources.admit().await;
        let slab = std::mem::take(&mut self.pending);
        let resources = Arc::clone(&self.resources);
        let stop = Arc::clone(&self.stop);
        let schema = Arc::clone(&self.schema);
        self.queued.fetch_add(slab.bytes(), Ordering::Relaxed);
        let queued = Arc::clone(&self.queued);
        let open = self.open()?;
        open.rows += slab.rows;
        let mut column_bytes = slab.column_bytes.into_iter();
        let columns = std::mem::take(&mut open.columns);
        for (index, (field, column)) in schema.fields().iter().zip(columns).enumerate() {
            let arrays: Vec<ArrayRef> = slab
                .batches
                .iter()
                .filter_map(|x| x.columns().get(index).cloned())
                .collect();
            // A job of a column without a job waits for its turn only, and it
            // is counted here, before the files start more jobs.
            let waiting = match &column {
                ColumnState::Idle(_) => Some(resources.waiting()),
                ColumnState::Running(job) => {
                    job.followed.store(true, Ordering::Release);
                    None
                }
            };
            let followed = Arc::new(AtomicBool::new(false));
            let context = JobContext {
                resources: Arc::clone(&resources),
                stop: Arc::clone(&stop),
                memory: Arc::clone(&open.memory),
                index,
                queued: Arc::clone(&queued),
                bytes: column_bytes.next().unwrap_or(0),
                followed: Arc::clone(&followed),
            };
            let job = encode_column(column, Arc::clone(field), arrays, last, context, waiting);
            open.columns.push(ColumnState::Running(Job {
                task: tokio::spawn(job),
                followed,
            }));
        }
        Ok(())
    }

    /// Ends the row group that receives rows. The row group is added to the file
    /// when its columns are completed and all row groups before it are in the file.
    async fn seal(&mut self) -> Result<()> {
        if self.open.is_none() && self.pending.rows == 0 {
            return Ok(());
        }
        self.row_group_bytes = 0;
        self.row_group_column_bytes.fill(0);
        self.submit(true).await?;
        if let Some(open) = self.open.take() {
            self.sealed.push_back(open);
        }
        Ok(())
    }

    /// Waits for the first row group to be in the file if the file has
    /// row groups that have all their rows.
    pub async fn wait_for_row_group(&mut self) -> Result<()> {
        self.slice = TimeSlice::start();
        if self.writer.flushed_row_groups().is_empty() {
            self.append_next().await?;
        }
        Ok(())
    }

    /// Encodes the rows that the jobs have not received, waits for the jobs,
    /// and adds the row groups that have all their rows to the file. The file
    /// then keeps no rows that are not encoded. The row group that receives
    /// rows does not end, so the file has the same content as without this.
    pub async fn wait_for_jobs(&mut self) -> Result<()> {
        self.slice = TimeSlice::start();
        self.submit(false).await?;
        self.append_all().await?;
        let Some(open) = &mut self.open else {
            return Ok(());
        };
        let mut columns = Vec::with_capacity(open.columns.len());
        for column in std::mem::take(&mut open.columns) {
            let (writers, _) = column.writers().await?;
            columns.push(ColumnState::Idle(writers));
        }
        open.columns = columns;
        Ok(())
    }

    /// Ends the row group that receives rows, and adds all row groups to the file
    /// after waiting for their columns to be completed. The rows that the file
    /// receives after that are in another row group.
    pub async fn flush(&mut self) -> Result<()> {
        self.slice = TimeSlice::start();
        self.flush_small().await?;
        self.seal().await?;
        self.append_all().await?;
        self.active = None;
        Ok(())
    }

    /// Writes the remaining data and the footer, and uploads what remains.
    /// Returns the size of the file and how the file is published.
    pub async fn finish(&mut self) -> Result<(usize, Publish)> {
        self.flush().await?;
        self.writer.finish()?;
        upload_buffer(&self.buffer, &mut self.upload, self.upload_chunk_size, 0).await?;
        let publish = self.upload.finish().await.map_err(upload_error)?;
        Ok((self.writer.bytes_written(), publish))
    }

    /// Adds the row groups that have all their rows to the file,
    /// after waiting for their columns to be completed.
    async fn append_all(&mut self) -> Result<()> {
        while !self.sealed.is_empty() {
            self.append_next().await?;
        }
        Ok(())
    }

    /// Adds the row groups to the file that can be added without waiting for a job.
    async fn append_completed(&mut self) -> Result<()> {
        while self
            .sealed
            .front()
            .is_some_and(|x| x.columns.iter().all(|x| x.is_finished()))
        {
            self.append_next().await?;
        }
        Ok(())
    }

    /// Adds the first of the row groups that are not in the file to the file,
    /// after waiting for its columns to be completed.
    async fn append_next(&mut self) -> Result<()> {
        let Some(row_group) = self.sealed.pop_front() else {
            return Ok(());
        };
        let mut chunks = vec![];
        for column in row_group.columns {
            let ColumnState::Running(job) = column else {
                return Err(ParquetError::General(
                    "the column of a row group that has all its rows is not completed".to_string(),
                ));
            };
            match job.join().await? {
                ColumnOutput::Closed(column_chunks) => chunks.extend(column_chunks),
                ColumnOutput::Open(..) => {
                    return Err(ParquetError::General(
                        "the column of a row group that has all its rows is not completed"
                            .to_string(),
                    ));
                }
            }
        }
        self.append(chunks).await
    }

    /// Adds the columns of a row group to the file.
    async fn append(&mut self, chunks: Vec<EncodedColumnChunk>) -> Result<()> {
        let mut row_group_writer = self.writer.next_row_group()?;
        for chunk in chunks {
            {
                let _timer = self.resources.elapsed_compute().timer();
                chunk.append_to_row_group(&mut row_group_writer)?;
            }
            upload_buffer(
                &self.buffer,
                &mut self.upload,
                self.upload_chunk_size,
                UPLOAD_THRESHOLD,
            )
            .await?;
            // The columns of a large row group take long to copy.
            self.slice.end().await;
        }
        row_group_writer.close()?;
        Ok(())
    }
}

impl Drop for ColumnEncoder {
    fn drop(&mut self) {
        // A job that is canceled keeps running until it lets other tasks run,
        // so it is told to stop as well.
        self.stop.store(true, Ordering::Release);
    }
}

/// Encodes the arrays of a top-level column of a slab with the column writers
/// of the jobs before it.
async fn encode_column(
    column: ColumnState,
    field: FieldRef,
    arrays: Vec<ArrayRef>,
    last: bool,
    context: JobContext,
    waiting: Option<Waiting>,
) -> Result<ColumnOutput> {
    // The job continues in the turn of the job of the column before it,
    // if that job has passed its turn on. The columns of a slab are small
    // in a table with many columns, and the next slab of a column is encoded
    // fastest right after the slab before it, on the same thread.
    let (mut writers, turn) = column.writers().await?;
    let turn = match turn {
        Some(turn) => turn,
        None => context.resources.job(waiting).await?,
    };
    let mut slice = TimeSlice::start();
    for array in arrays {
        if context.stop.load(Ordering::Acquire) {
            return Err(ParquetError::General(
                "the file writer has been dropped".to_string(),
            ));
        }
        {
            let _timer = context.resources.elapsed_compute().timer();
            encode_array(&field, &array, &mut writers)?;
        }
        // The array is no longer kept for the job.
        drop(array);
        slice.end().await;
    }
    // The rows are counted as encoded only after the memory of what they
    // have become is reported, so that the file never counts them as neither.
    let report = |size: usize| {
        if let Some(memory) = context.memory.get(context.index) {
            memory.store(size, Ordering::Relaxed);
        }
        context.queued.fetch_sub(context.bytes, Ordering::Relaxed);
    };
    if !last {
        let size = writers.iter().map(LeafWriter::memory_size).sum();
        report(size);
        let turn = context.followed.load(Ordering::Acquire).then_some(turn);
        return Ok(ColumnOutput::Open(writers, turn));
    }
    let chunks = {
        let _timer = context.resources.elapsed_compute().timer();
        writers
            .into_iter()
            .map(LeafWriter::close)
            .collect::<Result<Vec<_>>>()?
    };
    report(chunks.iter().map(EncodedColumnChunk::bytes_written).sum());
    Ok(ColumnOutput::Closed(chunks))
}

/// Returns how many of the `rows` rows (with per-column logical sizes
/// `batch_column_bytes` and total `batch_bytes`) fit within `byte_room`
/// for the row group as a whole and `max_column_chunk_bytes` for each column
/// given `used_column_bytes` already in the open row group.
pub(super) fn row_group_fit(
    rows: usize,
    batch_column_bytes: &[usize],
    batch_bytes: usize,
    byte_room: usize,
    max_column_chunk_bytes: usize,
    used_column_bytes: impl IntoIterator<Item = usize>,
) -> usize {
    let mut fit = if batch_bytes > byte_room {
        (rows as u128 * byte_room as u128 / batch_bytes as u128) as usize
    } else {
        rows
    };
    if max_column_chunk_bytes < usize::MAX {
        for (&col_bytes, used) in batch_column_bytes.iter().zip(used_column_bytes) {
            let col_room = max_column_chunk_bytes.saturating_sub(used);
            if col_bytes > col_room {
                let col_fit = (rows as u128 * col_room as u128 / col_bytes as u128) as usize;
                fit = fit.min(col_fit);
            }
        }
    }
    fit
}

/// Per-column and total logical byte sizes of a [`RecordBatch`], split into
/// additive bytes and sub-additive shared-backing bytes.
struct ColumnSizes {
    /// Total logical size (`additive + shared`) of each top-level column.
    columns: Vec<usize>,
    /// Sum of `columns`.
    bytes: usize,
    /// Per-column additive logical size, allocated lazily only when at least
    /// one column contains non-zero shared-backing bytes.
    additive_columns: Option<Vec<usize>>,
    /// Sum of additive logical bytes across all columns.
    additive_bytes: usize,
}

impl ColumnSizes {
    fn additive_columns(&self) -> &[usize] {
        self.additive_columns.as_deref().unwrap_or(&self.columns)
    }

    fn shared_bytes(&self) -> usize {
        self.bytes - self.additive_bytes
    }
}

/// The total and additive sizes of the values of each column of the batch.
fn column_sizes(batch: &RecordBatch) -> ColumnSizes {
    let num_columns = batch.num_columns();
    let mut columns = Vec::with_capacity(num_columns);
    let mut bytes = 0usize;
    let mut additive_columns: Option<Vec<usize>> = None;
    let mut additive_bytes = 0usize;
    for column in batch.columns() {
        let (additive, shared) = logical_size_parts(column.as_ref());
        let total = additive + shared;
        if shared > 0 && additive_columns.is_none() {
            let mut add_cols = Vec::with_capacity(num_columns);
            add_cols.extend_from_slice(&columns);
            additive_columns = Some(add_cols);
        }
        if let Some(add_cols) = &mut additive_columns {
            add_cols.push(additive);
        }
        columns.push(total);
        bytes += total;
        additive_bytes += additive;
    }
    ColumnSizes {
        columns,
        bytes,
        additive_columns,
        additive_bytes,
    }
}

/// Returns whether a column of the batch is a dictionary or has a dictionary
/// at any depth. Such batches are not combined, since batches with different
/// dictionaries cannot always be combined into one batch. The rows of a column
/// that the file records as a dictionary can be the values of the dictionary.
fn has_dictionary(batch: &RecordBatch) -> bool {
    batch
        .columns()
        .iter()
        .any(|column| contains_dictionary(column.data_type()))
}

/// Combines the batches into one batch, or returns nothing if there is
/// no batch or if the batches cannot be combined.
fn combine(batches: &[RecordBatch]) -> Option<RecordBatch> {
    match batches {
        [] => None,
        [batch] => Some(batch.clone()),
        [first, ..] => concat_batches(&first.schema(), batches).ok(),
    }
}

/// Writes the leaf columns of an array of a top-level column to their column writers.
fn encode_array(field: &FieldRef, array: &ArrayRef, writers: &mut [LeafWriter]) -> Result<()> {
    let leaves = compute_leaves(field.as_ref(), array)?;
    if leaves.len() != writers.len() {
        return Err(ParquetError::ArrowError(format!(
            "Incompatible schema: field '{}' produced {} leaf columns but writer expects {}",
            field.name(),
            leaves.len(),
            writers.len()
        )));
    }
    for (writer, leaf) in writers.iter_mut().zip(&leaves) {
        writer.write(leaf)?;
    }
    Ok(())
}

/// Hands the encoded data to the upload if the size of the data exceeds the threshold.
async fn upload_buffer(
    buffer: &SharedBuffer,
    upload: &mut StagedUpload,
    chunk_size: usize,
    threshold: usize,
) -> Result<()> {
    let data = {
        let mut buffer = buffer
            .buffer
            .try_lock()
            .ok_or_else(|| ParquetError::General("the file buffer is in use".to_string()))?;
        if buffer.len() <= threshold {
            return Ok(());
        }
        let capacity = buffer.capacity().min(2 * threshold);
        Bytes::from(std::mem::replace(
            &mut *buffer,
            Vec::with_capacity(capacity),
        ))
    };
    let mut offset = 0;
    while offset < data.len() {
        let end = data.len().min(offset + chunk_size);
        // This waits when too many parts of the file are being uploaded.
        upload
            .put(data.slice(offset..end))
            .await
            .map_err(upload_error)?;
        offset = end;
    }
    Ok(())
}

/// The size of the values that the array refers to.
///
/// This is not the size of the buffers of the array, since an array can be
/// a slice of buffers that are much larger and that are shared with other arrays.
/// The values of a list or a map are counted for the rows of the array only,
/// and the values of a dictionary and the runs of equal values in proportion
/// to the rows of the array.
pub(super) fn logical_size(array: &dyn Array) -> usize {
    let (additive, shared) = logical_size_parts(array);
    additive + shared
}

/// Returns `(additive_bytes, shared_bytes)` whose sum equals [`logical_size`].
///
/// `additive_bytes` covers buffers sliced proportionally with rows; `shared_bytes`
/// covers sub-additive backing buffers (`Dictionary` values, `RunEndEncoded` runs
/// and values, `ListView`/`LargeListView` values, and dense `Union` children).
pub(super) fn logical_size_parts(array: &dyn Array) -> (usize, usize) {
    let nulls = array.nulls().map_or(0, |_| array.len().div_ceil(8));
    match array.data_type() {
        DataType::List(_) => {
            let (additive, shared) = list_size_parts(array.as_list::<i32>());
            (additive + nulls, shared)
        }
        DataType::LargeList(_) => {
            let (additive, shared) = list_size_parts(array.as_list::<i64>());
            (additive + nulls, shared)
        }
        DataType::ListView(_) => {
            let (additive, shared) = list_view_size_parts(array.as_list_view::<i32>());
            (additive + nulls, shared)
        }
        DataType::LargeListView(_) => {
            let (additive, shared) = list_view_size_parts(array.as_list_view::<i64>());
            (additive + nulls, shared)
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let (start, end) = offset_range(map.offsets());
            let entries = map.entries().slice(start, end - start);
            let (additive, shared) = logical_size_parts(&entries);
            (
                size_of_val(map.offsets().inner().as_ref()) + additive + nulls,
                shared,
            )
        }
        DataType::FixedSizeList(_, _) => {
            let (additive, shared) =
                logical_size_parts(array.as_fixed_size_list().values().as_ref());
            (additive + nulls, shared)
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let values = dictionary.values();
            // The rows refer to no more values of the dictionary than there
            // are rows, and the dictionary is shared with the other rows of
            // the array that this array is a slice of.
            let referred = array.len().min(values.len()) as u128;
            let shared = (logical_size(values.as_ref()) as u128 * referred
                / values.len().max(1) as u128) as usize;
            (logical_size(dictionary.keys()), shared)
        }
        DataType::RunEndEncoded(_, _) => {
            // The rows are in no more runs than there are rows, and the runs
            // are shared with the other rows of the array that this array
            // is a slice of.
            let data = array.to_data();
            let runs = data.child_data().first().map_or(0, |x| x.len());
            let size: usize = data
                .child_data()
                .iter()
                .map(|x| logical_size(make_array(x.clone()).as_ref()))
                .sum();
            let shared =
                (size as u128 * array.len().min(runs) as u128 / runs.max(1) as u128) as usize;
            (0, shared)
        }
        DataType::Struct(_) => array.as_struct().columns().iter().fold(
            (nulls, 0usize),
            |(additive, shared), column| {
                let (col_add, col_shared) = logical_size_parts(column.as_ref());
                (additive + col_add, shared + col_shared)
            },
        ),
        DataType::Union(_, mode) => {
            let data = array.to_data();
            match mode {
                UnionMode::Sparse => data.child_data().iter().fold(
                    (array.len(), 0usize),
                    |(additive, shared), child| {
                        let (col_add, col_shared) =
                            logical_size_parts(make_array(child.clone()).as_ref());
                        (additive + col_add, shared + col_shared)
                    },
                ),
                UnionMode::Dense => {
                    let header = array.len() * (size_of::<i8>() + size_of::<i32>());
                    let shared = if array.is_empty() {
                        0
                    } else {
                        data.child_data()
                            .iter()
                            .map(|child| logical_size(make_array(child.clone()).as_ref()))
                            .sum()
                    };
                    (header, shared)
                }
            }
        }
        _ => {
            let data = array.to_data();
            let size = match data.get_slice_memory_size() {
                Ok(size) => {
                    let (values, buffers) = view_data_size(&data);
                    size.saturating_sub(buffers) + values
                }
                Err(_) => array.get_array_memory_size(),
            };
            (size, 0)
        }
    }
}

fn list_size_parts<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> (usize, usize) {
    let (start, end) = offset_range(list.offsets());
    let values = list.values().slice(start, end - start);
    let (additive, shared) = logical_size_parts(values.as_ref());
    (
        size_of_val(list.offsets().inner().as_ref()) + additive,
        shared,
    )
}

/// The values of a list view array can be anywhere in the array of its values,
/// so they are counted in proportion to the number of values of the rows.
fn list_view_size_parts<O: OffsetSizeTrait>(list: &GenericListViewArray<O>) -> (usize, usize) {
    let values = list.values();
    let referred: usize = list.sizes().iter().map(|x| x.as_usize()).sum();
    let shared = (logical_size(values.as_ref()) as u128 * referred.min(values.len()) as u128
        / values.len().max(1) as u128) as usize;
    let header = size_of_val(list.offsets().as_ref()) + size_of_val(list.sizes().as_ref());
    (header, shared)
}

/// The range of the values of a list array in the array of its values.
fn offset_range<O: OffsetSizeTrait>(offsets: &OffsetBuffer<O>) -> (usize, usize) {
    let start = offsets.first().as_usize();
    let end = offsets.last().as_usize();
    (start, end.max(start))
}

/// The size of the values of view arrays that are stored outside the views,
/// and the size of the buffers that hold these values. The size of a slice
/// of the array data has the buffers in full and not the values of its rows,
/// although the buffers are shared with the other rows of the array
/// that the array data is a slice of.
fn view_data_size(data: &ArrayData) -> (usize, usize) {
    let own = match data.data_type() {
        DataType::Utf8View | DataType::BinaryView => {
            let values = data
                .buffer::<u128>(0)
                .iter()
                .take(data.len())
                .map(|view| *view as u32 as usize)
                .filter(|length| *length > 12)
                .sum();
            let buffers = data.buffers().iter().skip(1).map(|x| x.capacity()).sum();
            (values, buffers)
        }
        _ => (0, 0),
    };
    data.child_data()
        .iter()
        .map(view_data_size)
        .fold(own, |sum, x| (sum.0 + x.0, sum.1 + x.1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_job_reports_its_panic_and_its_cancellation() {
        #[expect(clippy::panic)]
        let job = Job {
            task: tokio::spawn(async { panic!("index out of bounds") }),
            followed: Arc::default(),
        };
        let error = job.join().await.err().map(|e| e.to_string());
        assert_eq!(
            error.as_deref(),
            Some("Parquet error: the column encoder has panicked: index out of bounds")
        );
        let job = Job {
            task: tokio::spawn(std::future::pending()),
            followed: Arc::default(),
        };
        job.task.abort();
        let error = job.join().await.err().map(|e| e.to_string());
        assert_eq!(
            error.as_deref(),
            Some("Parquet error: the column encoder has been canceled")
        );
    }
}
