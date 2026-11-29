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
use datafusion::arrow::datatypes::{DataType, FieldRef, SchemaRef};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriterOptions,
    compute_leaves,
};
use datafusion::parquet::errors::{ParquetError, Result};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::writer::SerializedFileWriter;
use datafusion_datasource::write::SharedBuffer;
use sail_common_datafusion::data_type::contains_dictionary;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;

use crate::formats::parquet::writer::resources::{Charge, EncodeResources, Waiting};
use crate::listing::commit::panic_message;
use crate::listing::staging::{Publish, StagedUpload, upload_error};

/// The size of the encoded data of a file that is kept in memory
/// before the data is handed to the upload.
const UPLOAD_THRESHOLD: usize = 1024 * 1024;

/// The time for which a task encodes or copies data before it lets the other
/// tasks of the runtime run.
///
/// The jobs run on the threads of the runtime, where a task that does not
/// yield delays every other task. Measured with 48 files of 16 columns that
/// were written at the same time on 48 threads, as the time of the write and
/// the delay of a timer of 1 ms on the same runtime at the 99th percentile:
/// 6.32 s and 88 ms without yielding, 6.37 s and 52 ms with 20 ms,
/// 6.43 s and 27 ms with 10 ms, 6.58 s and 10 ms with 5 ms, and 7.05 s and
/// 4.5 ms with 1 ms. With the jobs on the threads for blocking tasks instead,
/// the write took 6.56 s, the timer was 486 ms late, and the process used
/// 1.8 times the memory.
const TIME_SLICE: Duration = Duration::from_millis(10);

/// The size of the values of the largest column of a row group at which
/// the row group ends when the options of the write do not limit the size
/// of a row group.
///
/// The values of a column of a row group are encoded by one thread at
/// a time, so a file whose rows are mostly in one column is encoded by as
/// many threads as it has row groups that are not complete. Measured with
/// 2 million rows of one string of 1 KiB that were written to one file:
/// 2.61 s without a limit, where a row group has 1 GiB, 1.84 s with 512 MiB,
/// 1.58 s with 256 MiB, 1.06 s with 128 MiB, and 0.95 s with 64 MiB.
/// The limit is on the largest column and not on the row group, since a row
/// group with fewer rows costs a table with many columns: with a limit of
/// 128 MiB on the row group, 10 million rows of 121 columns took 2.76 s
/// for a file of 4,281 MB, and 1.64 s for a file of 3,213 MB without it.
/// This is also the size at which Spark ends a row group.
const COLUMN_CHUNK_BYTES: usize = 128 * 1024 * 1024;

/// The number of rows below which a batch is combined with the batches after it
/// before its rows are encoded or kept for the jobs.
///
/// A batch has a cost for each of its columns that does not depend on its rows:
/// an array with two rows used about 250 bytes of memory and took longer
/// to encode than a thousand rows of a larger array. Measured with 20 million
/// rows of 17 columns that 48 tasks wrote to 100 directories each, in batches
/// of two rows for each directory: 9.6 s, 437 s of CPU time and 55 GiB without
/// combining the batches, and 5.8 s, 257 s and 19 GiB with it. A column writer
/// takes at most this number of rows at a time, so larger batches are not combined.
const SMALL_BATCH_ROWS: usize = 1024;

/// The number of small batches that are combined at a time. This is the square
/// root of [`SMALL_BATCH_ROWS`]: batches of one row are combined to batches of
/// this number of rows, and this number of those are combined to a batch that
/// is no longer small. So a row is copied twice at most, and a file keeps
/// less than twice this number of small batches.
const SMALL_BATCH_COUNT: usize = 32;

/// Encodes a Parquet file.
///
/// The writer task divides its input into row groups, and it collects the rows
/// of a row group in slabs. It starts one job for each top-level column
/// of a slab. The job of a column continues with the column writers of the job
/// of the same column for the slab before it, and the job of the last slab
/// of a row group completes the column. The writer task does not wait for
/// the jobs, so the jobs of several slabs and row groups run at the same time
/// on the threads of the runtime. The row groups are added to the file
/// in order as they are completed.
///
/// The rows that are kept for the jobs are taken from the encode budget that
/// all files of the process share, and so are the row groups that are encoded
/// and not in the file. When the budget is exhausted, the writer task waits
/// for the jobs of its own file. When its file has no jobs, it encodes
/// the rows itself and adds their row group to the file before it continues.
/// It never waits for another file, so the files of a process cannot block
/// each other, whatever the files that do not receive rows have taken.
///
/// A row group ends when it has the largest number of rows of a row group,
/// or when its values have the largest size of a row group. This is the size
/// of the values before they are encoded, which is known without waiting for
/// the jobs, so the limit does not change how many columns are encoded at
/// the same time.
///
/// Batches of few rows are combined before they are encoded, whatever the budget
/// has. Each column writer then receives the same arrays in the same order as
/// it does in [`ArrowWriter`] for the combined batches, so the file has the same
/// content as the file that [`ArrowWriter`] writes for them, unless a row group
/// ends at the limit on the size of its values or a batch is larger than a slab.
pub(super) struct ColumnEncoder {
    writer: SerializedFileWriter<SharedBuffer>,
    /// The encoded data that has not been handed to the upload.
    buffer: SharedBuffer,
    upload: StagedUpload,
    /// The size of the data that is handed to the upload and not stored.
    uploading: Arc<AtomicUsize>,
    /// The encoded data that the object store has not stored, in the memory pool.
    /// The task does not wait for the data of the files that it completes,
    /// so the data is counted here and not with the memory of the file.
    unstored: Charge,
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
    /// The size of the values of each top-level column that the file has
    /// received, without the batches of few rows that are not combined.
    input_column_bytes: Vec<u64>,
    /// The size of the values of the row group that receives rows,
    /// without the batches of few rows that are not combined.
    row_group_bytes: usize,
    /// The number of leaf columns of each top-level column.
    leaf_counts: Vec<usize>,
    /// The size and the number of the rows that the file has received,
    /// without the batches of few rows that are not combined.
    input_bytes: u64,
    input_rows: u64,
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
    /// The expected size of the values of the batches. The file has less than
    /// [`SMALL_BATCH_ROWS`] rows in these batches, and they are counted with
    /// the memory of the file and not in the budget.
    bytes: usize,
}

/// Rows of a row group that are handed to the jobs together.
#[derive(Default)]
struct Slab {
    batches: Vec<RecordBatch>,
    rows: usize,
    /// The size of the values of each top-level column.
    column_bytes: Vec<usize>,
    charge: Option<Charge>,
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
    /// The memory of the column writers of each top-level column,
    /// as of the last slab that the column has encoded.
    memory: Arc<[AtomicUsize]>,
    /// The number of rows that the columns have received.
    rows: usize,
}

/// The leaf columns of a top-level column of a row group.
enum ColumnState {
    /// The column writers have encoded all rows that they have received.
    Idle(Vec<ArrowColumnWriter>),
    /// The last job of the column.
    Running(Job),
}

/// What the job of a column returns.
enum ColumnOutput {
    /// The column writers, when the row group receives more rows, and the turn
    /// of the job to encode, when the next job of the column has started.
    Open(Vec<ArrowColumnWriter>, Option<OwnedSemaphorePermit>),
    /// The encoded leaf columns, and their size in the budget
    /// until the row group is in the file.
    Closed(Vec<ArrowColumnChunk>, Charge),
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
    fn is_idle(&self) -> bool {
        matches!(self, Self::Idle(_))
    }

    fn is_finished(&self) -> bool {
        match self {
            Self::Idle(_) => true,
            Self::Running(job) => job.task.is_finished(),
        }
    }

    /// The column writers, after the jobs of the column have ended,
    /// and the turn to encode that the last job has passed on.
    async fn writers(self) -> Result<(Vec<ArrowColumnWriter>, Option<OwnedSemaphorePermit>)> {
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
        let options = ArrowWriterOptions::new()
            .with_properties(props)
            .with_skip_arrow_metadata(skip_arrow_metadata);
        let writer =
            ArrowWriter::try_new_with_options(buffer.clone(), Arc::clone(&schema), options)?;
        let (writer, row_group_writer_factory) = writer.into_serialized_writer()?;
        let mut leaf_counts = vec![0; schema.fields().len()];
        for leaf in 0..writer.schema_descr().num_columns() {
            let column = writer.schema_descr().get_column_root_idx(leaf);
            if let Some(count) = leaf_counts.get_mut(column) {
                *count += 1;
            }
        }
        let slab_bytes = resources.slab_bytes(schema.fields().len());
        let input_column_bytes = vec![0; schema.fields().len()];
        Ok(Self {
            writer,
            buffer,
            uploading: upload.buffered(),
            upload,
            unstored: resources.charge_outside_budget(),
            upload_chunk_size: upload_chunk_size.max(1),
            schema,
            small: SmallBatches::default(),
            pending: Slab::default(),
            open: None,
            sealed: VecDeque::new(),
            started: 0,
            row_group_writer_factory,
            max_row_group_row_count: max_row_group_row_count.max(1),
            slab_bytes,
            max_row_group_bytes: max_row_group_bytes.max(1),
            max_column_chunk_bytes,
            input_column_bytes,
            row_group_bytes: 0,
            leaf_counts,
            input_bytes: 0,
            input_rows: 0,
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
        self.input_bytes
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

    /// The memory used by the column writers and by the batches of few rows
    /// that are not combined. This does not include the memory that is taken
    /// from the encode budget, and the encoded data that the object store
    /// has not stored, which are in the memory pool already.
    pub fn memory_size(&self) -> usize {
        let columns: usize = self
            .open
            .iter()
            .chain(&self.sealed)
            .flat_map(|x| x.memory.iter())
            .map(|x| x.load(Ordering::Relaxed))
            .sum();
        columns + self.small.bytes
    }

    /// Counts the encoded data that the object store has not stored.
    /// The data that the object store stores later is counted until this is called again.
    fn count_unstored(&mut self) {
        let buffered = self.buffer.buffer.try_lock().map_or(0, |x| x.len());
        self.unstored
            .resize(buffered + self.uploading.load(Ordering::Relaxed));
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
        let mut rest = batch.clone();
        while rest.num_rows() > 0 {
            let mut rows = rest.num_rows().min(self.row_group_room());
            if rows < SMALL_BATCH_ROWS && !has_dictionary(&rest) {
                // The size of the values of each batch is not computed, since that
                // takes longer than the batch does once the batches are combined.
                let row_bytes = match self.input_rows {
                    0 => column_sizes(&rest.slice(0, rows)).iter().sum::<usize>() / rows.max(1),
                    input_rows => (self.input_bytes / input_rows) as usize,
                }
                .max(1);
                let fit = self.row_group_byte_room() / row_bytes;
                if fit < rows {
                    if fit == 0 && self.row_group_rows() > 0 {
                        self.flush_small().await?;
                        self.seal().await?;
                        continue;
                    }
                    rows = fit.max(1);
                }
                let piece = rest.slice(0, rows);
                rest = rest.slice(rows, rest.num_rows() - rows);
                self.add_small(piece, rows * row_bytes).await?;
                continue;
            }
            self.flush_small().await?;
            let piece = rest.slice(0, rows);
            let column_bytes = column_sizes(&piece);
            // A batch that is larger than a slab is divided, so that a job
            // does not encode more than a slab at a time, and so is a batch
            // with which the row group would exceed the size of a row group.
            let bytes: usize = column_bytes.iter().sum();
            let room = self.slab_bytes.min(self.row_group_byte_room());
            let (piece, column_bytes) = if bytes > room {
                rows = (rows as u128 * room as u128 / bytes as u128) as usize;
                if rows == 0 && self.row_group_rows() > 0 {
                    self.seal().await?;
                    continue;
                }
                rows = rows.max(1);
                let piece = rest.slice(0, rows);
                let column_bytes = column_sizes(&piece);
                (piece, column_bytes)
            } else {
                (piece, column_bytes)
            };
            rest = rest.slice(rows, rest.num_rows() - rows);
            self.add(piece, column_bytes).await?;
        }
        Ok(())
    }

    /// Adds a batch of few rows to the row group that receives rows. The batch
    /// is combined with the batches of few rows before and after it.
    /// The batch is expected to have values of the given size.
    async fn add_small(&mut self, piece: RecordBatch, bytes: usize) -> Result<()> {
        self.small.bytes += bytes;
        self.small.rows += piece.num_rows();
        self.small.batches.push(piece);
        self.small.received += 1;
        if self.small.rows >= SMALL_BATCH_ROWS || self.is_full() {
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
            let column_bytes = column_sizes(&batch);
            self.add(batch, column_bytes).await?;
        }
        Ok(())
    }

    /// The number of rows that the row group that receives rows can still take.
    fn row_group_room(&self) -> usize {
        self.max_row_group_row_count
            .saturating_sub(self.row_group_rows())
            .max(1)
    }

    /// The size of the values that the row group that receives rows can still take.
    fn row_group_byte_room(&self) -> usize {
        let largest = self.input_column_bytes.iter().copied().max().unwrap_or(0);
        row_group_byte_limit(
            self.max_row_group_bytes,
            self.max_column_chunk_bytes,
            self.input_bytes,
            largest,
        )
        .saturating_sub(self.row_group_bytes + self.small.bytes)
    }

    /// The number of rows that the row group that receives rows has.
    fn row_group_rows(&self) -> usize {
        self.open.as_ref().map_or(0, |x| x.rows) + self.pending.rows + self.small.rows
    }

    /// Adds rows to the row group that receives rows.
    async fn add(&mut self, piece: RecordBatch, column_bytes: Vec<usize>) -> Result<()> {
        let bytes: usize = column_bytes.iter().sum();
        self.input_bytes += bytes as u64;
        self.input_rows += piece.num_rows() as u64;
        for (total, bytes) in self.input_column_bytes.iter_mut().zip(&column_bytes) {
            *total += *bytes as u64;
        }
        self.row_group_bytes += bytes;
        loop {
            if let Some(charge) = self.resources.try_charge(bytes) {
                self.pending.rows += piece.num_rows();
                if self.pending.column_bytes.is_empty() {
                    self.pending.column_bytes = column_bytes;
                } else {
                    for (total, bytes) in self.pending.column_bytes.iter_mut().zip(column_bytes) {
                        *total += bytes;
                    }
                }
                match &mut self.pending.charge {
                    Some(total) => total.merge(charge),
                    total @ None => *total = Some(charge),
                }
                self.pending.batches.push(piece);
                break;
            }
            // The budget is exhausted. The rows wait for the jobs of this file,
            // which return what they have taken from the budget.
            if !self.release().await? {
                // The file has nothing in the budget, so the rows are encoded here,
                // and their row group is added to the file before more rows are.
                self.encode(&piece)?;
                if self.is_full() {
                    self.complete().await?;
                }
                self.slice.end().await;
                return Ok(());
            }
        }
        if self.is_full() {
            self.seal().await?;
        } else if self.pending.bytes() >= self.slab_bytes {
            self.submit(false).await?;
        }
        Ok(())
    }

    /// Whether the row group that receives rows has all its rows.
    fn is_full(&self) -> bool {
        self.row_group_rows() >= self.max_row_group_row_count || self.row_group_byte_room() == 0
    }

    /// Makes the file return a part of what it has taken from the budget,
    /// and waits for that. Returns whether the file had anything in the budget.
    async fn release(&mut self) -> Result<bool> {
        if self.pending.rows > 0 {
            self.submit(false).await?;
            return Ok(true);
        }
        if !self.sealed.is_empty() {
            self.append_next().await?;
            return Ok(true);
        }
        if self
            .open
            .as_ref()
            .is_some_and(|x| !x.columns.iter().all(|x| x.is_idle()))
        {
            self.join_open().await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Returns the row group that receives rows, with column writers.
    fn open(&mut self) -> Result<&mut RowGroup> {
        match &mut self.open {
            Some(open) => Ok(open),
            open @ None => {
                let mut writers = self
                    .row_group_writer_factory
                    .create_column_writers(self.started)?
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

    /// Encodes rows in the writer task. The columns of the row group
    /// that receives rows must have no jobs.
    fn encode(&mut self, piece: &RecordBatch) -> Result<()> {
        let elapsed_compute = self.resources.elapsed_compute().clone();
        let _timer = elapsed_compute.timer();
        let schema = Arc::clone(&self.schema);
        let open = self.open()?;
        for (((field, array), column), memory) in schema
            .fields()
            .iter()
            .zip(piece.columns())
            .zip(&mut open.columns)
            .zip(open.memory.iter())
        {
            let ColumnState::Idle(writers) = column else {
                return Err(ParquetError::General(
                    "the column of a row group has a job".to_string(),
                ));
            };
            encode_array(field, array, writers)?;
            memory.store(
                writers.iter().map(|x| x.memory_size()).sum(),
                Ordering::Relaxed,
            );
        }
        open.rows += piece.num_rows();
        Ok(())
    }

    /// Completes the row group that receives rows in the writer task, and adds
    /// the row group to the file. The columns of the row group must have no jobs,
    /// and the row groups before it must be in the file.
    async fn complete(&mut self) -> Result<()> {
        self.row_group_bytes = 0;
        let Some(open) = self.open.take() else {
            return Ok(());
        };
        let mut chunks = vec![];
        {
            let _timer = self.resources.elapsed_compute().timer();
            for column in open.columns {
                let ColumnState::Idle(writers) = column else {
                    return Err(ParquetError::General(
                        "the column of a row group has a job".to_string(),
                    ));
                };
                for writer in writers {
                    chunks.push(writer.close()?);
                }
            }
        }
        self.append(chunks).await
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
        let open = self.open()?;
        open.rows += slab.rows;
        let mut charge = slab.charge;
        let mut column_bytes = slab.column_bytes.into_iter();
        let columns = std::mem::take(&mut open.columns);
        for (index, (field, column)) in schema.fields().iter().zip(columns).enumerate() {
            let arrays: Vec<ArrayRef> = slab
                .batches
                .iter()
                .filter_map(|x| x.columns().get(index).cloned())
                .collect();
            let charge = charge
                .as_mut()
                .map(|x| x.split(column_bytes.next().unwrap_or(0)));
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
                followed: Arc::clone(&followed),
            };
            let job = encode_column(
                column,
                Arc::clone(field),
                arrays,
                charge,
                last,
                context,
                waiting,
            );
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
        self.submit(true).await?;
        if let Some(open) = self.open.take() {
            self.sealed.push_back(open);
        }
        Ok(())
    }

    /// Waits for the jobs of the row group that receives rows.
    async fn join_open(&mut self) -> Result<()> {
        let Some(open) = &mut self.open else {
            return Ok(());
        };
        if open.columns.iter().all(|x| x.is_idle()) {
            return Ok(());
        }
        let mut columns = Vec::with_capacity(open.columns.len());
        for column in std::mem::take(&mut open.columns) {
            let (writers, _) = column.writers().await?;
            columns.push(ColumnState::Idle(writers));
        }
        open.columns = columns;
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

    /// Ends the row group that receives rows, and adds all row groups to the file
    /// after waiting for their columns to be completed. The rows that the file
    /// receives after that are in another row group.
    pub async fn flush(&mut self) -> Result<()> {
        self.slice = TimeSlice::start();
        self.flush_small().await?;
        self.seal().await?;
        self.append_all().await
    }

    /// Writes the remaining data and the footer, and uploads what remains.
    /// Returns the size of the file and how the file is published.
    pub async fn finish(&mut self) -> Result<(usize, Publish)> {
        self.flush().await?;
        self.writer.finish()?;
        upload_buffer(&self.buffer, &mut self.upload, self.upload_chunk_size, 0).await?;
        self.count_unstored();
        let publish = self.upload.finish().await.map_err(upload_error)?;
        self.count_unstored();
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
        // The encoded columns stay in the budget until they are in the file.
        let mut charges = vec![];
        for column in row_group.columns {
            let ColumnState::Running(job) = column else {
                return Err(ParquetError::General(
                    "the column of a row group that has all its rows is not completed".to_string(),
                ));
            };
            match job.join().await? {
                ColumnOutput::Closed(column_chunks, charge) => {
                    chunks.extend(column_chunks);
                    charges.push(charge);
                }
                ColumnOutput::Open(..) => {
                    return Err(ParquetError::General(
                        "the column of a row group that has all its rows is not completed"
                            .to_string(),
                    ));
                }
            }
        }
        self.append(chunks).await?;
        drop(charges);
        Ok(())
    }

    /// Adds the columns of a row group to the file.
    async fn append(&mut self, chunks: Vec<ArrowColumnChunk>) -> Result<()> {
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
        self.count_unstored();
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
    charge: Option<Charge>,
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
    let report = |size: usize| {
        if let Some(memory) = context.memory.get(context.index) {
            memory.store(size, Ordering::Relaxed);
        }
    };
    if !last {
        report(writers.iter().map(|x| x.memory_size()).sum());
        drop(charge);
        let turn = context.followed.load(Ordering::Acquire).then_some(turn);
        return Ok(ColumnOutput::Open(writers, turn));
    }
    let chunks = {
        let _timer = context.resources.elapsed_compute().timer();
        writers
            .into_iter()
            .map(|writer| writer.close())
            .collect::<Result<Vec<_>>>()?
    };
    let size = chunks
        .iter()
        .map(|chunk| chunk.close().bytes_written as usize)
        .sum();
    let encoded = context.resources.charge(size);
    report(0);
    drop(charge);
    Ok(ColumnOutput::Closed(chunks, encoded))
}

/// The largest size of the values of a row group, given the limit on the size
/// of a row group, the limit on the size of its largest column, and the size
/// of the values that the file has received in all columns and in its largest
/// column.
///
/// The largest column of a row group is expected to have the share of
/// the values that it has had in the file so far, so the limit on a column
/// is a limit on the row group that is larger by that share. A table with
/// one column of long values has row groups of about the limit on a column,
/// and a table with many columns of similar size has row groups of that
/// limit for each column.
pub(super) fn row_group_byte_limit(
    max_row_group_bytes: usize,
    max_column_chunk_bytes: usize,
    input_bytes: u64,
    largest_column_bytes: u64,
) -> usize {
    if largest_column_bytes == 0 {
        return max_row_group_bytes;
    }
    let limit = max_column_chunk_bytes as u128 * input_bytes as u128 / largest_column_bytes as u128;
    max_row_group_bytes.min(usize::try_from(limit).unwrap_or(usize::MAX))
}

/// The size of the values of each column of the batch.
fn column_sizes(batch: &RecordBatch) -> Vec<usize> {
    batch
        .columns()
        .iter()
        .map(|x| logical_size(x.as_ref()))
        .collect()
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
fn encode_array(
    field: &FieldRef,
    array: &ArrayRef,
    writers: &mut [ArrowColumnWriter],
) -> Result<()> {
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
        let capacity = buffer.capacity();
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
    let nulls = array.nulls().map_or(0, |_| array.len().div_ceil(8));
    match array.data_type() {
        DataType::List(_) => list_size(array.as_list::<i32>()) + nulls,
        DataType::LargeList(_) => list_size(array.as_list::<i64>()) + nulls,
        DataType::ListView(_) => list_view_size(array.as_list_view::<i32>()) + nulls,
        DataType::LargeListView(_) => list_view_size(array.as_list_view::<i64>()) + nulls,
        DataType::Map(_, _) => {
            let map = array.as_map();
            let (start, end) = offset_range(map.offsets());
            let entries = map.entries().slice(start, end - start);
            size_of_val(map.offsets().inner().as_ref()) + logical_size(&entries) + nulls
        }
        DataType::FixedSizeList(_, _) => {
            logical_size(array.as_fixed_size_list().values().as_ref()) + nulls
        }
        DataType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let values = dictionary.values();
            // The rows refer to no more values of the dictionary than there
            // are rows, and the dictionary is shared with the other rows of
            // the array that this array is a slice of.
            let referred = array.len().min(values.len()) as u128;
            let size =
                logical_size(values.as_ref()) as u128 * referred / values.len().max(1) as u128;
            logical_size(dictionary.keys()) + size as usize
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
            (size as u128 * array.len().min(runs) as u128 / runs.max(1) as u128) as usize
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns();
            columns
                .iter()
                .map(|x| logical_size(x.as_ref()))
                .sum::<usize>()
                + nulls
        }
        _ => {
            let data = array.to_data();
            match data.get_slice_memory_size() {
                Ok(size) => {
                    let (values, buffers) = view_data_size(&data);
                    size.saturating_sub(buffers) + values
                }
                Err(_) => array.get_array_memory_size(),
            }
        }
    }
}

fn list_size<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> usize {
    let (start, end) = offset_range(list.offsets());
    let values = list.values().slice(start, end - start);
    size_of_val(list.offsets().inner().as_ref()) + logical_size(values.as_ref())
}

/// The values of a list view array can be anywhere in the array of its values,
/// so they are counted in proportion to the number of values of the rows.
fn list_view_size<O: OffsetSizeTrait>(list: &GenericListViewArray<O>) -> usize {
    let values = list.values();
    let referred: usize = list.sizes().iter().map(|x| x.as_usize()).sum();
    let size = logical_size(values.as_ref()) as u128 * referred.min(values.len()) as u128
        / values.len().max(1) as u128;
    size_of_val(list.offsets().as_ref()) + size_of_val(list.sizes().as_ref()) + size as usize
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
