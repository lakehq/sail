// SPDX-License-Identifier: Apache-2.0

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, Time};
use datafusion_common::config::TableParquetOptions;
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use futures::{FutureExt, Stream, StreamExt};
use object_store::path::Path;
use sail_common_datafusion::data_type::coalesce_batch_size;
use sail_common_datafusion::error::panic_message;
use sail_common_datafusion::extension::TaskAttemptNumber;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::formats::parquet::writer::file::{
    MAX_UPLOAD_CONCURRENCY, ParquetFileWriter, build_writer_properties_builder,
};
use crate::formats::parquet::writer::partition::{PartitionRouter, PartitionedWriter};
use crate::formats::parquet::writer::resources::{
    EncodeLimits, EncodeResources, MIN_DYNAMIC_ROW_GROUP_BYTES,
};
use crate::formats::parquet::writer::schema::{check_file_columns, file_schema};
use crate::formats::parquet::writer::sorting::lex_ordering_to_sorting_columns;
use crate::listing::commit::{
    InProcessStagedFiles, InProcessWriteFiles, WRITER_OUTPUT_BATCH_BYTES, WRITER_OUTPUT_BATCH_ROWS,
    file_wire_bytes, writer_empty_batch, writer_files_batch,
};
use crate::listing::part_file::part_file_name;
use crate::listing::staging::{Publisher, StagedFile};

/// The description of the work of one Parquet writer task.
pub(super) struct ParquetWriteTask {
    /// Uploads the files of the task to the object store of the table.
    pub(super) publisher: Publisher,
    /// The root directory of the table.
    pub(super) table_path: Path,
    pub(super) write_id: Uuid,
    /// The index of the writer partition of the task.
    pub(super) partition: usize,
    /// The number of writer partitions of the write.
    pub(super) partitions: usize,
    /// The file name suffix such as `.zstd.parquet`.
    pub(super) file_suffix: String,
    /// The columns whose values determine the directory of each row.
    /// These columns are not written to the files.
    pub(super) partition_columns: Vec<String>,
    pub(super) partition_time_zone: Option<String>,
    pub(super) partition_ansi_mode: bool,
    pub(super) options: TableParquetOptions,
    /// The ordering that the input is required to have.
    pub(super) ordering: Option<LexOrdering>,
    /// Whether the ordering of the input is recorded in the file metadata.
    pub(super) write_sorting_columns: bool,
    /// The size in bytes of the parts in which each file is uploaded.
    pub(super) part_size: usize,
    /// The maximum number of rows in each file, or zero when there is no limit.
    /// The task continues with a new file when a file has this number of rows.
    pub(super) max_records_per_file: u64,
    /// The size in bytes at which the task continues with a new file,
    /// or zero when there is no limit. The size is checked when a row group
    /// has all its rows, so a file can be larger than this.
    pub(super) max_file_size: u64,
    /// The number of partition directories that the task writes to at the same
    /// time when the data has partition columns. The rows of the other directories
    /// are sorted and written when the input has ended.
    pub(super) max_open_files: usize,
    /// The context of the task, which has the memory pool and the temporary files
    /// for the rows that are sorted.
    pub(super) context: Arc<TaskContext>,
    /// The encoding job and process-memory limits shared across files in this process.
    pub(super) limits: Arc<EncodeLimits>,
}

/// The metrics of one Parquet writer task.
pub(super) struct ParquetWriteMetrics {
    rows_written: Count,
    bytes_written: Count,
    files_written: Count,
    /// The rows that were sorted by their partition key before they were written.
    rows_sorted: Count,
    elapsed_compute: Time,
}

impl ParquetWriteMetrics {
    pub(super) fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            rows_written: MetricBuilder::new(metrics).counter("rows_written", partition),
            bytes_written: MetricBuilder::new(metrics).counter("bytes_written", partition),
            files_written: MetricBuilder::new(metrics).counter("files_written", partition),
            rows_sorted: MetricBuilder::new(metrics).counter("rows_sorted", partition),
            elapsed_compute: MetricBuilder::new(metrics).elapsed_compute(partition),
        }
    }

    fn record(&self, file: &StagedFile) {
        self.rows_written.add(file.num_rows as usize);
        self.bytes_written.add(file.size as usize);
        self.files_written.add(1);
    }
}

/// The files that a writer task has staged and not yet emitted.
///
/// The task owns each file until it emits the file in an output batch, and
/// removes any unemitted files when it fails or is canceled before that. None
/// of the files is visible to the readers of the table in either case. The
/// files stay in the object store as staged files when the process is stopped.
struct TaskFiles {
    publisher: Publisher,
    table_path: Path,
    write_id: Uuid,
    in_process: Option<InProcessWriteFiles>,
    state: Mutex<TaskFilesState>,
    /// Canceled when the task has ended without emitting all staged files.
    abandoned: CancellationToken,
}

#[derive(Default)]
struct TaskFilesState {
    staged: Vec<Option<StagedFile>>,
    next: usize,
    done: bool,
    /// Whether the task has ended without emitting all staged files.
    abandoned: bool,
}

impl TaskFiles {
    fn new(
        publisher: Publisher,
        table_path: Path,
        write_id: Uuid,
        in_process: Option<InProcessWriteFiles>,
    ) -> Self {
        Self {
            publisher,
            table_path,
            write_id,
            in_process,
            state: Mutex::new(TaskFilesState::default()),
            abandoned: CancellationToken::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, TaskFilesState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Encodes the remaining rows of a file and uploads its remaining data.
    ///
    /// This is done in a separate task, since some of the requests of an upload
    /// are not canceled when the caller is. When the writer task is abandoned
    /// while the rows are encoded, the task drops the file, which ends the jobs
    /// of the file and abandons its upload. Once the last data of the file
    /// is being uploaded, the task keeps running, and it removes the staged
    /// file if the writer task has been abandoned by the time the file is staged.
    async fn close(self: &Arc<Self>, writer: ParquetFileWriter) -> Result<()> {
        self.start_close(writer)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
    }

    /// Starts to upload the remaining data of a file as [`Self::close`] does,
    /// without waiting for it, preserving file creation order in `staged`.
    fn start_close(self: &Arc<Self>, writer: ParquetFileWriter) -> JoinHandle<Result<()>> {
        let index = {
            let mut state = self.state();
            let index = state.staged.len();
            if !state.abandoned {
                state.staged.push(None);
            }
            index
        };
        let files = Arc::clone(self);
        tokio::spawn(async move {
            let mut writer = writer;
            tokio::select! {
                biased;
                () = files.abandoned.cancelled() => return exec_err!("the write is canceled"),
                flushed = writer.flush() => flushed?,
            }
            let file = writer.close().await?;
            let abandoned = {
                let mut state = files.state();
                if state.abandoned {
                    Some(file)
                } else {
                    if let Some(slot) = state.staged.get_mut(index) {
                        *slot = Some(file);
                    }
                    None
                }
            };
            if let Some(file) = abandoned {
                files
                    .publisher
                    .abort(&files.table_path, &files.write_id, &file)
                    .await;
            }
            Ok(())
        })
    }

    fn record_metrics(&self, metrics: &ParquetWriteMetrics) {
        let state = self.state();
        for file in state.staged.iter().flatten() {
            metrics.record(file);
        }
    }

    /// Builds the next output batch of staged files, releasing the files in that
    /// slice from [`TaskFiles`] only after the batch is constructed.
    fn next_batch(
        &self,
        partition: usize,
        partitions: usize,
        retried: bool,
    ) -> Result<Option<RecordBatch>> {
        let mut state = self.state();
        if state.done {
            return Ok(None);
        }
        let total_files = state.staged.len();
        if total_files == 0 {
            state.done = true;
            return writer_empty_batch(partition, partitions, retried).map(Some);
        }
        let start = state.next;
        let mut end = start;
        let mut bytes = 0usize;
        while end < total_files && end - start < WRITER_OUTPUT_BATCH_ROWS {
            let item_bytes = state.staged[end].as_ref().map_or(0, file_wire_bytes);
            if end > start && bytes.saturating_add(item_bytes) > WRITER_OUTPUT_BATCH_BYTES {
                break;
            }
            bytes = bytes.saturating_add(item_bytes);
            end += 1;
        }
        let batch = writer_files_batch(
            &self.table_path,
            partition,
            partitions,
            total_files,
            retried,
            &state.staged[start..end],
        )?;
        match &self.in_process {
            Some(in_process) => in_process.take_from_slots(&mut state.staged[start..end])?,
            None => {
                for slot in &mut state.staged[start..end] {
                    slot.take();
                }
            }
        }
        state.next = end;
        if state.next >= total_files {
            state.staged = Vec::new();
            state.done = true;
        }
        Ok(Some(batch))
    }
}

/// Abandons the files of a writer task when dropped,
/// unless the task has released them.
struct AbandonGuard(Arc<TaskFiles>);

impl Drop for AbandonGuard {
    fn drop(&mut self) {
        let staged: Vec<StagedFile> = {
            let mut state = self.0.state();
            state.abandoned = true;
            std::mem::take(&mut state.staged)
                .into_iter()
                .flatten()
                .collect()
        };
        // The files that are being completed stop encoding.
        self.0.abandoned.cancel();
        if staged.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            log::warn!(
                "{} staged files of the write {} to {} are not removed, \
                since a writer task has ended outside of a runtime",
                staged.len(),
                self.0.write_id,
                self.0.table_path
            );
            return;
        };
        log::warn!(
            "removing {} staged files of the write {} to {} \
            after a writer task has ended without success",
            staged.len(),
            self.0.write_id,
            self.0.table_path
        );
        let files = Arc::clone(&self.0);
        runtime.spawn(async move {
            files
                .publisher
                .abort_all(&files.table_path, &files.write_id, &staged)
                .await
        });
    }
}

/// Creates the files of a writer task. All files have the same schema,
/// which is the schema of the data with the dictionary keys of the files.
pub(super) struct FileFactory {
    files: Arc<TaskFiles>,
    partition: usize,
    file_suffix: String,
    /// Whether the files are in partition directories.
    partitioned: bool,
    schema: SchemaRef,
    storage_schema: Option<SchemaRef>,
    props: WriterProperties,
    skip_arrow_metadata: bool,
    part_size: usize,
    max_records_per_file: u64,
    max_file_size: u64,
    resources: Arc<EncodeResources>,
}

impl FileFactory {
    fn try_new(
        task: ParquetWriteTask,
        files: Arc<TaskFiles>,
        input_schema: &SchemaRef,
        schema: SchemaRef,
        skip_partition_columns: bool,
        resources: Arc<EncodeResources>,
    ) -> Result<Self> {
        let mut options = task.options;
        let storage_schema = super::spark::spark_footer(&schema).and_then(|(footer, storage)| {
            options
                .key_value_metadata
                .insert(super::super::SPARK_SCHEMA_KEY.to_owned(), Some(footer));
            storage
        });
        let schema = file_schema(storage_schema.as_ref().unwrap_or(&schema));
        let skip_arrow_metadata = options.global.skip_arrow_metadata;
        let mut builder = build_writer_properties_builder(&options, Some(&schema))?;
        if let Some(sorting) = task
            .ordering
            .as_ref()
            .filter(|_| task.write_sorting_columns)
            .and_then(|ordering| {
                sorting_columns(ordering, input_schema, &schema, skip_partition_columns)
            })
        {
            builder = builder.set_sorting_columns(Some(sorting));
        }
        Ok(Self {
            files,
            partition: task.partition,
            file_suffix: task.file_suffix,
            partitioned: !task.partition_columns.is_empty(),
            schema,
            storage_schema,
            props: builder.build(),
            skip_arrow_metadata,
            part_size: task.part_size,
            max_records_per_file: task.max_records_per_file,
            max_file_size: task.max_file_size,
            resources,
        })
    }

    fn create(&self, directory: &Path, counter: u32) -> Result<ParquetFileWriter> {
        let files = &self.files;
        let name = part_file_name(
            self.partition,
            &files.write_id,
            counter,
            &self.file_suffix,
            self.partitioned,
        );
        let location = directory.clone().join(name);
        let upload = files.publisher.upload(
            &files.table_path,
            &files.write_id,
            location.clone(),
            self.part_size,
            MAX_UPLOAD_CONCURRENCY,
        )?;
        ParquetFileWriter::try_new(
            upload,
            location,
            Arc::clone(&self.schema),
            self.props.clone(),
            self.skip_arrow_metadata,
            self.part_size,
            Arc::clone(&self.resources),
        )
    }

    /// The encoding resources of the task.
    pub(super) fn resources(&self) -> &EncodeResources {
        &self.resources
    }

    /// The time that the task has spent on encoding.
    pub(super) fn elapsed_compute(&self) -> &Time {
        self.resources.elapsed_compute()
    }
}

/// An ordering that cannot be expressed as Parquet sorting columns
/// (e.g. an ordering on an expression) is not recorded in the file.
fn sorting_columns(
    ordering: &LexOrdering,
    input_schema: &SchemaRef,
    schema: &SchemaRef,
    skip_partition_columns: bool,
) -> Option<Vec<SortingColumn>> {
    lex_ordering_to_sorting_columns(ordering, input_schema, schema, skip_partition_columns)
        .ok()
        .filter(|columns| !columns.is_empty())
}

/// Writes the files of a writer task in one directory.
/// At most one file is open at a time.
pub(super) struct DirectoryWriter {
    directory: Path,
    writer: Option<Box<ParquetFileWriter>>,
    /// The file before the open file, while it is being completed.
    closing: Option<ClosingFile>,
    next_counter: u32,
}

/// A file that has all its rows and is being completed.
pub(super) struct ClosingFile {
    task: JoinHandle<Result<()>>,
    /// The memory that the file used when it received its last row.
    memory_size: usize,
}

impl ClosingFile {
    /// Starts to complete the file.
    fn start(factory: &FileFactory, writer: ParquetFileWriter) -> Self {
        Self {
            memory_size: writer.memory_size(),
            task: factory.files.start_close(writer),
        }
    }

    /// The memory that the task counts for the file until the file is staged.
    pub(super) fn memory_size(&self) -> usize {
        self.memory_size
    }

    /// Waits until the file is staged.
    pub(super) async fn wait(self) -> Result<()> {
        self.task
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
    }
}

impl DirectoryWriter {
    pub(super) fn new(directory: Path) -> Self {
        Self::starting_at(directory, 0)
    }

    /// Returns the writer whose first file has the given number in its name.
    pub(super) fn starting_at(directory: Path, counter: u32) -> Self {
        Self {
            directory,
            writer: None,
            closing: None,
            next_counter: counter,
        }
    }

    /// The number in the name of the next file.
    pub(super) fn next_counter(&self) -> u32 {
        self.next_counter
    }

    fn open(&mut self, factory: &FileFactory) -> Result<&mut ParquetFileWriter> {
        match &mut self.writer {
            Some(writer) => Ok(writer),
            writer @ None => {
                let file = factory.create(&self.directory, self.next_counter)?;
                self.next_counter += 1;
                Ok(writer.insert(Box::new(file)))
            }
        }
    }

    /// Writes rows to the files of the directory. The rows have the data types
    /// of the files, or the values of dictionaries in place of the dictionaries.
    pub(super) async fn write(&mut self, factory: &FileFactory, batch: &RecordBatch) -> Result<()> {
        let mut batch = match &factory.storage_schema {
            Some(schema) => super::spark::storage_batch(batch, schema)?,
            None => batch.clone(),
        };
        loop {
            let writer = self.open(factory)?;
            // The rows that the file cannot take are written to the next file,
            // so that no file has more rows than the limit.
            let rest = match factory.max_records_per_file {
                0 => None,
                limit => {
                    let room = limit.saturating_sub(writer.rows());
                    ((batch.num_rows() as u64) > room).then(|| {
                        let room = room as usize;
                        let rest = batch.slice(room, batch.num_rows() - room);
                        batch = batch.slice(0, room);
                        rest
                    })
                }
            };
            let flushed = writer.write(&batch).await?;
            let full = (factory.max_records_per_file > 0
                && writer.rows() >= factory.max_records_per_file)
                || (flushed
                    && factory.max_file_size > 0
                    && writer.reaches_size(factory.max_file_size).await?);
            if full {
                // The file is completed while the next file receives rows, so that
                // the task does not stop reading its input until the row groups
                // of the file are encoded. Only one file is completed at a time.
                self.wait_for_closing().await?;
                if let Some(writer) = self.writer.take() {
                    self.closing = Some(ClosingFile::start(factory, *writer));
                }
            }
            match rest {
                Some(rest) => batch = rest,
                None => return Ok(()),
            }
        }
    }

    /// Whether the directory has received a file.
    /// This is for a writer whose first file has the number zero.
    fn has_files(&self) -> bool {
        self.next_counter > 0
    }

    pub(super) fn flushable_size(&self) -> usize {
        self.writer.as_ref().map_or(0, |x| x.flushable_size())
    }

    pub(super) fn memory_size(&self) -> usize {
        self.writer.as_ref().map_or(0, |x| x.memory_size())
            + self.closing.as_ref().map_or(0, |x| x.memory_size)
    }

    /// Waits for the jobs of the open file and for the file that is being
    /// completed, which ends no row group early.
    pub(super) async fn wait_for_jobs(&mut self) -> Result<()> {
        self.wait_for_closing().await?;
        if let Some(writer) = &mut self.writer {
            writer.wait_for_jobs().await?;
        }
        Ok(())
    }

    /// Adds the rows of the open file to the file as row groups, and waits for
    /// the file that is being completed, so that no file of the directory
    /// keeps rows or row groups in memory.
    pub(super) async fn flush(&mut self) -> Result<()> {
        self.wait_for_closing().await?;
        if let Some(writer) = &mut self.writer {
            writer.flush().await?;
        }
        Ok(())
    }

    /// Waits for the file that is being completed.
    async fn wait_for_closing(&mut self) -> Result<()> {
        if let Some(closing) = self.closing.take() {
            closing.wait().await?;
        }
        Ok(())
    }

    pub(super) async fn close(&mut self, factory: &FileFactory) -> Result<()> {
        self.wait_for_closing().await?;
        if let Some(writer) = self.writer.take() {
            factory.files.close(*writer).await?;
        }
        Ok(())
    }

    /// Starts to complete the files of the directory, and returns the files
    /// that are being completed. More rows for the directory go to a new file.
    pub(super) fn start_close(&mut self, factory: &FileFactory) -> Vec<ClosingFile> {
        let closing = self.closing.take();
        let writer = self.writer.take();
        let writer = writer.map(|writer| ClosingFile::start(factory, *writer));
        closing.into_iter().chain(writer).collect()
    }
}

/// The files that a writer task is writing.
enum TaskOutput {
    Directory(DirectoryWriter),
    Partitioned(Box<PartitionedWriter>),
}

impl TaskOutput {
    async fn write(&mut self, factory: &FileFactory, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::Directory(x) => x.write(factory, batch).await,
            Self::Partitioned(x) => x.write(factory, batch).await,
        }
    }

    fn flushable_size(&self) -> usize {
        match self {
            Self::Directory(x) => x.flushable_size(),
            Self::Partitioned(x) => x.flushable_size(),
        }
    }

    fn memory_size(&self) -> usize {
        match self {
            Self::Directory(x) => x.memory_size(),
            Self::Partitioned(x) => x.memory_size(),
        }
    }

    /// Waits for the jobs of all files, which ends no row group early.
    async fn wait_for_jobs(&mut self) -> Result<()> {
        match self {
            Self::Directory(x) => x.wait_for_jobs().await,
            Self::Partitioned(x) => x.wait_for_jobs().await,
        }
    }

    /// Adds the rows of all files to the files as row groups, so that the files
    /// keep no rows and no row groups in memory.
    async fn flush(&mut self) -> Result<()> {
        match self {
            Self::Directory(x) => x.flush().await,
            Self::Partitioned(x) => x.flush().await,
        }
    }

    /// Completes the files. The reservation is kept up to date while rows are still written.
    async fn close(
        &mut self,
        factory: &FileFactory,
        reservation: &MemoryReservation,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<()> {
        match self {
            Self::Directory(x) => x.close(factory).await,
            Self::Partitioned(x) => x.close(factory, reservation, pool).await,
        }
    }
}

/// Reserves the memory of files in the memory pool, and returns whether
/// the memory pool has the memory.
///
/// The write fails when the memory that the files have needed since
/// the last call is more than the memory pool has in total.
pub(super) fn try_reserve(
    reservation: &MemoryReservation,
    pool: &Arc<dyn MemoryPool>,
    size: usize,
) -> Result<bool> {
    let Err(error) = reservation.try_resize(size) else {
        return Ok(true);
    };
    if let MemoryLimit::Finite(limit) = pool.memory_limit()
        && size.saturating_sub(reservation.size()) > limit
    {
        return Err(error);
    }
    Ok(false)
}

/// Writes one input partition.
///
/// Once all input rows of the partition are written and its files are closed,
/// the stream yields one or more batches describing the staged files (or one
/// empty-partition row when zero files were written) for `FileWriteCommitExec`.
/// Each staged file remains guarded by [`AbandonGuard`] until its batch is
/// emitted, so any failure or drop during writing or mid-emission aborts all
/// unemitted files on the worker.
///
/// A panic of the task or of its input is returned as an error.
pub(super) fn write_partition(
    task: ParquetWriteTask,
    input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    metrics: ParquetWriteMetrics,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    struct Emitter {
        guard: AbandonGuard,
        partition: usize,
        partitions: usize,
        retried: bool,
    }

    impl Emitter {
        fn next(self) -> Option<(Result<RecordBatch>, State)> {
            match self
                .guard
                .0
                .next_batch(self.partition, self.partitions, self.retried)
            {
                Ok(Some(batch)) => Some((Ok(batch), State::Emit(self))),
                Ok(None) => None,
                Err(e) => Some((Err(e), State::Ended)),
            }
        }
    }

    enum State {
        Write(
            Box<(
                ParquetWriteTask,
                SendableRecordBatchStream,
                MemoryReservation,
                ParquetWriteMetrics,
            )>,
        ),
        Emit(Emitter),
        Ended,
    }

    let state = State::Write(Box::new((task, input, reservation, metrics)));
    futures::stream::unfold(state, |state| async move {
        match state {
            State::Write(args) => {
                let (task, input, reservation, metrics) = *args;
                let files = Arc::new(TaskFiles::new(
                    task.publisher.clone(),
                    task.table_path.clone(),
                    task.write_id,
                    InProcessStagedFiles::for_write(&task.context, &task.write_id),
                ));
                let emitter = Emitter {
                    guard: AbandonGuard(Arc::clone(&files)),
                    partition: task.partition,
                    partitions: task.partitions,
                    retried: TaskAttemptNumber::of(&task.context)
                        .is_some_and(|attempt| attempt > 0),
                };
                let written =
                    AssertUnwindSafe(write_files(task, files, input, reservation, metrics))
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|panic| {
                            internal_err!(
                                "a writer task of the write has panicked: {}",
                                panic_message(panic.as_ref())
                            )
                        });
                match written {
                    Ok(()) => emitter.next(),
                    Err(e) => Some((Err(e), State::Ended)),
                }
            }
            State::Emit(emitter) => emitter.next(),
            State::Ended => None,
        }
    })
}

/// Writes rows to the files of a task, and keeps the memory of the files
/// in the memory pool and process limits up to date.
async fn write_rows(
    output: &mut TaskOutput,
    factory: &FileFactory,
    batch: &RecordBatch,
    reservation: &MemoryReservation,
    pool: &Arc<dyn MemoryPool>,
) -> Result<()> {
    output.write(factory, batch).await?;
    let size = output.memory_size();
    factory.resources.record_memory(size);
    if try_reserve(reservation, pool, size)? && !factory.resources.is_over_ceiling() {
        return Ok(());
    }
    // The files first encode the rows that they keep for their jobs.
    output.wait_for_jobs().await?;
    let size = output.memory_size();
    factory.resources.record_memory(size);
    if reservation.try_resize(size).is_ok()
        && (!factory.resources.is_over_ceiling()
            || output.flushable_size() <= MIN_DYNAMIC_ROW_GROUP_BYTES)
    {
        return Ok(());
    }
    // Their rows are then added to them as row groups, which have fewer rows
    // than they would have otherwise. After that the files keep only their
    // encoded data that the object store has not stored. They cannot return
    // it, so it is reserved whether the memory pool has it or not.
    output.flush().await?;
    let size = output.memory_size();
    factory.resources.record_memory(size);
    reservation.resize(size);
    Ok(())
}

/// Writes the files of one input partition into `files`.
async fn write_files(
    task: ParquetWriteTask,
    files: Arc<TaskFiles>,
    mut input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    metrics: ParquetWriteMetrics,
) -> Result<()> {
    let partition = task.partition;
    let input_schema = input.schema();
    let (mut output, schema) = if task.partition_columns.is_empty() {
        let output = DirectoryWriter::new(task.table_path.clone());
        (TaskOutput::Directory(output), Arc::clone(&input_schema))
    } else {
        let session_tz = task.partition_time_zone.as_deref().or_else(|| {
            sail_common_datafusion::session::time_zone::spark_session_time_zone(
                task.context.session_config().options(),
            )
        });
        let router = PartitionRouter::try_new(&input_schema, &task.partition_columns)?
            .with_partition_format(session_tz, task.partition_ansi_mode);
        let schema = Arc::clone(router.file_schema());
        let output = PartitionedWriter::new(
            router,
            task.table_path.clone(),
            task.max_open_files,
            task.ordering.clone(),
            Arc::clone(&task.context),
            metrics.rows_sorted.clone(),
        );
        (TaskOutput::Partitioned(Box::new(output)), schema)
    };
    // The plan has checked the columns. They are checked here as well,
    // since a task can be created without the plan.
    check_file_columns(schema.fields().iter().map(|field| field.as_ref()))?;
    let pool = Arc::clone(task.context.memory_pool());
    let resources = Arc::new(EncodeResources::new(
        Arc::clone(&task.limits),
        Arc::clone(&pool),
        metrics.elapsed_compute.clone(),
    ));
    // A Parquet file takes its number of rows from its columns,
    // so rows cannot be written to files without columns.
    let rows_not_supported = if !schema.fields().is_empty() {
        None
    } else if task.partition_columns.is_empty() {
        Some("Parquet write does not support data without columns")
    } else {
        Some("Parquet write does not support data whose columns are all partition columns")
    };
    let batch_size = task.context.session_config().batch_size();
    let partitioned = !task.partition_columns.is_empty();
    let skip_partition_columns = match &output {
        TaskOutput::Directory(_) => true,
        TaskOutput::Partitioned(x) => x.is_clustered(),
    };
    let factory = FileFactory::try_new(
        task,
        Arc::clone(&files),
        &input_schema,
        schema,
        skip_partition_columns,
        resources,
    )?;
    // The batches of a partitioned write are divided by their partition keys,
    // which has a cost for each batch and each key that does not depend on
    // the rows. So batches with fewer rows than half a batch of the session,
    // as a repartition of the query produces them, are combined before they
    // are divided. Batches with dictionaries of their own are not combined.
    let mut combined: Option<BatchCoalescer> = None;
    while let Some(batch) = input.next().await.transpose()? {
        if batch.num_rows() == 0 {
            continue;
        }
        if let Some(message) = rows_not_supported {
            return exec_err!("{message}");
        }
        let schema = batch.schema();
        let Some(target) = partitioned
            .then(|| coalesce_batch_size(&schema, batch_size))
            .flatten()
        else {
            write_rows(&mut output, &factory, &batch, &reservation, &pool).await?;
            continue;
        };
        let combined = combined.get_or_insert_with(|| {
            BatchCoalescer::new(schema, target).with_biggest_coalesce_batch_size(Some(target / 2))
        });
        combined.push_batch(batch)?;
        while let Some(batch) = combined.next_completed_batch() {
            write_rows(&mut output, &factory, &batch, &reservation, &pool).await?;
        }
    }
    if let Some(mut combined) = combined {
        combined.finish_buffered_batch()?;
        while let Some(batch) = combined.next_completed_batch() {
            write_rows(&mut output, &factory, &batch, &reservation, &pool).await?;
        }
    }
    if let TaskOutput::Directory(output) = &mut output
        && partition == 0
        && !output.has_files()
        && rows_not_supported.is_none()
    {
        // Without partition columns, the first partition always produces a file,
        // so that the schema of the data can be read from the table even when
        // the result is empty. This is skipped for a schema without columns,
        // so that an empty result can still be written.
        output.open(&factory)?;
    }
    output.close(&factory, &reservation, &pool).await?;
    factory.resources.record_memory(0);
    reservation.free();
    files.record_metrics(&metrics);
    Ok(())
}
