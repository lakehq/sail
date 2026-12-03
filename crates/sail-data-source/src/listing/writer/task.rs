// SPDX-License-Identifier: Apache-2.0

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, Time};
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use futures::{FutureExt, Stream, StreamExt};
use object_store::path::Path;
use sail_common_datafusion::data_type::coalesce_batch_size;
use sail_common_datafusion::error::panic_message;
use sail_common_datafusion::extension::TaskAttemptNumber;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::listing::commit::{
    InProcessStagedFiles, InProcessWriteFiles, WRITER_OUTPUT_BATCH_BYTES, WRITER_OUTPUT_BATCH_ROWS,
    file_wire_bytes, writer_empty_batch, writer_files_batch,
};
use crate::listing::part_file::part_file_name;
use crate::listing::staging::{Publisher, StagedFile};
use crate::listing::writer::partition::{PartitionRouter, PartitionedWriter};
use crate::listing::writer::{FormatFileFactory, FormatFileWriter};

/// Builds the format-specific [`FormatFileFactory`] for one writer task once the
/// task's file schema and partition clustering state are resolved.
pub(crate) trait TaskFactoryBuilder: Send + 'static {
    type Factory: FormatFileFactory;

    fn format_name(&self) -> &'static str;

    fn build(
        self,
        input_schema: &SchemaRef,
        file_schema: SchemaRef,
        skip_partition_columns: bool,
        metrics: &FileWriteMetrics,
    ) -> Result<Self::Factory>;
}

/// The description of the work of one listing file writer task.
pub(crate) struct FileWriteTask<B: TaskFactoryBuilder> {
    /// Uploads the files of the task to the object store of the table.
    pub(crate) publisher: Publisher,
    /// The root directory of the table.
    pub(crate) table_path: Path,
    pub(crate) write_id: Uuid,
    /// The index of the writer partition of the task.
    pub(crate) partition: usize,
    /// The number of writer partitions of the write.
    pub(crate) partitions: usize,
    /// The file name suffix such as `.zstd.parquet` or `.csv.gz`.
    pub(crate) file_suffix: String,
    /// The columns whose values determine the directory of each row.
    /// These columns are not written to the files.
    pub(crate) partition_columns: Vec<String>,
    /// The ordering that the input is required to have.
    pub(crate) ordering: Option<LexOrdering>,
    /// The size in bytes of the parts in which each file is uploaded.
    pub(crate) part_size: usize,
    /// The maximum number of rows in each file, or zero when there is no limit.
    pub(crate) max_records_per_file: u64,
    /// The size in bytes at which the task continues with a new file,
    /// or zero when there is no limit.
    pub(crate) max_file_size: u64,
    /// The number of partition directories that the task writes to at the same
    /// time when the data has partition columns.
    pub(crate) max_open_files: usize,
    /// The context of the task, which has the memory pool and temporary files.
    pub(crate) context: Arc<TaskContext>,
    /// Format-specific factory builder.
    pub(crate) builder: B,
}

/// The metrics of one file writer task.
pub(crate) struct FileWriteMetrics {
    rows_written: Count,
    bytes_written: Count,
    files_written: Count,
    /// The rows that were sorted by their partition key before they were written.
    pub(crate) rows_sorted: Count,
    pub(crate) elapsed_compute: Time,
}

impl FileWriteMetrics {
    pub(crate) fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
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
/// of the files is visible to the readers of the table in either case.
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

    async fn close<W: FormatFileWriter>(self: &Arc<Self>, writer: W) -> Result<()> {
        self.start_close(writer)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
    }

    /// Starts to upload the remaining data of a file as [`Self::close`] does,
    /// without waiting for it, preserving file creation order in `staged`.
    fn start_close<W: FormatFileWriter>(self: &Arc<Self>, writer: W) -> JoinHandle<Result<()>> {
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

    fn record_metrics(&self, metrics: &FileWriteMetrics) {
        let state = self.state();
        for file in state.staged.iter().flatten() {
            metrics.record(file);
        }
    }

    /// Builds the next output batch of staged files, releasing the files in that
    /// slice from [`TaskFiles`] only after the batch is constructed and handed
    /// off via [`InProcessWriteFiles::take_from_slots`].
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

/// Task-level wrapper combining [`TaskFiles`] upload plumbing with a format-specific
/// [`FormatFileFactory`].
pub(super) struct OpenFileFactory<F: FormatFileFactory> {
    files: Arc<TaskFiles>,
    partition: usize,
    file_suffix: String,
    partitioned: bool,
    part_size: usize,
    max_records_per_file: u64,
    max_file_size: u64,
    pub(super) inner: F,
}

impl<F: FormatFileFactory> OpenFileFactory<F> {
    fn create(&self, directory: &Path, counter: u32) -> Result<F::Writer> {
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
            self.inner.upload_concurrency(),
        );
        self.inner.create_writer(upload, location)
    }
}

/// Writes the files of a writer task in one directory.
/// At most one file is open at a time.
pub(super) struct DirectoryWriter<F: FormatFileFactory> {
    directory: Path,
    writer: Option<Box<F::Writer>>,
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
    fn start<F: FormatFileFactory>(factory: &OpenFileFactory<F>, writer: F::Writer) -> Self {
        Self {
            memory_size: writer.memory_size(),
            task: factory.files.start_close(writer),
        }
    }

    pub(super) fn memory_size(&self) -> usize {
        self.memory_size
    }

    pub(super) async fn wait(self) -> Result<()> {
        self.task
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
    }
}

impl<F: FormatFileFactory> DirectoryWriter<F> {
    pub(super) fn new(directory: Path) -> Self {
        Self::starting_at(directory, 0)
    }

    pub(super) fn starting_at(directory: Path, counter: u32) -> Self {
        Self {
            directory,
            writer: None,
            closing: None,
            next_counter: counter,
        }
    }

    pub(super) fn next_counter(&self) -> u32 {
        self.next_counter
    }

    fn open(&mut self, factory: &OpenFileFactory<F>) -> Result<&mut F::Writer> {
        match &mut self.writer {
            Some(writer) => Ok(writer),
            writer @ None => {
                let file = factory.create(&self.directory, self.next_counter)?;
                self.next_counter += 1;
                Ok(writer.insert(Box::new(file)))
            }
        }
    }

    pub(super) async fn write(
        &mut self,
        factory: &OpenFileFactory<F>,
        batch: &RecordBatch,
    ) -> Result<()> {
        let mut batch = batch.clone();
        loop {
            let writer = self.open(factory)?;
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

    pub(super) async fn wait_for_jobs(&mut self) -> Result<()> {
        self.wait_for_closing().await?;
        if let Some(writer) = &mut self.writer {
            writer.wait_for_jobs().await?;
        }
        Ok(())
    }

    pub(super) async fn flush(&mut self) -> Result<()> {
        self.wait_for_closing().await?;
        if let Some(writer) = &mut self.writer {
            writer.flush().await?;
        }
        Ok(())
    }

    async fn wait_for_closing(&mut self) -> Result<()> {
        if let Some(closing) = self.closing.take() {
            closing.wait().await?;
        }
        Ok(())
    }

    pub(super) async fn close(&mut self, factory: &OpenFileFactory<F>) -> Result<()> {
        self.wait_for_closing().await?;
        if let Some(writer) = self.writer.take() {
            factory.files.close(*writer).await?;
        }
        Ok(())
    }

    pub(super) fn start_close(&mut self, factory: &OpenFileFactory<F>) -> Vec<ClosingFile> {
        let closing = self.closing.take();
        let writer = self.writer.take();
        let writer = writer.map(|writer| ClosingFile::start(factory, *writer));
        closing.into_iter().chain(writer).collect()
    }
}

enum TaskOutput<F: FormatFileFactory> {
    Directory(DirectoryWriter<F>),
    Partitioned(Box<PartitionedWriter<F>>),
}

impl<F: FormatFileFactory> TaskOutput<F> {
    async fn write(&mut self, factory: &OpenFileFactory<F>, batch: &RecordBatch) -> Result<()> {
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

    async fn wait_for_jobs(&mut self) -> Result<()> {
        match self {
            Self::Directory(x) => x.wait_for_jobs().await,
            Self::Partitioned(x) => x.wait_for_jobs().await,
        }
    }

    async fn flush(&mut self) -> Result<()> {
        match self {
            Self::Directory(x) => x.flush().await,
            Self::Partitioned(x) => x.flush().await,
        }
    }

    async fn close(
        &mut self,
        factory: &OpenFileFactory<F>,
        reservation: &MemoryReservation,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<()> {
        match self {
            Self::Directory(x) => x.close(factory).await,
            Self::Partitioned(x) => x.close(factory, reservation, pool).await,
        }
    }
}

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

/// Writes one input partition and yields batches of [`StagedFile`] metadata for
/// [`FileWriteCommitExec`].
pub(crate) fn write_partition<B: TaskFactoryBuilder>(
    task: FileWriteTask<B>,
    input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    metrics: FileWriteMetrics,
) -> impl Stream<Item = Result<RecordBatch>> + Send {
    struct Emitter {
        guard: AbandonGuard,
        partition: usize,
        partitions: usize,
        retried: bool,
    }

    impl Emitter {
        fn next<B: TaskFactoryBuilder>(self) -> Option<(Result<RecordBatch>, State<B>)> {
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

    enum State<B: TaskFactoryBuilder> {
        Write(
            Box<(
                FileWriteTask<B>,
                SendableRecordBatchStream,
                MemoryReservation,
                FileWriteMetrics,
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

async fn write_rows<F: FormatFileFactory>(
    output: &mut TaskOutput<F>,
    factory: &OpenFileFactory<F>,
    batch: &RecordBatch,
    reservation: &MemoryReservation,
    pool: &Arc<dyn MemoryPool>,
) -> Result<()> {
    output.write(factory, batch).await?;
    let size = output.memory_size();
    factory.inner.record_memory(size);
    if try_reserve(reservation, pool, size)? && !factory.inner.is_over_ceiling() {
        return Ok(());
    }
    output.wait_for_jobs().await?;
    let size = output.memory_size();
    factory.inner.record_memory(size);
    if reservation.try_resize(size).is_ok()
        && (!factory.inner.is_over_ceiling()
            || output.flushable_size() <= factory.inner.min_flushable_bytes())
    {
        return Ok(());
    }
    output.flush().await?;
    let size = output.memory_size();
    factory.inner.record_memory(size);
    reservation.resize(size);
    Ok(())
}

async fn write_files<B: TaskFactoryBuilder>(
    task: FileWriteTask<B>,
    files: Arc<TaskFiles>,
    mut input: SendableRecordBatchStream,
    reservation: MemoryReservation,
    metrics: FileWriteMetrics,
) -> Result<()> {
    let partition = task.partition;
    let input_schema = input.schema();
    let format_name = task.builder.format_name();
    let (mut output, schema) = if task.partition_columns.is_empty() {
        let output = DirectoryWriter::new(task.table_path.clone());
        (TaskOutput::Directory(output), Arc::clone(&input_schema))
    } else {
        let session_tz = sail_common_datafusion::session::time_zone::spark_session_time_zone(
            task.context.session_config().options(),
        );
        let router = PartitionRouter::try_new(&input_schema, &task.partition_columns, format_name)?
            .with_session_timezone(session_tz);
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
    let pool = Arc::clone(task.context.memory_pool());
    let batch_size = task.context.session_config().batch_size();
    let partitioned = !task.partition_columns.is_empty();
    let skip_partition_columns = match &output {
        TaskOutput::Directory(_) => true,
        TaskOutput::Partitioned(x) => x.is_clustered(),
    };
    let schema_empty = schema.fields().is_empty();
    let inner = task
        .builder
        .build(&input_schema, schema, skip_partition_columns, &metrics)?;
    let rows_not_supported = if schema_empty {
        inner.empty_file_schema_error(partitioned)
    } else {
        None
    };
    let factory = OpenFileFactory {
        files: Arc::clone(&files),
        partition: task.partition,
        file_suffix: task.file_suffix,
        partitioned,
        part_size: task.part_size,
        max_records_per_file: task.max_records_per_file,
        max_file_size: task.max_file_size,
        inner,
    };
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
        && !schema_empty
    {
        output.open(&factory)?;
    }
    output.close(&factory, &reservation, &pool).await?;
    factory.inner.record_memory(0);
    reservation.free();
    files.record_metrics(&metrics);
    Ok(())
}
