// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool};
use datafusion::parquet::errors::{ParquetError, Result};
use datafusion::physical_plan::metrics::Time;
use sail_common::process_memory::available_memory;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

/// The largest size of the input that the jobs of a row group receive at a time.
///
/// A job encodes the values of one column for a whole slab before its thread
/// encodes another column, which is faster than encoding the columns batch
/// by batch, and more so the more values of a column a slab has.
const SLAB_BYTES: usize = 64 * 1024 * 1024;

/// The size of the input that the job of a column receives at a time, which
/// gives the size of a slab for a file with fewer than 64 columns.
/// Arrow 60.2, 24 threads, 48 files of 16 columns: the process used 8.0 GiB
/// with this size and 9.1 GiB with slabs of 64 MiB.
const COLUMN_SLAB_BYTES: usize = 1024 * 1024;

/// The number of jobs that encode at the same time for each thread of the runtime.
/// Arrow 60.2, 24 threads, 48 files of 16 columns: with 64 jobs for each thread,
/// a query of a second session took 1.0 to 1.3 s at the 99th percentile
/// instead of 72 to 81 ms, and the process used 10.7 GiB instead of 8.0 GiB.
const JOBS_PER_THREAD: usize = 1;

/// The number of jobs that may wait for their turn to encode for each job
/// that may encode at the same time. The files start no more jobs while
/// this number of jobs is waiting, so the rows and the column writers
/// of more jobs than that are not kept in memory.
/// Arrow 60.2, 24 threads, 48 files of 16 columns: the process used 8.0 GiB
/// with this limit and 9.6 GiB without it.
const QUEUE_PER_JOB: usize = 1;

/// The smallest row-group byte limit imposed under memory pressure, and the
/// smallest flushable row-group memory that triggers an early row-group flush
/// at the process memory ceiling.
pub(super) const MIN_DYNAMIC_ROW_GROUP_BYTES: usize = 4 * 1024 * 1024;

/// The share of [`available_memory`] shared across active row groups when
/// process writer memory exceeds half of that budget (`available_memory / 24`).
const ROW_GROUP_BUDGET_DIVISOR: u64 = 12;

/// The share of [`available_memory`] above which writer tasks drain queued
/// slabs and, if still above the ceiling, flush open row groups.
const RECLAIM_CEILING_DIVISOR: u64 = 8;

/// The limits that the Parquet files of this process share for encoding:
/// the number of their jobs that encode at the same time, the number of
/// their jobs that wait for that, the size of the input of a job, and the
/// process memory bounds.
#[derive(Debug)]
pub struct EncodeLimits {
    /// The largest size of the input that the jobs of a row group receive at a time.
    slab_bytes: usize,
    /// The size of the input that the job of a column receives at a time.
    column_slab_bytes: usize,
    /// The dynamic row-group byte budget derived from [`available_memory`].
    row_group_budget: usize,
    /// The process writer memory ceiling derived from [`available_memory`].
    reclaim_ceiling: usize,
    /// The memory currently recorded across all active writer tasks of the process.
    used_bytes: AtomicUsize,
    /// The number of files that currently hold an unflushed row group.
    active_files: AtomicUsize,
    /// The jobs of all files that may encode at the same time.
    jobs: Arc<Semaphore>,
    /// The number of the jobs of all files that wait for their turn to encode.
    waiting: AtomicUsize,
    /// The number of waiting jobs at which the files start no more jobs.
    queue: usize,
    /// Wakes a file that waits to start jobs when a job has had its turn.
    turn: Notify,
}

/// Counts a job as waiting for its turn to encode until this is dropped.
pub(super) struct Waiting(Arc<EncodeLimits>);

impl Waiting {
    fn new(limits: &Arc<EncodeLimits>) -> Self {
        limits.waiting.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(limits))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::AcqRel);
        self.0.turn.notify_one();
    }
}

/// Counts a file as holding an active row group until this is dropped.
pub(super) struct ActiveFile(Arc<EncodeLimits>);

impl ActiveFile {
    fn new(limits: &Arc<EncodeLimits>) -> Self {
        limits.active_files.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(limits))
    }
}

impl Drop for ActiveFile {
    fn drop(&mut self) {
        self.0.active_files.fetch_sub(1, Ordering::AcqRel);
    }
}

static PROCESS_LIMITS: OnceLock<Arc<EncodeLimits>> = OnceLock::new();

/// The number of worker threads of the runtime of the caller.
fn runtime_threads() -> usize {
    tokio::runtime::Handle::try_current()
        .map(|x| x.metrics().num_workers())
        .or_else(|_| std::thread::available_parallelism().map(|x| x.get()))
        .unwrap_or(1)
        .max(1)
}

impl EncodeLimits {
    /// Creates the limits of files whose jobs run on the runtime of the caller.
    pub fn new() -> Arc<Self> {
        Self::with_slabs_and_memory(SLAB_BYTES, COLUMN_SLAB_BYTES, available_memory())
    }

    /// Creates the limits of files whose jobs receive input of the given
    /// size at a time, whatever the number of the columns of a file.
    #[cfg(test)]
    pub(super) fn with_slab_bytes(slab_bytes: usize) -> Arc<Self> {
        Self::with_slabs_and_memory(slab_bytes, slab_bytes, available_memory())
    }

    /// Creates the limits of files for a simulated process memory limit.
    #[cfg(test)]
    pub(super) fn with_available_memory(available: Option<u64>) -> Arc<Self> {
        Self::with_slabs_and_memory(SLAB_BYTES, COLUMN_SLAB_BYTES, available)
    }

    fn with_slabs_and_memory(
        slab_bytes: usize,
        column_slab_bytes: usize,
        available: Option<u64>,
    ) -> Arc<Self> {
        let jobs = runtime_threads()
            .saturating_mul(JOBS_PER_THREAD)
            .min(Semaphore::MAX_PERMITS);
        let limit = |divisor: u64| {
            available
                .and_then(|bytes| usize::try_from(bytes / divisor).ok())
                .unwrap_or(usize::MAX)
        };
        Arc::new(Self {
            slab_bytes,
            column_slab_bytes,
            row_group_budget: limit(ROW_GROUP_BUDGET_DIVISOR),
            reclaim_ceiling: limit(RECLAIM_CEILING_DIVISOR),
            used_bytes: AtomicUsize::new(0),
            active_files: AtomicUsize::new(0),
            jobs: Arc::new(Semaphore::new(jobs)),
            waiting: AtomicUsize::new(0),
            queue: jobs.saturating_mul(QUEUE_PER_JOB),
            turn: Notify::new(),
        })
    }

    /// The limits that all files of this process share. The number of jobs
    /// that encode at the same time follows from the number of worker threads
    /// of the runtime that calls this first.
    pub fn of_process() -> Arc<Self> {
        Arc::clone(PROCESS_LIMITS.get_or_init(Self::new))
    }

    /// The size of the input that the jobs of a row group of a file
    /// with the given number of columns receive at a time.
    fn slab_bytes(&self, columns: usize) -> usize {
        self.slab_bytes
            .min(columns.max(1).saturating_mul(self.column_slab_bytes))
    }

    /// The number of jobs that are counted as waiting for their turn to encode.
    #[cfg(test)]
    pub(super) fn waiting_jobs(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// The memory currently recorded across the writer tasks of these limits.
    #[cfg(test)]
    pub(super) fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    /// The number of files currently holding an unflushed row group.
    #[cfg(test)]
    pub(super) fn active_files(&self) -> usize {
        self.active_files.load(Ordering::Acquire)
    }
}

/// What the files of a writer task share for encoding.
pub struct EncodeResources {
    limits: Arc<EncodeLimits>,
    pool: Arc<dyn MemoryPool>,
    reserved: AtomicUsize,
    elapsed_compute: Time,
}

impl Drop for EncodeResources {
    fn drop(&mut self) {
        self.record_memory(0);
    }
}

impl EncodeResources {
    /// Creates the resources of a writer task.
    pub fn new(
        limits: Arc<EncodeLimits>,
        pool: Arc<dyn MemoryPool>,
        elapsed_compute: Time,
    ) -> Self {
        Self {
            limits,
            pool,
            reserved: AtomicUsize::new(0),
            elapsed_compute,
        }
    }

    /// The size of the input that the jobs of a row group of a file
    /// with the given number of columns receive at a time.
    pub(super) fn slab_bytes(&self, columns: usize) -> usize {
        self.limits.slab_bytes(columns)
    }

    /// Marks a file as holding an active row group until the returned guard is dropped.
    pub(super) fn enter_file(&self) -> ActiveFile {
        ActiveFile::new(&self.limits)
    }

    /// Updates the memory recorded for this task in [`EncodeLimits`].
    pub(super) fn record_memory(&self, bytes: usize) {
        let prev = self.reserved.swap(bytes, Ordering::AcqRel);
        if bytes >= prev {
            self.limits
                .used_bytes
                .fetch_add(bytes - prev, Ordering::AcqRel);
        } else {
            self.limits
                .used_bytes
                .fetch_sub(prev - bytes, Ordering::AcqRel);
        }
    }

    /// Whether the memory recorded across the process exceeds the reclaim ceiling.
    pub(super) fn is_over_ceiling(&self) -> bool {
        self.limits.used_bytes.load(Ordering::Acquire) > self.limits.reclaim_ceiling
    }

    /// Returns the dynamic upper bound on the uncompressed input bytes of an
    /// open row group when process memory or the DataFusion memory pool is
    /// under pressure, or `usize::MAX` when unconstrained.
    pub(super) fn file_row_group_bytes(&self) -> usize {
        let active = self.limits.active_files.load(Ordering::Acquire).max(1);
        let os_budget = self.limits.row_group_budget;
        let os_limit = if os_budget < usize::MAX
            && self.limits.used_bytes.load(Ordering::Acquire) >= os_budget / 2
        {
            (os_budget / active).max(MIN_DYNAMIC_ROW_GROUP_BYTES)
        } else {
            usize::MAX
        };
        let pool_limit = match self.pool.memory_limit() {
            MemoryLimit::Finite(limit) if active > 1 && self.pool.reserved() >= limit / 2 => {
                (limit / active).max(MIN_DYNAMIC_ROW_GROUP_BYTES)
            }
            _ => usize::MAX,
        };
        os_limit.min(pool_limit)
    }

    /// Waits while the jobs of the process that wait for their turn to encode
    /// are as many as the queue allows. A file calls this before it starts
    /// jobs: more jobs would not be encoded sooner, and they would keep their
    /// rows and the column writers of their row group in memory while they
    /// wait. The jobs that are waited for need nothing but a thread, so they
    /// have their turn whatever the file that waits does.
    pub(super) async fn admit(&self) {
        loop {
            let turn = self.limits.turn.notified();
            if self.limits.waiting.load(Ordering::Acquire) < self.limits.queue {
                return;
            }
            turn.await;
        }
    }

    /// Counts a job as waiting for its turn to encode, from the time when
    /// the job is created. A job that is created for a column without a job
    /// waits for nothing but its turn, and a file must not start more jobs
    /// before the job is counted, which the task of the job would do only
    /// when a thread runs it.
    pub(super) fn waiting(&self) -> Waiting {
        Waiting::new(&self.limits)
    }

    /// Waits until a job may encode. The job may encode until the returned
    /// value is dropped. A job must not wait for anything but its turn
    /// on a thread while it has the value. The job is counted as waiting
    /// from here on unless it has been counted since it was created.
    pub(super) async fn job(&self, waiting: Option<Waiting>) -> Result<OwnedSemaphorePermit> {
        let _waiting = waiting.unwrap_or_else(|| self.waiting());
        Arc::clone(&self.limits.jobs)
            .acquire_owned()
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))
    }

    /// The time that the task has spent on encoding.
    pub(super) fn elapsed_compute(&self) -> &Time {
        &self.elapsed_compute
    }
}
