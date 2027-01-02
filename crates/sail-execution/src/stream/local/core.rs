// SPDX-License-Identifier: Apache-2.0

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use log::info;
use sail_common::actor::{ActorContext, ActorTimer};
use sail_common::process_memory::available_memory;
use sail_common_datafusion::error::{CommonErrorCause, RemoteError};

use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{
    JobId, TaskKey, TaskKeyDisplay, TaskStreamKey, TaskStreamKeyDisplay, TaskStreamKeySet,
};
use crate::stream::error::TaskStreamError;
use crate::stream::local::memory::MemoryStream;
use crate::stream::local::options::LocalStreamManagerOptions;
use crate::stream::local::queue::{QueueLimit, StreamMemory};
use crate::stream::local::{LocalStreamManager, LocalStreamState, LocalTaskState};
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::TaskStreamSink;
use crate::task_runner::{TaskRunnerActor, TaskRunnerMessage};

/// The share of the memory available to the process that its task streams can hold
/// by default before tasks wait for the readers of their output, as the number that
/// the memory is divided by. The rest is for everything that is not counted: the
/// operators of the tasks, data in transit, the memory that the allocator holds
/// beyond the data of the streams, and other processes in the same container.
const DEFAULT_CEILING_DIVISOR: u64 = 3;

/// Returns the default number of bytes that the task streams of a process can hold
/// before tasks wait for the readers of their output, given the memory available to
/// the process. The task streams are not limited if the memory is not known.
fn default_ceiling(available: Option<u64>) -> usize {
    available.map_or(usize::MAX, |available| {
        usize::try_from(available / DEFAULT_CEILING_DIVISOR).unwrap_or(usize::MAX)
    })
}

/// Returns the number of bytes that the task streams of this process can hold
/// before tasks wait for the readers of their output, given the configured limit.
/// The memory available to the process is read once, when a default is first needed.
fn process_ceiling(limit: usize) -> usize {
    static DEFAULT: OnceLock<usize> = OnceLock::new();
    match limit {
        0 => *DEFAULT.get_or_init(|| {
            let available = available_memory();
            let ceiling = default_ceiling(available);
            match available {
                Some(available) => info!(
                    "task streams can hold {ceiling} bytes before tasks wait for their readers: \
                    1/{DEFAULT_CEILING_DIVISOR} of the {available} bytes of memory of the process"
                ),
                None => info!("task streams are not limited: the memory of the process is unknown"),
            }
            ceiling
        }),
        limit => limit,
    }
}

/// Returns the memory of the task streams of this process that wait at the given
/// ceiling. Memory belongs to a process, so the driver and the workers that run in
/// the same process count their streams together. Only stream managers that are
/// configured with different limits count their streams apart, so that all writers
/// of a memory wait at its ceiling.
fn process_stream_memory(ceiling: usize) -> Arc<StreamMemory> {
    static MEMORY: Mutex<BTreeMap<usize, Arc<StreamMemory>>> = Mutex::new(BTreeMap::new());
    let mut memory = MEMORY.lock().unwrap_or_else(PoisonError::into_inner);
    let memory = memory
        .entry(ceiling)
        .or_insert_with(|| Arc::new(StreamMemory::new(ceiling)));
    memory.clone()
}

fn is_stream_task_pending(tasks: &HashMap<TaskKey, LocalTaskState>, key: &TaskStreamKey) -> bool {
    matches!(
        tasks.get(&TaskKey::from(key.clone())),
        Some(LocalTaskState::Pending { channels }) if key.channel < *channels
    )
}

fn is_stream_task_failed(tasks: &HashMap<TaskKey, LocalTaskState>, key: &TaskStreamKey) -> bool {
    matches!(
        tasks.get(&TaskKey::from(key.clone())),
        Some(LocalTaskState::Failed { channels, .. }) if key.channel < *channels
    )
}

fn retain_task_streams(
    streams: &mut HashMap<TaskStreamKey, LocalStreamState>,
    key: &TaskKey,
    channels: usize,
    mut f: impl FnMut(&TaskStreamKey, &mut LocalStreamState) -> bool,
) {
    if streams.is_empty() || channels == 0 {
        return;
    }
    if channels <= streams.len() {
        for channel in 0..channels {
            let stream_key = key.task_stream_key(channel);
            if let Entry::Occupied(mut entry) = streams.entry(stream_key.clone())
                && !f(&stream_key, entry.get_mut())
            {
                entry.remove();
            }
        }
    } else {
        streams.retain(|stream_key, value| {
            if stream_key.job_id == key.job_id
                && stream_key.stage == key.stage
                && stream_key.partition == key.partition
                && stream_key.attempt == key.attempt
                && stream_key.channel < channels
            {
                f(stream_key, value)
            } else {
                true
            }
        });
    }
}

fn schedule_probe(
    timer: &mut ActorTimer,
    ctx: &mut ActorContext<TaskRunnerActor>,
    key: &TaskStreamKey,
    probe: usize,
    timeout: Duration,
) {
    timer.reset(
        ctx,
        TaskRunnerMessage::ProbePendingLocalStream {
            key: key.clone(),
            probe,
        },
        timeout,
    );
}

impl LocalStreamManager {
    pub fn new(options: LocalStreamManagerOptions) -> Self {
        Self {
            memory: process_stream_memory(process_ceiling(options.task_stream_memory_limit)),
            options,
            streams: HashMap::new(),
            tasks: HashMap::new(),
            cleaned: HashSet::new(),
        }
    }

    pub fn task_stream_creation_timeout(&self) -> Duration {
        self.options.task_stream_creation_timeout
    }

    pub fn register_task(&mut self, key: TaskKey, channels: usize) {
        self.tasks.insert(key, LocalTaskState::Pending { channels });
    }

    pub fn is_task_pending(&self, key: &TaskKey) -> bool {
        matches!(self.tasks.get(key), Some(LocalTaskState::Pending { .. }))
    }

    pub fn unregister_task(&mut self, ctx: &mut ActorContext<TaskRunnerActor>, key: &TaskKey) {
        let Some(LocalTaskState::Pending { channels }) = self.tasks.get(key) else {
            return;
        };
        let channels = *channels;
        self.tasks.remove(key);
        let timeout = self.options.task_stream_creation_timeout;
        retain_task_streams(&mut self.streams, key, channels, |stream_key, value| {
            if let LocalStreamState::Pending {
                waiters,
                probes,
                timer,
            } = value
                && waiters.iter().any(|waiter| !waiter.is_closed())
            {
                *probes += 1;
                schedule_probe(timer, ctx, stream_key, *probes, timeout);
            }
            true
        });
    }

    pub fn fail_task_if_pending(&mut self, key: &TaskKey, cause: CommonErrorCause) {
        let Entry::Occupied(mut entry) = self.tasks.entry(key.clone()) else {
            return;
        };
        let LocalTaskState::Pending { channels } = entry.get() else {
            return;
        };
        let channels = *channels;
        if channels == 0 {
            entry.remove();
            return;
        }
        let cause = TaskStreamError::bound_cause(cause);
        let mut error = None;
        retain_task_streams(&mut self.streams, key, channels, |_, value| {
            if let LocalStreamState::Pending { waiters, .. } = value {
                for waiter in waiters.drain(..) {
                    if !waiter.is_closed() {
                        let err = error
                            .get_or_insert_with(|| TaskStreamError::from(cause.clone()))
                            .clone();
                        let _ = waiter.send(Err(err));
                    }
                }
                false
            } else {
                true
            }
        });
        entry.insert(LocalTaskState::Failed { channels, cause });
    }

    /// Creates the streams for all channels of a task.
    /// The returned sink writes to all of them.
    pub fn create_stream(
        &mut self,
        key: &TaskKey,
        channels: usize,
        replicas: usize,
        bounded: bool,
        schema: SchemaRef,
    ) -> ExecutionResult<Box<dyn TaskStreamSink>> {
        match self.tasks.get(key) {
            Some(LocalTaskState::Failed { cause, .. }) => {
                return Err(ExecutionError::InternalError(format!(
                    "local stream creation has failed for {}: {}",
                    TaskKeyDisplay(key),
                    TaskStreamError::from(cause.clone())
                )));
            }
            Some(LocalTaskState::Pending {
                channels: registered,
            }) if *registered != channels => {
                return Err(ExecutionError::InternalError(format!(
                    "local stream channel count mismatch for {}: expected {registered}, got {channels}",
                    TaskKeyDisplay(key)
                )));
            }
            Some(LocalTaskState::Pending { .. }) | None => {}
        }
        let keys = (0..channels)
            .map(|channel| key.task_stream_key(channel))
            .collect::<Vec<_>>();
        for key in &keys {
            match self.streams.get(key) {
                Some(LocalStreamState::Created { .. }) => {
                    return Err(ExecutionError::InternalError(format!(
                        "local stream {} is already created",
                        TaskStreamKeyDisplay(key)
                    )));
                }
                Some(LocalStreamState::Failed { cause }) => {
                    return Err(ExecutionError::InternalError(format!(
                        "local stream creation has failed for {}: {}",
                        TaskStreamKeyDisplay(key),
                        TaskStreamError::from(cause.clone())
                    )));
                }
                Some(LocalStreamState::Pending { .. }) | None => {}
            }
        }
        self.tasks.remove(key);
        let waiters = keys
            .iter()
            .map(|key| match self.streams.remove(key) {
                Some(LocalStreamState::Pending { waiters, .. }) => waiters,
                _ => vec![],
            })
            .collect();
        // The sink can wait for the readers only if the driver has found that each stream
        // has a single reader that takes the data as it comes. This is not the case for
        // the result of a job, which is read at the pace of the client, when the reader
        // decides which of its inputs it reads next, or when the streams have several
        // replicas, some of which may never be read. Besides, the sink never waits
        // when the streams are created after the streams of the stage have been
        // removed, since nobody may ever read or remove them.
        let bounded = bounded && !self.cleaned.contains(&(key.job_id, key.stage));
        // A writer that waits would check its readers all the time without a delay.
        let stall_timeout = self.options.task_stream_stall_timeout;
        let stall_timeout = stall_timeout.max(Duration::from_secs(1));
        let limit = bounded.then(|| QueueLimit {
            bytes: self.options.shuffle_write_buffer_size,
            stall_timeout,
        });
        let memory = self.memory.clone();
        let (sink, streams) = MemoryStream::create(key, waiters, replicas, limit, memory, schema);
        for (key, stream) in keys.into_iter().zip(streams) {
            self.streams
                .insert(key, LocalStreamState::Created { stream });
        }
        Ok(sink)
    }

    pub fn fetch_stream(
        &mut self,
        ctx: &mut ActorContext<TaskRunnerActor>,
        key: &TaskStreamKey,
    ) -> ExecutionResult<TaskStreamSource> {
        match self.streams.entry(key.clone()) {
            Entry::Occupied(mut entry) => match entry.get_mut() {
                LocalStreamState::Created { stream } => stream.subscribe(),
                LocalStreamState::Pending {
                    waiters,
                    probes,
                    timer,
                } => {
                    // There is no need to probe the pending stream again, unless all
                    // earlier readers have left. The earlier probes are then ignored.
                    if waiters.iter().all(|waiter| waiter.is_closed())
                        && !is_stream_task_pending(&self.tasks, key)
                    {
                        *probes += 1;
                        schedule_probe(
                            timer,
                            ctx,
                            key,
                            *probes,
                            self.options.task_stream_creation_timeout,
                        );
                    }
                    let (waiter, source) = MemoryStream::pending();
                    waiters.push(waiter);
                    Ok(source)
                }
                LocalStreamState::Failed { cause } => {
                    Err(ExecutionError::RemoteError(RemoteError {
                        cause: cause.clone(),
                    }))
                }
            },
            Entry::Vacant(entry) => {
                let mut timer = ActorTimer::default();
                let probes = match self.tasks.get(&TaskKey::from(key.clone())) {
                    Some(LocalTaskState::Failed { channels, cause }) if key.channel < *channels => {
                        return Err(ExecutionError::RemoteError(RemoteError {
                            cause: cause.clone(),
                        }));
                    }
                    Some(LocalTaskState::Pending { channels }) if key.channel < *channels => 0,
                    _ => {
                        schedule_probe(
                            &mut timer,
                            ctx,
                            key,
                            1,
                            self.options.task_stream_creation_timeout,
                        );
                        1
                    }
                };
                let (waiter, source) = MemoryStream::pending();
                entry.insert(LocalStreamState::Pending {
                    waiters: vec![waiter],
                    probes,
                    timer,
                });
                Ok(source)
            }
        }
    }

    /// Fetches several streams for one reader, which reads them in arbitrary order.
    /// Each stream is fetched on its own, so a stream that is not created yet does not
    /// delay the others. If one of the streams cannot be fetched, the reader gets the
    /// error of the first such stream. All the other streams are still fetched, so
    /// that the reader gives up its place in each of them, and the tasks that write
    /// them learn that it does not read them. A reader that releases the streams
    /// gives up its place in each of them and gets no data.
    pub fn fetch_streams(
        &mut self,
        ctx: &mut ActorContext<TaskRunnerActor>,
        keys: &TaskStreamKeySet,
    ) -> ExecutionResult<TaskStreamSource> {
        if keys.release {
            for key in keys.keys() {
                self.release_stream(key);
            }
            return Ok(Box::pin(futures::stream::empty()));
        }
        let mut sources = vec![];
        let mut error = None;
        for key in keys.keys() {
            match self.fetch_stream(ctx, &key) {
                Ok(source) => sources.push(source),
                Err(e) => error = error.or(Some(e)),
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        if sources.len() == 1 {
            return Ok(sources.swap_remove(0));
        }
        Ok(Box::pin(futures::stream::select_all(sources)))
    }

    /// Gives up the place of a reader in a stream. The task that writes the stream
    /// learns so at once, or when it creates the stream. A stream that is not created
    /// yet is not probed, since the reader does not wait for it.
    fn release_stream(&mut self, key: TaskStreamKey) {
        match self.streams.entry(key) {
            Entry::Occupied(mut entry) => match entry.get_mut() {
                LocalStreamState::Created { stream } => {
                    let _ = stream.subscribe();
                }
                LocalStreamState::Pending { waiters, .. } => {
                    // The reader of this source has left.
                    let (waiter, _) = MemoryStream::pending();
                    waiters.push(waiter);
                }
                LocalStreamState::Failed { .. } => {}
            },
            Entry::Vacant(entry) => {
                if is_stream_task_failed(&self.tasks, entry.key()) {
                    return;
                }
                // The reader of this source has left.
                let (waiter, _) = MemoryStream::pending();
                entry.insert(LocalStreamState::Pending {
                    waiters: vec![waiter],
                    probes: 0,
                    timer: ActorTimer::default(),
                });
            }
        }
    }

    pub fn remove_streams(&mut self, job_id: JobId, stage: Option<usize>) {
        if let Some(stage) = stage {
            // The readers that have requested a stream before its creation are kept.
            // If they have left, their replicas are closed when the stream is created.
            self.streams.retain(|key, value| {
                key.job_id != job_id
                    || key.stage != stage
                    || matches!(value, LocalStreamState::Pending { .. })
            });
            self.tasks.retain(|key, state| {
                key.job_id != job_id
                    || key.stage != stage
                    || matches!(state, LocalTaskState::Pending { .. })
            });
            self.cleaned.insert((job_id, stage));
        } else {
            self.streams.retain(|key, _| key.job_id != job_id);
            self.tasks.retain(|key, _| key.job_id != job_id);
            self.cleaned.retain(|(id, _)| *id != job_id);
        }
    }

    /// Fails a stream that is not created yet, for the given probe of the stream.
    pub fn fail_stream_if_pending(&mut self, key: &TaskStreamKey, probe: usize) {
        if is_stream_task_pending(&self.tasks, key) {
            return;
        }
        let Some(value) = self.streams.get_mut(key) else {
            return;
        };
        if let LocalStreamState::Pending {
            waiters, probes, ..
        } = value
        {
            // Readers that have left do not need the stream. Their replicas are closed
            // when the stream is created, which can happen at any later time.
            // A probe that was scheduled for them does not count for later readers.
            if *probes != probe || waiters.iter().all(|waiter| waiter.is_closed()) {
                return;
            }
            let message = "local stream is not created within the expected time".to_string();
            let cause = CommonErrorCause::Execution(message);
            let mut error = None;
            for waiter in waiters.drain(..) {
                if !waiter.is_closed() {
                    let err = error
                        .get_or_insert_with(|| TaskStreamError::from(cause.clone()))
                        .clone();
                    let _ = waiter.send(Err(err));
                }
            }
            *value = LocalStreamState::Failed { cause };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::arrow::error::ArrowError;
    use datafusion::common::DataFusionError;
    use datafusion::prelude::SessionContext;
    use futures::{FutureExt, StreamExt};
    use sail_common::actor::ActorSystem;
    use sail_common::config::AppConfig;
    use sail_common::runtime::RuntimeHandle;
    use sail_common_datafusion::error::PythonErrorCause;
    use sail_python_udf::error::PyErrExtractor;

    use super::*;
    use crate::stream::error::MAX_STATUS_CAUSE_JSON_BYTES;
    use crate::stream::writer::TaskStreamWriteState;
    use crate::test_utils::test_task_runner;
    use crate::worker::WorkerOptions;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// Creates a manager whose sinks can always queue one byte, and wait beyond
    /// that when the task streams hold the given number of bytes.
    fn manager_with_memory_limit(
        limit: usize,
    ) -> Result<LocalStreamManager, Box<dyn std::error::Error>> {
        let runtime = RuntimeHandle::current();
        let mut config = AppConfig::load()?;
        config.cluster.shuffle_write_buffer_size = 1;
        config.cluster.task_stream_memory_limit = limit;
        let options = WorkerOptions::new(&config, runtime, SessionContext::new());
        Ok(separate_memory(LocalStreamManager::new((&options).into())))
    }

    /// Gives the manager a memory of its own with the ceiling that it is configured
    /// with, since the tests do not count their streams together.
    fn separate_memory(mut manager: LocalStreamManager) -> LocalStreamManager {
        manager.memory = Arc::new(StreamMemory::new(manager.memory.ceiling()));
        manager
    }

    /// Creates a manager whose sinks wait when their streams have one byte.
    fn manager() -> Result<LocalStreamManager, Box<dyn std::error::Error>> {
        manager_with_memory_limit(1)
    }

    fn task_key(partition: usize) -> TaskKey {
        TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition,
            attempt: 0,
        }
    }

    /// Creates a batch with one row and no columns.
    fn batch() -> Result<RecordBatch, ArrowError> {
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)
    }

    /// Writes more batches than a sink that waits for readers would accept.
    fn write_without_waiting(sink: &mut Box<dyn TaskStreamSink>) -> Result<bool, ArrowError> {
        for _ in 0..10 {
            let state = sink.write(vec![Some(batch()?)]).now_or_never();
            if !matches!(state, Some(Ok(TaskStreamWriteState::Active))) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Adds a reader for a stream that has not been created, as `fetch_stream` does.
    fn fetch_pending(manager: &mut LocalStreamManager, key: TaskStreamKey) -> TaskStreamSource {
        let (waiter, source) = MemoryStream::pending();
        manager.streams.insert(
            key,
            LocalStreamState::Pending {
                waiters: vec![waiter],
                probes: 1,
                timer: ActorTimer::default(),
            },
        );
        source
    }

    #[tokio::test]
    async fn streams_created_after_stage_cleanup_never_wait() -> TestResult {
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        // Nobody may ever read or remove the streams of this task, since the cleanup
        // of its stage has already happened. This also applies to later attempts.
        let key = TaskKey {
            attempt: 1,
            ..task_key(0)
        };
        manager.remove_streams(key.job_id, Some(key.stage));
        let mut sink = manager.create_stream(&key, 1, 1, true, schema.clone())?;
        assert!(write_without_waiting(&mut sink)?);
        assert!(matches!(sink.commit().now_or_never(), Some(Ok(()))));

        // The streams are not closed, so that a reader that does come gets all the data.
        let Some(LocalStreamState::Created { stream }) =
            manager.streams.get_mut(&key.task_stream_key(0))
        else {
            return Err("the stream is not created".into());
        };
        let mut reader = stream.subscribe()?;
        for _ in 0..10 {
            assert!(matches!(reader.next().await, Some(Ok(_))));
        }
        assert!(reader.next().await.is_none());

        // The other stages of the job are not affected.
        let other = TaskKey {
            stage: key.stage + 1,
            ..key.clone()
        };
        let mut sink = manager.create_stream(&other, 1, 1, true, schema.clone())?;
        assert!(!write_without_waiting(&mut sink)?);

        // The cleanup of the job ends the special case for its stages.
        manager.remove_streams(key.job_id, None);
        assert!(manager.cleaned.is_empty());
        let mut sink = manager.create_stream(&key, 1, 1, true, schema)?;
        assert!(!write_without_waiting(&mut sink)?);
        Ok(())
    }

    #[tokio::test]
    async fn streams_wait_only_when_bounded() -> TestResult {
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());
        let mut sink = manager.create_stream(&task_key(0), 1, 1, false, schema.clone())?;
        assert!(write_without_waiting(&mut sink)?);
        let mut sink = manager.create_stream(&task_key(1), 1, 1, true, schema)?;
        assert!(!write_without_waiting(&mut sink)?);
        Ok(())
    }

    #[tokio::test]
    async fn streams_wait_only_at_the_memory_limit() -> TestResult {
        let schema = Arc::new(Schema::empty());
        let mut manager = manager_with_memory_limit(0)?;
        let mut sink = manager.create_stream(&task_key(0), 1, 1, true, schema.clone())?;
        assert!(write_without_waiting(&mut sink)?);
        // Each batch counts as one byte.
        let mut manager = manager_with_memory_limit(10)?;
        let mut sink = manager.create_stream(&task_key(0), 1, 1, true, schema.clone())?;
        assert!(write_without_waiting(&mut sink)?);
        let mut manager = manager_with_memory_limit(9)?;
        let mut sink = manager.create_stream(&task_key(0), 1, 1, true, schema)?;
        assert!(!write_without_waiting(&mut sink)?);
        Ok(())
    }

    /// Returns how long a sink waits for a reader that takes nothing while another
    /// reader waits for data, with the given stall timeout in the configuration.
    async fn stall_time(configured: u64) -> Result<Duration, Box<dyn std::error::Error>> {
        let runtime = RuntimeHandle::current();
        let mut config = AppConfig::load()?;
        config.cluster.shuffle_write_buffer_size = 1;
        config.cluster.task_stream_memory_limit = 1;
        config.cluster.task_stream_stall_timeout_secs = configured;
        let options = WorkerOptions::new(&config, runtime, SessionContext::new());
        let mut manager = separate_memory(LocalStreamManager::new((&options).into()));
        let key = task_key(0);
        let mut sink = manager.create_stream(&key, 2, 1, true, Arc::new(Schema::empty()))?;
        let mut readers = vec![];
        for channel in 0..2 {
            let Some(LocalStreamState::Created { stream }) =
                manager.streams.get_mut(&key.task_stream_key(channel))
            else {
                return Err("the stream is not created".into());
            };
            readers.push(stream.subscribe()?);
        }
        // One reader waits for data, while the other one does not take its data.
        assert!(futures::poll!(readers[1].next()).is_pending());
        let state = sink.write(vec![Some(batch()?), None]).now_or_never();
        assert!(matches!(state, Some(Ok(TaskStreamWriteState::Active))));
        let start = tokio::time::Instant::now();
        let state = sink.write(vec![Some(batch()?), None]).await?;
        assert_eq!(state, TaskStreamWriteState::Active);
        Ok(start.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn sink_stops_waiting_after_the_configured_stall_timeout() -> TestResult {
        let elapsed = stall_time(2).await?;
        assert!(Duration::from_secs(2) <= elapsed && elapsed < Duration::from_secs(3));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn sink_stops_waiting_after_one_second_when_the_stall_timeout_is_zero() -> TestResult {
        let elapsed = stall_time(0).await?;
        assert!(Duration::from_secs(1) <= elapsed && elapsed < Duration::from_secs(2));
        Ok(())
    }

    #[test]
    fn default_memory_limit_is_a_share_of_the_memory_of_the_process() -> TestResult {
        let available = 64 << 30;
        let ceiling = u64::try_from(default_ceiling(Some(available)))?;
        assert!(0 < ceiling && ceiling < available);
        assert_eq!(ceiling, available / DEFAULT_CEILING_DIVISOR);
        assert_eq!(default_ceiling(None), usize::MAX);
        Ok(())
    }

    #[test]
    fn memory_is_shared_by_the_managers_with_the_same_limit() {
        let memory = process_stream_memory(12345);
        assert_eq!(memory.ceiling(), 12345);
        assert!(Arc::ptr_eq(&memory, &process_stream_memory(12345)));
        assert!(!Arc::ptr_eq(&memory, &process_stream_memory(12346)));
    }

    #[tokio::test]
    async fn memory_limit_is_the_configured_number_or_the_default() -> TestResult {
        for limit in [1, 1 << 20] {
            assert_eq!(manager_with_memory_limit(limit)?.memory.ceiling(), limit);
        }
        // The memory of the process is known on these systems.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        assert!(manager_with_memory_limit(0)?.memory.ceiling() < usize::MAX);
        Ok(())
    }

    #[tokio::test]
    async fn stage_cleanup_closes_streams_for_readers_that_have_left() -> TestResult {
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        // The stream exists when the cleanup happens.
        let key = task_key(0);
        let mut sink = manager.create_stream(&key, 1, 1, true, schema.clone())?;
        manager.remove_streams(key.job_id, Some(key.stage));
        let state = sink.write(vec![Some(batch()?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);

        // The stream is created after the cleanup. Its reader has requested it and left.
        let key = task_key(1);
        drop(fetch_pending(&mut manager, key.task_stream_key(0)));
        manager.remove_streams(key.job_id, Some(key.stage));
        let mut sink = manager.create_stream(&key, 1, 1, true, schema.clone())?;
        let state = sink.write(vec![Some(batch()?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);

        // A reader that is still waiting for the stream gets its data.
        let key = task_key(2);
        let mut reader = fetch_pending(&mut manager, key.task_stream_key(0));
        manager.remove_streams(key.job_id, Some(key.stage));
        let mut sink = manager.create_stream(&key, 1, 1, true, schema)?;
        let state = sink.write(vec![Some(batch()?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Active);
        sink.commit().await?;
        assert!(matches!(reader.next().await, Some(Ok(_))));
        assert!(reader.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn creation_timeout_ignores_readers_that_have_left() -> TestResult {
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        // The reader leaves before the stream is created. The stream can still be
        // created later, and the replica for that reader is closed.
        let key = task_key(0);
        drop(fetch_pending(&mut manager, key.task_stream_key(0)));
        manager.fail_stream_if_pending(&key.task_stream_key(0), 1);
        let mut sink = manager.create_stream(&key, 1, 1, true, schema.clone())?;
        let state = sink.write(vec![Some(batch()?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);

        // A reader that is still waiting gets the error, and the stream cannot be created.
        let key = task_key(1);
        let mut reader = fetch_pending(&mut manager, key.task_stream_key(0));
        manager.fail_stream_if_pending(&key.task_stream_key(0), 1);
        assert!(matches!(reader.next().await, Some(Err(_))));
        assert!(reader.next().await.is_none());
        assert!(manager.create_stream(&key, 1, 1, true, schema).is_err());
        Ok(())
    }

    async fn assert_creation_timeout(reader: &mut TaskStreamSource) -> TestResult {
        let Some(Err(error)) = reader.next().await else {
            return Err("expected stream creation timeout error".into());
        };
        assert!(
            error
                .to_string()
                .contains("local stream is not created within the expected time")
        );
        Ok(())
    }

    #[tokio::test]
    async fn register_task_suppresses_creation_timeout_and_create_stream_wakes_waiters()
    -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        // Case 1: `fetch_stream` arrives before `register_task`.
        let key_before = task_key(0);
        let stream_before = key_before.task_stream_key(0);
        let mut reader_before = manager.fetch_stream(&mut ctx, &stream_before)?;
        assert!(matches!(
            manager.streams.get(&stream_before),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));
        manager.register_task(key_before.clone(), 2);
        assert!(manager.is_task_pending(&key_before));
        manager.fail_stream_if_pending(&stream_before, 1);
        assert!(matches!(
            manager.streams.get(&stream_before),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));
        assert!(futures::poll!(reader_before.next()).is_pending());

        let mut sink_before = manager.create_stream(&key_before, 2, 1, false, schema.clone())?;
        assert!(!manager.is_task_pending(&key_before));
        sink_before.write(vec![Some(batch()?), None]).await?;
        sink_before.commit().await?;
        assert!(matches!(reader_before.next().await, Some(Ok(_))));
        assert!(reader_before.next().await.is_none());

        // Case 2: `fetch_stream` arrives after `register_task`.
        let key_after = task_key(1);
        let stream_after = key_after.task_stream_key(0);
        manager.register_task(key_after.clone(), 2);
        let mut reader_after = manager.fetch_stream(&mut ctx, &stream_after)?;
        assert!(matches!(
            manager.streams.get(&stream_after),
            Some(LocalStreamState::Pending { probes: 0, .. })
        ));
        manager.fail_stream_if_pending(&stream_after, 0);
        manager.fail_stream_if_pending(&stream_after, 1);
        assert!(futures::poll!(reader_after.next()).is_pending());

        let mut sink_after = manager.create_stream(&key_after, 2, 1, false, schema)?;
        assert!(!manager.is_task_pending(&key_after));
        sink_after.write(vec![Some(batch()?), None]).await?;
        sink_after.commit().await?;
        assert!(matches!(reader_after.next().await, Some(Ok(_))));
        assert!(reader_after.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn unregister_task_rearms_active_waiters_and_handles_large_channel_counts() -> TestResult
    {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        // Case 1: `channels <= streams.len()`, active waiter + closed-only waiter.
        let key = task_key(0);
        let sk0 = key.task_stream_key(0);
        let sk1 = key.task_stream_key(1);
        let mut active_reader = manager.fetch_stream(&mut ctx, &sk0)?;
        manager.register_task(key.clone(), 2);
        let dropped_reader = manager.fetch_stream(&mut ctx, &sk1)?;
        drop(dropped_reader);
        // Add an unrelated entry so `channels <= self.streams.len()`.
        let _unrelated = manager.fetch_stream(&mut ctx, &task_key(99).task_stream_key(0))?;
        assert!(2 <= manager.streams.len());

        manager.unregister_task(&mut ctx, &key);
        assert!(!manager.is_task_pending(&key));
        assert!(matches!(
            manager.streams.get(&sk0),
            Some(LocalStreamState::Pending { probes: 2, .. })
        ));
        // Closed-only waiter must not be re-armed.
        assert!(matches!(
            manager.streams.get(&sk1),
            Some(LocalStreamState::Pending { probes: 0, .. })
        ));
        // Stale pre-admission probe 1 is ignored; probe 2 fires.
        manager.fail_stream_if_pending(&sk0, 1);
        assert!(futures::poll!(active_reader.next()).is_pending());
        manager.fail_stream_if_pending(&sk0, 2);
        assert_creation_timeout(&mut active_reader).await?;

        // Case 2: `channels > streams.len()`, including `usize::MAX` without hanging.
        let huge_key = task_key(1);
        let huge_sk = huge_key.task_stream_key(7);
        manager.register_task(huge_key.clone(), usize::MAX);
        let mut huge_reader = manager.fetch_stream(&mut ctx, &huge_sk)?;
        assert!(matches!(
            manager.streams.get(&huge_sk),
            Some(LocalStreamState::Pending { probes: 0, .. })
        ));
        manager.unregister_task(&mut ctx, &huge_key);
        assert!(!manager.is_task_pending(&huge_key));
        assert!(matches!(
            manager.streams.get(&huge_sk),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));
        manager.fail_stream_if_pending(&huge_sk, 0);
        assert!(futures::poll!(huge_reader.next()).is_pending());
        manager.fail_stream_if_pending(&huge_sk, 1);
        assert_creation_timeout(&mut huge_reader).await?;

        // Case 3: `channels == 0` clears pending task state cleanly.
        let zero_key = task_key(2);
        manager.register_task(zero_key.clone(), 0);
        manager.unregister_task(&mut ctx, &zero_key);
        assert!(!manager.is_task_pending(&zero_key));
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_propagates_exact_cause_and_is_noop_after_transition() -> TestResult
    {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        let key = task_key(0);
        manager.register_task(key.clone(), 2);
        let sk0 = key.task_stream_key(0);
        let sk1 = key.task_stream_key(1);
        let mut reader0 = manager.fetch_stream(&mut ctx, &sk0)?;
        let mut reader1 = manager.fetch_stream(&mut ctx, &sk1)?;

        let cause = CommonErrorCause::CommitStateUnknown("ambiguous commit".into());
        manager.fail_task_if_pending(&key, cause);
        assert!(!manager.is_task_pending(&key));

        for reader in [&mut reader0, &mut reader1] {
            let Some(Err(error)) = reader.next().await else {
                return Err("waiting reader must wake with exact cause".into());
            };
            let extracted = CommonErrorCause::from(error);
            assert!(!extracted.is_retryable());
            assert!(matches!(
                extracted,
                CommonErrorCause::CommitStateUnknown(ref message)
                    if message == "ambiguous commit"
            ));
            assert!(reader.next().await.is_none());
        }
        assert!(!manager.streams.contains_key(&sk0));
        assert!(!manager.streams.contains_key(&sk1));
        assert!(matches!(
            manager.tasks.get(&key),
            Some(LocalTaskState::Failed {
                channels: 2,
                cause: CommonErrorCause::CommitStateUnknown(message),
            }) if message == "ambiguous commit"
        ));
        let Err(fetch_err) = manager.fetch_stream(&mut ctx, &sk0) else {
            return Err("late fetch_stream on failed stream must return Err".into());
        };
        assert!(matches!(
            &fetch_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitStateUnknown(message)
            }) if message == "ambiguous commit"
        ));
        let extracted = CommonErrorCause::new::<PyErrExtractor>(&fetch_err);
        assert!(!extracted.is_retryable());
        assert!(matches!(
            extracted,
            CommonErrorCause::CommitStateUnknown(ref message) if message == "ambiguous commit"
        ));
        let wrapped = DataFusionError::External(Box::new(fetch_err));
        let extracted = CommonErrorCause::new::<PyErrExtractor>(&wrapped);
        assert!(!extracted.is_retryable());
        assert!(matches!(
            extracted,
            CommonErrorCause::CommitStateUnknown(ref message) if message == "ambiguous commit"
        ));

        // Multi-stream `fetch_streams` returns the exact `RemoteError` while still releasing
        // healthy sibling streams so their writers observe `Closed`.
        let sibling_key = task_key(4);
        let mut sibling_sink = manager.create_stream(&sibling_key, 1, 1, false, schema.clone())?;
        let multi_keys = TaskStreamKeySet {
            job_id: JobId::from(1),
            stage: 0,
            tasks: vec![(0, 0), (4, 0)],
            channels: vec![0],
            release: false,
        };
        let Err(multi_err) = manager.fetch_streams(&mut ctx, &multi_keys) else {
            return Err("fetch_streams with a failed stream must return Err".into());
        };
        assert!(matches!(
            multi_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitStateUnknown(ref message)
            }) if message == "ambiguous commit"
        ));
        assert_eq!(
            sibling_sink.write(vec![Some(batch()?)]).await?,
            TaskStreamWriteState::Closed
        );

        // Also handles `channels = usize::MAX` without hanging.
        let huge_key = task_key(3);
        let huge_sk = huge_key.task_stream_key(42);
        manager.register_task(huge_key.clone(), usize::MAX);
        let mut huge_reader = manager.fetch_stream(&mut ctx, &huge_sk)?;
        manager.fail_task_if_pending(&huge_key, CommonErrorCause::Execution("boom".into()));
        let Some(Err(error)) = huge_reader.next().await else {
            return Err("huge-channel reader must wake on fail_task_if_pending".into());
        };
        assert!(error.to_string().contains("boom"));

        // No-op after `create_stream`.
        let created_key = task_key(1);
        manager.register_task(created_key.clone(), 1);
        let mut created_reader = manager.fetch_stream(&mut ctx, &created_key.task_stream_key(0))?;
        let mut sink = manager.create_stream(&created_key, 1, 1, false, schema)?;
        manager.fail_task_if_pending(&created_key, CommonErrorCause::Execution("late".into()));
        sink.write(vec![Some(batch()?)]).await?;
        sink.commit().await?;
        assert!(matches!(created_reader.next().await, Some(Ok(_))));
        assert!(created_reader.next().await.is_none());

        // No-op after `unregister_task`.
        let unreg_key = task_key(2);
        manager.register_task(unreg_key.clone(), 1);
        let mut unreg_reader = manager.fetch_stream(&mut ctx, &unreg_key.task_stream_key(0))?;
        manager.unregister_task(&mut ctx, &unreg_key);
        manager.fail_task_if_pending(&unreg_key, CommonErrorCause::Execution("late".into()));
        assert!(matches!(
            manager.streams.get(&unreg_key.task_stream_key(0)),
            Some(LocalStreamState::Pending { .. })
        ));
        assert!(futures::poll!(unreg_reader.next()).is_pending());
        Ok(())
    }

    #[tokio::test]
    async fn create_stream_rejects_channel_count_mismatch_and_keeps_task_pending() -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        let key = task_key(0);
        manager.register_task(key.clone(), 2);
        let mut reader0 = manager.fetch_stream(&mut ctx, &key.task_stream_key(0))?;
        let mut reader1 = manager.fetch_stream(&mut ctx, &key.task_stream_key(1))?;

        let result = manager.create_stream(&key, 3, 1, false, schema);
        let Err(ExecutionError::InternalError(message)) = result else {
            return Err("expected channel count mismatch error".into());
        };
        assert!(message.contains("channel count mismatch"));
        assert!(manager.is_task_pending(&key));
        assert!(futures::poll!(reader0.next()).is_pending());
        assert!(futures::poll!(reader1.next()).is_pending());

        // Because the task stayed pending, failing the task wakes all registered channels.
        manager.fail_task_if_pending(&key, CommonErrorCause::Execution("producer failed".into()));
        for reader in [&mut reader0, &mut reader1] {
            let Some(Err(error)) = reader.next().await else {
                return Err("reader must wake after channel-count mismatch failure".into());
            };
            assert!(error.to_string().contains("producer failed"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn out_of_bounds_channel_is_not_exempt_from_creation_timeout() -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        // Out-of-bounds fetch before `register_task`.
        let key_before = task_key(0);
        let oob_before = key_before.task_stream_key(2);
        let mut reader_before = manager.fetch_stream(&mut ctx, &oob_before)?;
        manager.register_task(key_before, 2);
        manager.fail_stream_if_pending(&oob_before, 1);
        assert_creation_timeout(&mut reader_before).await?;

        // Out-of-bounds fetch after `register_task`.
        let key_after = task_key(1);
        let oob_after = key_after.task_stream_key(2);
        manager.register_task(key_after, 2);
        let mut reader_after = manager.fetch_stream(&mut ctx, &oob_after)?;
        assert!(matches!(
            manager.streams.get(&oob_after),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));
        manager.fail_stream_if_pending(&oob_after, 1);
        assert_creation_timeout(&mut reader_after).await?;
        Ok(())
    }

    #[tokio::test]
    async fn waiter_turnover_race_invalidates_stale_probes_and_rearms_on_unregister() -> TestResult
    {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let key = task_key(0);
        let sk = key.task_stream_key(0);

        // Waiter 1 arrives pre-admission (probe 1), then task is admitted.
        let waiter1 = manager.fetch_stream(&mut ctx, &sk)?;
        assert!(matches!(
            manager.streams.get(&sk),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));
        manager.register_task(key.clone(), 1);

        // Waiter 1 leaves and waiter 2 joins while task is pending (probes stays 1, no timer).
        drop(waiter1);
        let mut waiter2 = manager.fetch_stream(&mut ctx, &sk)?;
        assert!(matches!(
            manager.streams.get(&sk),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));

        // Task unregisters -> re-arms probe 2; stale probe 1 must be ignored.
        manager.unregister_task(&mut ctx, &key);
        assert!(matches!(
            manager.streams.get(&sk),
            Some(LocalStreamState::Pending { probes: 2, .. })
        ));
        manager.fail_stream_if_pending(&sk, 1);
        assert!(futures::poll!(waiter2.next()).is_pending());

        manager.fail_stream_if_pending(&sk, 2);
        assert_creation_timeout(&mut waiter2).await?;
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_retains_cause_for_unfetched_channels_and_preserves_oob_timeout()
    -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let key = task_key(0);
        let sk0 = key.task_stream_key(0);
        let sk1 = key.task_stream_key(1);
        let oob = key.task_stream_key(2);
        manager.register_task(key.clone(), 2);
        let mut reader0 = manager.fetch_stream(&mut ctx, &sk0)?;

        let cause = CommonErrorCause::CommitStateUnknown("ambiguous commit".into());
        manager.fail_task_if_pending(&key, cause);
        assert!(!manager.streams.contains_key(&sk0));
        assert!(!manager.streams.contains_key(&sk1));

        let Some(Err(error)) = reader0.next().await else {
            return Err("channel 0 reader must wake with exact cause".into());
        };
        assert!(matches!(
            CommonErrorCause::from(error),
            CommonErrorCause::CommitStateUnknown(ref message) if message == "ambiguous commit"
        ));
        assert!(reader0.next().await.is_none());

        // Unseen channel 1 returns the exact `RemoteError` without inserting into `self.streams`.
        let Err(fetch_err) = manager.fetch_stream(&mut ctx, &sk1) else {
            return Err("fetch_stream on unseen channel 1 must return Err".into());
        };
        assert!(matches!(
            fetch_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitStateUnknown(ref message),
            }) if message == "ambiguous commit"
        ));
        assert!(!manager.streams.contains_key(&sk1));

        // Out-of-bounds channel 2 still enters `Pending` and hits creation timeout.
        let mut oob_reader = manager.fetch_stream(&mut ctx, &oob)?;
        assert!(matches!(
            manager.streams.get(&oob),
            Some(LocalStreamState::Pending { probes: 1, .. })
        ));
        manager.fail_stream_if_pending(&oob, 1);
        assert_creation_timeout(&mut oob_reader).await?;
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_with_no_prior_fetches_propagates_to_fetch_and_blocks_create()
    -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;
        let schema = Arc::new(Schema::empty());

        let key = task_key(0);
        let sk0 = key.task_stream_key(0);
        manager.register_task(key.clone(), 1);
        manager.fail_task_if_pending(
            &key,
            CommonErrorCause::CommitRequiresReplanning("stale plan".into()),
        );
        assert!(!manager.is_task_pending(&key));
        assert!(!manager.streams.contains_key(&sk0));

        // Single-stream fetch fails immediately with exact `RemoteError`.
        let Err(fetch_err) = manager.fetch_stream(&mut ctx, &sk0) else {
            return Err("fetch_stream on fast-failed task must return Err".into());
        };
        assert!(matches!(
            fetch_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitRequiresReplanning(ref message),
            }) if message == "stale plan"
        ));
        assert!(!manager.streams.contains_key(&sk0));

        // Grouped `fetch_streams` with a healthy sibling fails with exact `RemoteError`
        // and closes the healthy sibling stream.
        let sibling_key = task_key(1);
        let mut sibling_sink = manager.create_stream(&sibling_key, 1, 1, false, schema.clone())?;
        let multi_keys = TaskStreamKeySet {
            job_id: JobId::from(1),
            stage: 0,
            tasks: vec![(0, 0), (1, 0)],
            channels: vec![0],
            release: false,
        };
        let Err(multi_err) = manager.fetch_streams(&mut ctx, &multi_keys) else {
            return Err("fetch_streams with fast-failed task must return Err".into());
        };
        assert!(matches!(
            multi_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitRequiresReplanning(ref message),
            }) if message == "stale plan"
        ));
        assert_eq!(
            sibling_sink.write(vec![Some(batch()?)]).await?,
            TaskStreamWriteState::Closed
        );

        // Late `create_stream` is rejected because the task already failed.
        let Err(ExecutionError::InternalError(message)) =
            manager.create_stream(&key, 1, 1, false, schema)
        else {
            return Err("create_stream on failed task must return InternalError".into());
        };
        assert!(message.contains("local stream creation has failed"));
        assert!(message.contains("stale plan"));
        Ok(())
    }

    #[tokio::test]
    async fn release_stream_on_unseen_failed_task_channel_does_not_shadow_later_fetch() -> TestResult
    {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let key = task_key(0);
        let sk1 = key.task_stream_key(1);
        manager.register_task(key.clone(), 2);
        manager.fail_task_if_pending(
            &key,
            CommonErrorCause::CommitStateUnknown("failed before release".into()),
        );

        let release_keys = TaskStreamKeySet {
            job_id: JobId::from(1),
            stage: 0,
            tasks: vec![(0, 0)],
            channels: vec![1],
            release: true,
        };
        let mut released = manager.fetch_streams(&mut ctx, &release_keys)?;
        assert!(released.next().await.is_none());
        assert!(!manager.streams.contains_key(&sk1));

        // A second replica fetching channel 1 still observes the exact `RemoteError`.
        let Err(fetch_err) = manager.fetch_stream(&mut ctx, &sk1) else {
            return Err("fetch_stream after release on failed task must return Err".into());
        };
        assert!(matches!(
            fetch_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitStateUnknown(ref message),
            }) if message == "failed before release"
        ));
        assert!(!manager.streams.contains_key(&sk1));
        Ok(())
    }

    #[tokio::test]
    async fn unregister_task_after_fail_task_if_pending_preserves_failed_cause() -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let key = task_key(0);
        let sk1 = key.task_stream_key(1);
        manager.register_task(key.clone(), 2);
        manager.fail_task_if_pending(
            &key,
            CommonErrorCause::CommitStateUnknown("original cause".into()),
        );

        // Late `unregister_task` or duplicate `fail_task_if_pending` must not erase or overwrite.
        manager.unregister_task(&mut ctx, &key);
        manager.fail_task_if_pending(&key, CommonErrorCause::Execution("second cause".into()));

        let Err(fetch_err) = manager.fetch_stream(&mut ctx, &sk1) else {
            return Err("fetch_stream after unregister_task on failed task must return Err".into());
        };
        assert!(matches!(
            fetch_err,
            ExecutionError::RemoteError(RemoteError {
                cause: CommonErrorCause::CommitStateUnknown(ref message),
            }) if message == "original cause"
        ));
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_does_not_retain_zero_channel_tasks() -> TestResult {
        let mut manager = manager()?;
        let zero_key = task_key(0);
        manager.register_task(zero_key.clone(), 0);
        manager.fail_task_if_pending(&zero_key, CommonErrorCause::Execution("zero".into()));
        assert!(!manager.tasks.contains_key(&zero_key));
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_preserves_preadmission_failed_channel_while_failing_others()
    -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let key = task_key(0);
        let sk0 = key.task_stream_key(0);
        let sk1 = key.task_stream_key(1);
        let mut ch0_reader = manager.fetch_stream(&mut ctx, &sk0)?;
        manager.fail_stream_if_pending(&sk0, 1);
        assert_creation_timeout(&mut ch0_reader).await?;

        manager.register_task(key.clone(), 2);
        manager.fail_task_if_pending(
            &key,
            CommonErrorCause::CommitStateUnknown("producer failed".into()),
        );

        // Channel 0 preserves its pre-admission creation timeout `LocalStreamState::Failed`.
        let Err(ExecutionError::RemoteError(RemoteError { cause: ch0_cause })) =
            manager.fetch_stream(&mut ctx, &sk0)
        else {
            return Err("channel 0 must still fail with pre-admission timeout".into());
        };
        assert!(matches!(
            ch0_cause,
            CommonErrorCause::Execution(ref message)
                if message.contains("local stream is not created within the expected time")
        ));

        // Unseen channel 1 gets the producer's structured failure cause.
        let Err(ExecutionError::RemoteError(RemoteError { cause: ch1_cause })) =
            manager.fetch_stream(&mut ctx, &sk1)
        else {
            return Err("channel 1 must fail with producer cause".into());
        };
        assert!(matches!(
            ch1_cause,
            CommonErrorCause::CommitStateUnknown(ref message) if message == "producer failed"
        ));
        Ok(())
    }

    #[tokio::test]
    async fn remove_streams_purges_failed_tasks_on_stage_cleanup_and_all_tasks_on_job_cleanup()
    -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let job1_stage0_pending = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        let job1_stage0_failed = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 1,
            attempt: 0,
        };
        let job1_stage1_failed = TaskKey {
            job_id: JobId::from(1),
            stage: 1,
            partition: 0,
            attempt: 0,
        };
        let job2_stage0_pending = TaskKey {
            job_id: JobId::from(2),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        let job2_stage0_failed = TaskKey {
            job_id: JobId::from(2),
            stage: 0,
            partition: 1,
            attempt: 0,
        };

        manager.register_task(job1_stage0_pending.clone(), 2);
        manager.register_task(job2_stage0_pending.clone(), 2);
        let mut job1_pending_waiter =
            manager.fetch_stream(&mut ctx, &job1_stage0_pending.task_stream_key(0))?;
        for failed_key in [
            &job1_stage0_failed,
            &job1_stage1_failed,
            &job2_stage0_failed,
        ] {
            manager.register_task(failed_key.clone(), 2);
            manager.fail_task_if_pending(
                failed_key,
                CommonErrorCause::CommitStateUnknown("failed".into()),
            );
        }

        // Stage cleanup for (job 1, stage 0) purges `Failed` in that stage while retaining
        // `Pending` in that stage and `Pending`/`Failed` in other stages/jobs.
        manager.remove_streams(JobId::from(1), Some(0));
        assert!(manager.is_task_pending(&job1_stage0_pending));
        assert!(manager.is_task_pending(&job2_stage0_pending));
        assert!(!manager.tasks.contains_key(&job1_stage0_failed));
        assert!(manager.tasks.contains_key(&job1_stage1_failed));
        assert!(manager.tasks.contains_key(&job2_stage0_failed));
        assert!(
            manager
                .fetch_stream(&mut ctx, &job1_stage1_failed.task_stream_key(1))
                .is_err()
        );
        assert!(
            manager
                .fetch_stream(&mut ctx, &job2_stage0_failed.task_stream_key(1))
                .is_err()
        );

        // Job cleanup for job 1 purges both `Pending` and `Failed` for job 1, leaving job 2,
        // and wakes lingering pending waiters with `TaskStreamError::Aborted(None)` (not EOF).
        manager.remove_streams(JobId::from(1), None);
        assert!(!manager.tasks.contains_key(&job1_stage0_pending));
        assert!(!manager.tasks.contains_key(&job1_stage1_failed));
        assert!(manager.is_task_pending(&job2_stage0_pending));
        assert!(manager.tasks.contains_key(&job2_stage0_failed));
        assert!(matches!(
            job1_pending_waiter.next().await,
            Some(Err(TaskStreamError::Aborted(
                sail_common_datafusion::error::StreamAbortedError(None)
            )))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_bounds_huge_cause_once_for_waiting_and_late_readers() -> TestResult
    {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        // 1. Huge Python cause (512 KiB summary + 10,000-frame traceback).
        let py_key = task_key(0);
        let py_ch0 = py_key.task_stream_key(0);
        let py_ch1 = py_key.task_stream_key(1);
        manager.register_task(py_key.clone(), 2);
        let mut waiting_py = manager.fetch_stream(&mut ctx, &py_ch0)?;

        let mut frames = Vec::with_capacity(10_000);
        frames.push("Traceback (most recent call last):\n".to_string());
        for i in 1..9_999 {
            frames.push(format!("  File \"udf.py\", line {i}, in run\n"));
        }
        frames.push("RuntimeError: final python failure\n".to_string());
        let huge_py = CommonErrorCause::Python(PythonErrorCause {
            summary: format!("HEAD_PY:{}:TAIL_PY", "x".repeat(512 * 1024)),
            traceback: Some(frames),
        });
        manager.fail_task_if_pending(&py_key, huge_py);

        let Some(LocalTaskState::Failed {
            cause: stored_py, ..
        }) = manager.tasks.get(&py_key)
        else {
            return Err("expected failed task state for huge Python cause".into());
        };
        let stored_py_json = serde_json::to_string(stored_py)?;
        assert!(stored_py_json.len() <= MAX_STATUS_CAUSE_JSON_BYTES);

        let Some(Err(waiting_err)) = waiting_py.next().await else {
            return Err("waiting reader must wake with bounded Python cause".into());
        };
        let waiting_cause = CommonErrorCause::from(waiting_err);
        assert_eq!(serde_json::to_string(&waiting_cause)?, stored_py_json);

        let Err(ExecutionError::RemoteError(RemoteError { cause: late_cause })) =
            manager.fetch_stream(&mut ctx, &py_ch1)
        else {
            return Err("late reader must fail with bounded Python cause".into());
        };
        assert_eq!(serde_json::to_string(&late_cause)?, stored_py_json);

        for cause in [waiting_cause, late_cause] {
            let CommonErrorCause::Python(PythonErrorCause {
                summary,
                traceback: Some(tb),
            }) = cause
            else {
                return Err("expected Python cause with traceback".into());
            };
            assert!(summary.starts_with("HEAD_PY:"));
            assert!(summary.contains("\n[truncated]\n"));
            assert!(summary.ends_with(":TAIL_PY"));
            assert_eq!(
                tb.first().map(String::as_str),
                Some("Traceback (most recent call last):\n")
            );
            assert_eq!(
                tb.last().map(String::as_str),
                Some("RuntimeError: final python failure\n")
            );
            assert!(tb.iter().any(|frame| frame == "\n[truncated]\n"));
        }

        // 2. Huge non-retryable cause preserves exact variant, retryability, and head/tail.
        let commit_key = task_key(1);
        manager.register_task(commit_key.clone(), 2);
        let mut waiting_commit = manager.fetch_stream(&mut ctx, &commit_key.task_stream_key(0))?;
        let huge_commit = CommonErrorCause::CommitStateUnknown(format!(
            "HEAD_COMMIT:{}:TAIL_COMMIT",
            "c".repeat(512 * 1024)
        ));
        manager.fail_task_if_pending(&commit_key, huge_commit);

        let Some(Err(waiting_err)) = waiting_commit.next().await else {
            return Err("waiting reader must wake with bounded CommitStateUnknown".into());
        };
        let waiting_commit_cause = CommonErrorCause::from(waiting_err);
        let Err(ExecutionError::RemoteError(RemoteError {
            cause: late_commit_cause,
        })) = manager.fetch_stream(&mut ctx, &commit_key.task_stream_key(1))
        else {
            return Err("late reader must fail with bounded CommitStateUnknown".into());
        };
        for cause in [waiting_commit_cause, late_commit_cause] {
            assert!(serde_json::to_string(&cause)?.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
            assert!(!cause.is_retryable());
            assert!(matches!(
                cause,
                CommonErrorCause::CommitStateUnknown(message)
                    if message.starts_with("HEAD_COMMIT:")
                        && message.contains("\n[truncated]\n")
                        && message.ends_with(":TAIL_COMMIT")
            ));
        }

        // 3. Normal small cause remains untouched verbatim.
        let small_key = task_key(2);
        manager.register_task(small_key.clone(), 1);
        let small = CommonErrorCause::Python(PythonErrorCause {
            summary: "ValueError: small".into(),
            traceback: Some(vec!["ValueError: small\n".into()]),
        });
        let expected_small_json = serde_json::to_string(&small)?;
        manager.fail_task_if_pending(&small_key, small);
        let Err(ExecutionError::RemoteError(RemoteError {
            cause: actual_small,
        })) = manager.fetch_stream(&mut ctx, &small_key.task_stream_key(0))
        else {
            return Err("late reader must fail with untouched small cause".into());
        };
        assert_eq!(serde_json::to_string(&actual_small)?, expected_small_json);
        Ok(())
    }

    #[tokio::test]
    async fn fail_task_if_pending_shares_single_error_arc_across_live_waiters_and_skips_closed()
    -> TestResult {
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&test_task_runner(&mut system, "local-stream-unit")?);
        let mut manager = manager()?;

        let key = task_key(10);
        manager.register_task(key.clone(), 4);
        let mut live_ch0_a = manager.fetch_stream(&mut ctx, &key.task_stream_key(0))?;
        let mut live_ch0_b = manager.fetch_stream(&mut ctx, &key.task_stream_key(0))?;
        let mut live_ch1 = manager.fetch_stream(&mut ctx, &key.task_stream_key(1))?;
        let closed_ch1 = manager.fetch_stream(&mut ctx, &key.task_stream_key(1))?;
        let closed_ch2 = manager.fetch_stream(&mut ctx, &key.task_stream_key(2))?;
        drop(closed_ch1);
        drop(closed_ch2);

        let huge =
            CommonErrorCause::Execution(format!("HEAD_ARC:{}:TAIL_ARC", "\0".repeat(256 * 1024)));
        manager.fail_task_if_pending(&key, huge);

        let Some(Err(TaskStreamError::External(err_a))) = live_ch0_a.next().await else {
            return Err("live_ch0_a must wake with external error".into());
        };
        let Some(Err(TaskStreamError::External(err_b))) = live_ch0_b.next().await else {
            return Err("live_ch0_b must wake with external error".into());
        };
        let Some(Err(TaskStreamError::External(err_c))) = live_ch1.next().await else {
            return Err("live_ch1 must wake with external error".into());
        };
        assert!(Arc::ptr_eq(&err_a, &err_b));
        assert!(Arc::ptr_eq(&err_b, &err_c));

        let Err(ExecutionError::RemoteError(RemoteError { cause: late_cause })) =
            manager.fetch_stream(&mut ctx, &key.task_stream_key(3))
        else {
            return Err("late fetch on channel 3 must return bounded RemoteError".into());
        };
        assert!(serde_json::to_string(&late_cause)?.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert!(matches!(
            late_cause,
            CommonErrorCause::Execution(message)
                if message.starts_with("HEAD_ARC:")
                    && message.contains("\n[truncated]\n")
                    && message.ends_with(":TAIL_ARC")
        ));

        // Task with only closed waiters still retains the bounded cause for late fetches.
        let closed_only_key = task_key(11);
        manager.register_task(closed_only_key.clone(), 2);
        let closed_only = manager.fetch_stream(&mut ctx, &closed_only_key.task_stream_key(0))?;
        drop(closed_only);
        manager.fail_task_if_pending(
            &closed_only_key,
            CommonErrorCause::Execution(format!(
                "HEAD_CLOSED:{}:TAIL_CLOSED",
                "z".repeat(256 * 1024)
            )),
        );
        let Err(ExecutionError::RemoteError(RemoteError {
            cause: closed_only_cause,
        })) = manager.fetch_stream(&mut ctx, &closed_only_key.task_stream_key(1))
        else {
            return Err("late fetch after closed-only waiters must return bounded cause".into());
        };
        assert!(serde_json::to_string(&closed_only_cause)?.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert!(matches!(
            closed_only_cause,
            CommonErrorCause::Execution(message)
                if message.starts_with("HEAD_CLOSED:")
                    && message.contains("\n[truncated]\n")
                    && message.ends_with(":TAIL_CLOSED")
        ));
        Ok(())
    }
}
