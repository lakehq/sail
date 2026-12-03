// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{AsArray, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use sail_common::actor::{Actor, ActorContext, ActorHandle, ActorSystem};
use sail_common::config::{AppConfig, SystemCatalogStore};
use sail_common::runtime::RuntimeHandle;
use tokio::sync::oneshot;

use crate::driver::job_scheduler::event_reporter;
use crate::driver::{DriverActor, DriverClientSet, DriverComponents, DriverOptions};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{DriverId, JobId, TaskAttempt, TaskKey, TaskStreamKeySet, WorkerId};
use crate::rpc::ClientOptions;
use crate::stream::local::LocalStreamManager;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamSink, TaskStreamWriteState};
use crate::task::definition::{
    TaskDefinition, TaskOutput, TaskOutputDistribution, TaskOutputLocator,
};
use crate::task_runner::{
    TaskBatchContext, TaskRunnerActor, TaskRunnerComponents, TaskRunnerExtensions,
    TaskRunnerMessage, TaskRunnerPlacement,
};
use crate::worker::r#gen::JobSession;
use crate::worker::peer_tracker::{PeerTracker, PeerTrackerOptions};
use crate::worker::{WorkerActor, WorkerOptions};
use crate::worker_manager::LocalWorkerManager;

type TestError = Box<dyn std::error::Error>;

fn test_config_and_runtime() -> Result<(AppConfig, RuntimeHandle), TestError> {
    let mut config = AppConfig::load()?;
    config.cluster.task_stream_creation_timeout_secs = 1;
    config.catalog.system.store = SystemCatalogStore::Memory;
    config.telemetry.export_traces = false;
    config.telemetry.export_metrics = false;
    config.telemetry.export_logs = false;
    let handle = tokio::runtime::Handle::current();
    let runtime = RuntimeHandle::new(handle.clone(), handle);
    Ok((config, runtime))
}

/// Starts a task runner that gives up on streams that are not created within a second.
fn task_runner(
    system: &mut ActorSystem,
    name: &str,
) -> Result<ActorHandle<TaskRunnerActor>, TestError> {
    let (config, runtime) = test_config_and_runtime()?;
    let reporter = event_reporter(&config)?;
    let options = DriverOptions::try_new(
        &config,
        runtime.clone(),
        name.to_string(),
        DriverId::from(1),
        0,
    )?;
    let local_streams = LocalStreamManager::new((&options).into());
    let driver = system.spawn::<DriverActor>((
        options,
        DriverComponents {
            worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
            event_reporter: reporter,
        },
    ));
    Ok(system.spawn::<TaskRunnerActor>(TaskRunnerComponents {
        session_id: name.to_string(),
        extensions: TaskRunnerExtensions {
            local_streams,
            storage_streams: None,
            celeborn_streams: None,
        },
        placement: TaskRunnerPlacement::Driver { driver },
    }))
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]))
}

fn batch(value: i32) -> Result<RecordBatch, TestError> {
    Ok(RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int32Array::from(vec![value]))],
    )?)
}

fn value(batch: &RecordBatch) -> i32 {
    batch.column(0).as_primitive::<Int32Type>().value(0)
}

fn keys(partitions: &[usize], channels: &[usize]) -> TaskStreamKeySet {
    TaskStreamKeySet {
        job_id: JobId::from(1),
        stage: 0,
        tasks: partitions.iter().map(|&partition| (partition, 0)).collect(),
        channels: channels.to_vec(),
        release: false,
    }
}

/// Creates the streams of a task that are read by one reader each.
async fn create(
    runner: &ActorHandle<TaskRunnerActor>,
    partition: usize,
    channels: usize,
) -> Result<Box<dyn TaskStreamSink>, TestError> {
    let (result, rx) = oneshot::channel();
    let message = TaskRunnerMessage::CreateLocalStream {
        key: TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition,
            attempt: 0,
        },
        channels,
        replicas: 1,
        bounded: true,
        schema: schema(),
        result,
    };
    runner.send(message).await.map_err(|e| e.to_string())?;
    Ok(rx.await??)
}

async fn fetch(
    runner: &ActorHandle<TaskRunnerActor>,
    keys: TaskStreamKeySet,
) -> Result<ExecutionResult<TaskStreamSource>, TestError> {
    let (result, rx) = oneshot::channel();
    let message = TaskRunnerMessage::FetchLocalStreams { keys, result };
    runner.send(message).await.map_err(|e| e.to_string())?;
    Ok(rx.await?)
}

async fn with_timeout(test: impl Future<Output = Result<(), TestError>>) -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(30), test).await?
}

#[tokio::test]
async fn streams_of_several_tasks_are_fetched_as_one_source() -> Result<(), TestError> {
    with_timeout(async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "fetch-several-tasks")?;
        let mut sinks = vec![];
        for partition in 0..3 {
            sinks.push(create(&runner, partition, 2).await?);
        }
        // The reader of channel 1 gets the data of that channel from all tasks.
        let mut source = fetch(&runner, keys(&[0, 1, 2], &[1])).await??;
        for (partition, sink) in sinks.iter_mut().enumerate() {
            let partition = partition as i32;
            let batches = vec![Some(batch(100 + partition)?), Some(batch(partition)?)];
            assert_eq!(sink.write(batches).await?, TaskStreamWriteState::Active);
        }
        for sink in sinks {
            sink.commit().await?;
        }
        let mut values = vec![];
        while let Some(batch) = source.next().await {
            values.push(value(&batch?));
        }
        values.sort();
        assert_eq!(values, vec![0, 1, 2]);

        // The reader of several channels gets the data of these channels from all tasks.
        let mut sink = create(&runner, 3, 3).await?;
        let mut source = fetch(&runner, keys(&[3], &[0, 2])).await??;
        sink.write(vec![Some(batch(0)?), Some(batch(1)?), Some(batch(2)?)])
            .await?;
        sink.commit().await?;
        let mut values = vec![];
        while let Some(batch) = source.next().await {
            values.push(value(&batch?));
        }
        values.sort();
        assert_eq!(values, vec![0, 2]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stream_that_is_created_late_does_not_delay_the_others() -> Result<(), TestError> {
    with_timeout(async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "fetch-late-stream")?;
        let mut first = create(&runner, 0, 1).await?;
        let mut source = fetch(&runner, keys(&[0, 1], &[0])).await??;
        first.write(vec![Some(batch(0)?)]).await?;
        assert_eq!(source.next().await.transpose()?.map(|x| value(&x)), Some(0));

        // The task that starts after its reader finds the reader waiting.
        let mut second = create(&runner, 1, 1).await?;
        second.write(vec![Some(batch(1)?)]).await?;
        assert_eq!(source.next().await.transpose()?.map(|x| value(&x)), Some(1));
        second.commit().await?;
        first.write(vec![Some(batch(2)?)]).await?;
        assert_eq!(source.next().await.transpose()?.map(|x| value(&x)), Some(2));
        first.commit().await?;
        assert!(source.next().await.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn stream_that_is_never_created_fails_as_when_fetched_alone() -> Result<(), TestError> {
    with_timeout(async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "fetch-missing-stream")?;
        let mut sink = create(&runner, 0, 1).await?;
        let mut alone = fetch(&runner, keys(&[1], &[0])).await??;
        let mut source = fetch(&runner, keys(&[0, 2], &[0])).await??;

        // The stream that exists delivers its data until the other stream fails.
        sink.write(vec![Some(batch(0)?)]).await?;
        assert_eq!(source.next().await.transpose()?.map(|x| value(&x)), Some(0));
        let Some(Err(expected)) = alone.next().await else {
            return Err("the stream that is fetched alone must fail".into());
        };
        let Some(Err(error)) = source.next().await else {
            return Err("the streams that are fetched together must fail".into());
        };
        assert_eq!(error.to_string(), expected.to_string());
        let message = "local stream is not created within the expected time";
        assert!(error.to_string().contains(message));

        // The stream that has failed fails the fetch, and the reader loses its place
        // in the other streams, as when the streams are fetched one by one.
        let mut before = create(&runner, 3, 1).await?;
        let mut after = create(&runner, 4, 1).await?;
        let Err(expected) = fetch(&runner, keys(&[2], &[0])).await? else {
            return Err("the fetch of the failed stream must fail".into());
        };
        let Err(error) = fetch(&runner, keys(&[3, 2, 4, 5], &[0])).await? else {
            return Err("the fetch with the failed stream must fail".into());
        };
        assert_eq!(error.to_string(), expected.to_string());
        for sink in [&mut before, &mut after] {
            let state = sink.write(vec![Some(batch(0)?)]).await?;
            assert_eq!(state, TaskStreamWriteState::Closed);
        }
        // This also holds for the task that creates its stream later.
        let mut late = create(&runner, 5, 1).await?;
        let state = late.write(vec![Some(batch(0)?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn dropped_source_closes_all_its_streams() -> Result<(), TestError> {
    with_timeout(async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "fetch-and-drop")?;
        let mut sinks = [create(&runner, 0, 2).await?, create(&runner, 1, 2).await?];
        let source = fetch(&runner, keys(&[0, 1], &[0, 1])).await??;
        for sink in sinks.iter_mut() {
            let batches = vec![Some(batch(0)?), Some(batch(1)?)];
            assert_eq!(sink.write(batches).await?, TaskStreamWriteState::Active);
        }
        drop(source);
        for sink in sinks.iter_mut() {
            let batches = vec![Some(batch(0)?), Some(batch(1)?)];
            assert_eq!(sink.write(batches).await?, TaskStreamWriteState::Closed);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn released_streams_are_closed_without_data_for_the_reader() -> Result<(), TestError> {
    with_timeout(async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "release")?;
        let release = |partitions: &[usize], channels: &[usize]| TaskStreamKeySet {
            release: true,
            ..keys(partitions, channels)
        };

        // A stream that has data when it is released.
        let mut written = create(&runner, 0, 1).await?;
        let state = written.write(vec![Some(batch(0)?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Active);
        let mut source = fetch(&runner, release(&[0, 1], &[0])).await??;
        assert!(source.next().await.is_none());
        let state = written.write(vec![Some(batch(1)?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);

        // A stream that is created after it has been released.
        let mut late = create(&runner, 1, 1).await?;
        let state = late.write(vec![Some(batch(0)?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);

        // The other streams of the tasks are not released.
        let mut sink = create(&runner, 2, 2).await?;
        drop(fetch(&runner, release(&[2], &[1])).await??);
        let mut source = fetch(&runner, keys(&[2], &[0])).await??;
        let state = sink.write(vec![Some(batch(7)?), Some(batch(8)?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Active);
        sink.commit().await?;
        let mut values = vec![];
        while let Some(batch) = source.next().await {
            values.push(value(&batch?));
        }
        assert_eq!(values, vec![7]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn reader_that_joins_a_released_stream_gets_a_creation_timeout_of_its_own()
-> Result<(), TestError> {
    with_timeout(async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "fetch-after-release")?;

        // The reader requests the streams of two tasks and leaves, as an input does
        // that is dropped before it has been read.
        drop(fetch(&runner, keys(&[0, 1], &[0])).await??);
        // The creation timeout passes. It leaves the streams alone, since no reader waits.
        tokio::time::sleep(Duration::from_millis(1500)).await;

        // The task that starts now can still create its stream, and finds that its
        // reader has left.
        let mut sink = create(&runner, 0, 1).await?;
        let state = sink.write(vec![Some(batch(0)?)]).await?;
        assert_eq!(state, TaskStreamWriteState::Closed);

        // A reader that requests the other stream now waits for the creation timeout
        // again, and fails only when it has passed.
        let start = tokio::time::Instant::now();
        let mut source = fetch(&runner, keys(&[1], &[0])).await??;
        let Some(Err(error)) = source.next().await else {
            return Err("the reader of a stream that is never created must fail".into());
        };
        let message = "local stream is not created within the expected time";
        assert!(error.to_string().contains(message));
        assert!(start.elapsed() >= Duration::from_millis(900));

        // The same holds for a reader that requests a stream before the creation
        // timeout of an earlier reader, which has left, has passed.
        drop(fetch(&runner, keys(&[2], &[0])).await??);
        tokio::time::sleep(Duration::from_millis(600)).await;
        let start = tokio::time::Instant::now();
        let mut source = fetch(&runner, keys(&[2], &[0])).await??;
        let Some(Err(error)) = source.next().await else {
            return Err("the reader of a stream that is never created must fail".into());
        };
        assert!(error.to_string().contains(message));
        assert!(start.elapsed() >= Duration::from_millis(900));
        Ok(())
    })
    .await
}

fn worker_components(
    system: &mut ActorSystem,
    name: &str,
    context: Arc<TaskContext>,
) -> Result<TaskRunnerComponents, TestError> {
    let (config, runtime) = test_config_and_runtime()?;
    let worker_options = WorkerOptions::new(&config, runtime, SessionContext::new());
    let local_streams = LocalStreamManager::new((&worker_options).into());
    let driver = DriverClientSet::new(
        DriverId::from(1),
        ClientOptions {
            enable_tls: false,
            host: "127.0.0.1".to_string(),
            port: 1,
            flight_connection_count: std::num::NonZeroUsize::MIN,
            flight_initial_stream_window_size: None,
            flight_initial_connection_window_size: None,
        },
    );
    let peers = Box::new(PeerTracker::new(PeerTrackerOptions::from(&worker_options)));
    let retry_strategy = worker_options.rpc_retry_strategy.clone();
    let worker = system.spawn::<WorkerActor>(worker_options);
    Ok(TaskRunnerComponents {
        session_id: name.to_string(),
        extensions: TaskRunnerExtensions {
            local_streams,
            storage_streams: None,
            celeborn_streams: None,
        },
        placement: TaskRunnerPlacement::Worker {
            worker_id: WorkerId::from(1),
            sequence: 42,
            driver,
            worker,
            peers,
            retry_strategy,
            context,
        },
    })
}

#[tokio::test]
async fn job_contexts_are_isolated_across_concurrent_jobs_and_not_created_on_invalid_plans()
-> Result<(), TestError> {
    use datafusion::common::config::ConfigNonZeroUsize;
    use sail_common_datafusion::session::time_zone::{
        session_time_zone, set_spark_session_time_zone,
    };

    let mut system = ActorSystem::new();
    let worker = Arc::new(TaskContext::default());
    let mut runner = TaskRunnerActor::new(worker_components(
        &mut system,
        "job-context",
        Arc::clone(&worker),
    )?);
    let handle = task_runner(&mut system, "job-context-handle")?;
    let mut ctx = ActorContext::new(&handle);

    let mut driver1 = ConfigOptions::default();
    driver1.execution.batch_size = ConfigNonZeroUsize::try_new(16)?;
    driver1.execution.parquet.metadata_size_hint = Some(128);
    set_spark_session_time_zone(&mut driver1, "+02:00")?;
    let session1 = Arc::new(JobSession::capture(&driver1)?);

    let mut driver2 = ConfigOptions::default();
    driver2.execution.batch_size = ConfigNonZeroUsize::try_new(64)?;
    driver2.execution.parquet.metadata_size_hint = Some(512);
    set_spark_session_time_zone(&mut driver2, "-07:00")?;
    let session2 = Arc::new(JobSession::capture(&driver2)?);

    let job1 = JobId::from(1);
    let job2 = JobId::from(2);
    let job3 = JobId::from(3);

    let test_definition = |plan: Vec<u8>| {
        Arc::new(TaskDefinition {
            plan: Arc::from(plan),
            inputs: vec![],
            output: TaskOutput {
                distribution: TaskOutputDistribution::RoundRobinBatch { channels: 1 },
                locator: TaskOutputLocator::Blocking,
            },
        })
    };

    // Malformed PhysicalPlanNode bytes must be rejected before populating `job_contexts`.
    let invalid_output = runner.handle_run_task_batch(
        &mut ctx,
        job3,
        0,
        vec![TaskAttempt {
            partition: 0,
            attempt: 0,
        }],
        test_definition(vec![0xff]),
        TaskBatchContext::Worker(Arc::clone(&session1)),
        vec![],
    );
    assert!(matches!(
        invalid_output,
        Err(ExecutionError::InvalidArgument(_))
    ));
    assert!(runner.job_contexts.is_empty());

    // Interleaved batches for JobId(1) and JobId(2) create one isolated context per job.
    let first_1 =
        TaskRunnerActor::resolve_job_context(&mut runner.job_contexts, job1, &worker, &session1)?;
    let first_2 =
        TaskRunnerActor::resolve_job_context(&mut runner.job_contexts, job2, &worker, &session2)?;
    let second_1 =
        TaskRunnerActor::resolve_job_context(&mut runner.job_contexts, job1, &worker, &session1)?;
    let second_2 =
        TaskRunnerActor::resolve_job_context(&mut runner.job_contexts, job2, &worker, &session2)?;
    assert!(Arc::ptr_eq(&first_1, &second_1));
    assert!(Arc::ptr_eq(&first_2, &second_2));
    assert!(!Arc::ptr_eq(&first_1, &first_2));
    let options_1 = first_1.session_config().options();
    assert_eq!(options_1.execution.batch_size.get(), 16);
    assert_eq!(options_1.execution.parquet.metadata_size_hint, Some(128));
    assert_eq!(session_time_zone(options_1), Some("+02:00"));

    let options_2 = first_2.session_config().options();
    assert_eq!(options_2.execution.batch_size.get(), 64);
    assert_eq!(options_2.execution.parquet.metadata_size_hint, Some(512));
    assert_eq!(session_time_zone(options_2), Some("-07:00"));

    // Closing JobId(1) drops only JobId(1)'s context while keeping JobId(2) active.
    runner.handle_close_job(job1);
    assert!(!runner.job_contexts.contains_key(&job1));
    assert!(Arc::ptr_eq(&runner.job_contexts[&job2], &first_2));

    // A late task batch arriving after JobId(1) is closed must not recreate its context.
    let late_output = runner.handle_run_task_batch(
        &mut ctx,
        job1,
        0,
        vec![TaskAttempt {
            partition: 0,
            attempt: 0,
        }],
        test_definition(Vec::new()),
        TaskBatchContext::Worker(session1),
        vec![],
    );
    assert!(late_output.is_err());
    assert!(!runner.job_contexts.contains_key(&job1));
    assert_eq!(runner.job_contexts.len(), 1);

    runner.handle_close_job(job2);
    assert!(runner.job_contexts.is_empty());
    Ok(())
}

fn run_paused_single_blocking_thread<F, Fut>(f: F) -> Result<(), TestError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), TestError>>,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .start_paused(true)
        .build()?;
    runtime.block_on(f())
}

/// Occupies the runtime's sole blocking thread so `TaskPreparation::spawn_blocking`
/// stays deterministically queued until released. Always unblocks on drop.
struct BlockingGate {
    release: Option<std::sync::mpsc::Sender<()>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl BlockingGate {
    async fn acquire() -> Result<Self, TestError> {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let handle = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });
        started_rx.await?;
        Ok(Self {
            release: Some(release_tx),
            handle: Some(handle),
        })
    }

    async fn release(mut self) -> Result<(), TestError> {
        if let Some(tx) = self.release.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.await?;
        }
        Ok(())
    }
}

impl Drop for BlockingGate {
    fn drop(&mut self) {
        if let Some(tx) = self.release.take() {
            let _ = tx.send(());
        }
    }
}

async fn yield_tasks() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

fn task_context_with_shuffle() -> Arc<TaskContext> {
    use datafusion::prelude::SessionConfig;
    use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
    use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;

    let config = SessionConfig::new()
        .with_extension(Arc::new(RepartitionBufferConfig::new(16)))
        .with_extension(Arc::new(ShuffleWriteConfig::new(1024 * 1024)));
    SessionContext::new_with_config(config).task_ctx()
}

fn encode_memory_plan(
    partitions: &[Vec<RecordBatch>],
    schema: SchemaRef,
) -> Result<Arc<[u8]>, TestError> {
    use datafusion::datasource::memory::MemorySourceConfig;

    use crate::proto::{RemoteExecutionCodec, encode_remote_physical_plan};

    let plan = MemorySourceConfig::try_new_exec(partitions, schema, None)?;
    let bytes = encode_remote_physical_plan(&RemoteExecutionCodec, plan)?;
    Ok(Arc::from(bytes))
}

fn pipelined_definition(plan: Arc<[u8]>, channels: usize) -> Arc<TaskDefinition> {
    Arc::new(TaskDefinition {
        plan,
        inputs: vec![],
        output: TaskOutput {
            distribution: TaskOutputDistribution::RoundRobinBatch { channels },
            locator: TaskOutputLocator::Pipelined {
                replicas: 1,
                bounded: false,
            },
        },
    })
}

fn blocking_definition(plan: Arc<[u8]>, channels: usize) -> Arc<TaskDefinition> {
    Arc::new(TaskDefinition {
        plan,
        inputs: vec![],
        output: TaskOutput {
            distribution: TaskOutputDistribution::RoundRobinBatch { channels },
            locator: TaskOutputLocator::Blocking,
        },
    })
}

async fn run_task_batch(
    runner: &ActorHandle<TaskRunnerActor>,
    job_id: JobId,
    stage: usize,
    tasks: Vec<TaskAttempt>,
    definition: Arc<TaskDefinition>,
    context: Arc<TaskContext>,
) -> Result<ExecutionResult<()>, TestError> {
    let (result, rx) = oneshot::channel();
    runner
        .send(TaskRunnerMessage::RunTaskBatch {
            job_id,
            stage,
            tasks,
            definition,
            context: TaskBatchContext::Driver(context),
            peers: vec![],
            result,
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(rx.await?)
}

fn worker_sequence(runner: &TaskRunnerActor) -> Result<u64, TestError> {
    match &runner.placement {
        TaskRunnerPlacement::Worker { sequence, .. } => Ok(*sequence),
        TaskRunnerPlacement::Driver { .. } => Err("expected worker placement".into()),
    }
}

#[test]
fn admitted_pipelined_task_delayed_in_preparation_survives_creation_timeout()
-> Result<(), TestError> {
    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "delayed-prep-survives")?;
        let plan = encode_memory_plan(&[vec![batch(10)?], vec![batch(20)?]], schema())?;
        let definition = pipelined_definition(plan, 1);
        let context = task_context_with_shuffle();

        // Hold the sole blocking thread before any task preparation runs.
        let gate = BlockingGate::acquire().await?;

        // Partition 0 fetched BEFORE `RunTaskBatch`.
        let mut source_before = fetch(&runner, keys(&[0], &[0])).await??;

        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![
                TaskAttempt {
                    partition: 0,
                    attempt: 0,
                },
                TaskAttempt {
                    partition: 1,
                    attempt: 0,
                },
            ],
            definition,
            context,
        )
        .await??;

        // Partition 1 fetched AFTER `RunTaskBatch`.
        let mut source_after = fetch(&runner, keys(&[1], &[0])).await??;

        // Advance well past `task_stream_creation_timeout` (1s) while blocked in preparation.
        tokio::time::advance(Duration::from_secs(5)).await;
        yield_tasks().await;
        assert!(futures::poll!(source_before.next()).is_pending());
        assert!(futures::poll!(source_after.next()).is_pending());

        // Release preparation and verify both readers receive exact batches and clean EOF.
        gate.release().await?;
        let batch0 = source_before
            .next()
            .await
            .ok_or("missing batch for partition 0")??;
        assert_eq!(value(&batch0), 10);
        assert!(source_before.next().await.is_none());

        let batch1 = source_after
            .next()
            .await
            .ok_or("missing batch for partition 1")??;
        assert_eq!(value(&batch1), 20);
        assert!(source_after.next().await.is_none());
        Ok(())
    })
}

#[test]
fn unadmitted_stream_still_times_out_at_creation_timeout() -> Result<(), TestError> {
    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "unadmitted-timeout")?;

        let start = tokio::time::Instant::now();
        let mut source = fetch(&runner, keys(&[0], &[0])).await??;
        let Some(Err(error)) = source.next().await else {
            return Err("unadmitted stream must fail on creation timeout".into());
        };
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        assert!(
            error
                .to_string()
                .contains("local stream is not created within the expected time")
        );
        Ok(())
    })
}

#[test]
fn early_preparation_failure_wakes_pending_reader_immediately_and_skips_running()
-> Result<(), TestError> {
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use prost::Message;
    use sail_common_datafusion::error::CommonErrorCause;

    use crate::driver::TaskStatus;

    run_paused_single_blocking_thread(|| async {
        // Part A: Full async `TaskRunnerActor` + `TaskPreparation` failure before `CreateLocalStream`.
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "early-prep-failure-async")?;
        let empty_plan: Arc<[u8]> = Arc::from(PhysicalPlanNode::default().encode_to_vec());
        let definition = pipelined_definition(empty_plan.clone(), 1);
        let context = task_context_with_shuffle();

        let gate = BlockingGate::acquire().await?;
        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            definition,
            context,
        )
        .await??;

        // Fetch after admission: no creation-timeout timer is scheduled.
        let mut source = fetch(&runner, keys(&[0], &[0])).await??;
        let start = tokio::time::Instant::now();
        gate.release().await?;

        let Some(Err(error)) = source.next().await else {
            return Err("early preparation failure must wake pending reader with error".into());
        };
        assert_eq!(start.elapsed(), Duration::ZERO);
        let message = error.to_string();
        assert!(
            !message.contains("local stream is not created within the expected time"),
            "unexpected timeout error: {message}"
        );
        assert!(source.next().await.is_none());

        // Part B: Direct `TaskRunnerActor` verification that `Running` is never reported
        // and only `Failed` is forwarded while waking the pending reader immediately.
        let worker_ctx = task_context_with_shuffle();
        let mut direct = TaskRunnerActor::new(worker_components(
            &mut system,
            "early-prep-failure-direct",
            Arc::clone(&worker_ctx),
        )?);
        let dummy = task_runner(&mut system, "early-prep-failure-dummy")?;
        let mut ctx = ActorContext::new(&dummy);
        let key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);
        direct.handle_run_task_batch(
            &mut ctx,
            key.job_id,
            key.stage,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            pipelined_definition(empty_plan, 1),
            TaskBatchContext::Worker(session),
            vec![],
        )?;
        let mut reader = direct
            .extensions
            .local_streams
            .fetch_stream(&mut ctx, &key.task_stream_key(0))?;
        let seq_before = worker_sequence(&direct)?;

        direct.handle_report_task_status(
            &mut ctx,
            key.clone(),
            TaskStatus::Running,
            None,
            None,
            vec![],
        );
        assert_eq!(worker_sequence(&direct)?, seq_before);
        assert!(direct.deferred_running.contains(&key));

        let start = tokio::time::Instant::now();
        direct.handle_report_task_status(
            &mut ctx,
            key.clone(),
            TaskStatus::Failed,
            Some("prep failed".into()),
            Some(CommonErrorCause::CommitStateUnknown("ambiguous".into())),
            vec![],
        );
        // Only the single `Failed` report was forwarded; `Running` was never sent.
        assert_eq!(worker_sequence(&direct)?, seq_before + 1);
        assert!(!direct.deferred_running.contains(&key));
        assert!(!direct.extensions.local_streams.is_task_pending(&key));

        let Some(Err(error)) = reader.next().await else {
            return Err("pending reader must wake immediately on TaskStatus::Failed".into());
        };
        assert_eq!(start.elapsed(), Duration::ZERO);
        let extracted = CommonErrorCause::from(error);
        assert!(matches!(
            extracted,
            CommonErrorCause::CommitStateUnknown(ref m) if m == "ambiguous"
        ));
        Ok(())
    })
}

#[test]
fn stop_task_during_preparation_and_before_running_report_allows_clean_retry()
-> Result<(), TestError> {
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use prost::Message;

    use crate::driver::TaskStatus;

    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();

        // Part A: `StopTask` racing BEFORE `TaskMonitor::run` sends `Running`.
        let worker_ctx = task_context_with_shuffle();
        let mut direct = TaskRunnerActor::new(worker_components(
            &mut system,
            "stop-before-running-direct",
            Arc::clone(&worker_ctx),
        )?);
        let dummy = task_runner(&mut system, "stop-before-running-dummy")?;
        let mut ctx = ActorContext::new(&dummy);
        let key0 = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        let empty_plan: Arc<[u8]> = Arc::from(PhysicalPlanNode::default().encode_to_vec());
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);
        direct.handle_run_task_batch(
            &mut ctx,
            key0.job_id,
            key0.stage,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            pipelined_definition(empty_plan, 1),
            TaskBatchContext::Worker(session),
            vec![],
        )?;
        let mut direct_reader = direct
            .extensions
            .local_streams
            .fetch_stream(&mut ctx, &key0.task_stream_key(0))?;
        let seq_before = worker_sequence(&direct)?;

        direct.handle_stop_task(&mut ctx, key0.clone());
        assert!(!direct.extensions.local_streams.is_task_pending(&key0));
        assert!(!direct.deferred_running.contains(&key0));

        // Late `Running` report after `StopTask` must be dropped, not forwarded or deferred.
        direct.handle_report_task_status(
            &mut ctx,
            key0.clone(),
            TaskStatus::Running,
            None,
            None,
            vec![],
        );
        assert_eq!(worker_sequence(&direct)?, seq_before);
        assert!(!direct.deferred_running.contains(&key0));

        // Subsequent `Canceled` report must not inject a `"task canceled"` error into the stream.
        direct.handle_report_task_status(
            &mut ctx,
            key0,
            TaskStatus::Canceled,
            Some("task canceled".into()),
            None,
            vec![],
        );
        assert!(futures::poll!(direct_reader.next()).is_pending());

        // Part B: Full async `TaskRunnerActor`: `StopTask` during preparation re-arms the
        // orphaned waiter cleanly (invalidating stale pre-admission probe) and retry attempt 1 succeeds.
        let runner = task_runner(&mut system, "stop-during-prep-async")?;
        let plan = encode_memory_plan(&[vec![batch(77)?]], schema())?;
        let definition = pipelined_definition(plan, 1);
        let context = task_context_with_shuffle();

        let gate = BlockingGate::acquire().await?;

        // Fetch attempt 0 pre-admission (schedules probe 1 at t = 1000ms).
        let mut source0 = fetch(&runner, keys(&[0], &[0])).await??;
        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            definition.clone(),
            context.clone(),
        )
        .await??;

        tokio::time::advance(Duration::from_millis(600)).await;
        yield_tasks().await;
        runner
            .send(TaskRunnerMessage::StopTask {
                key: TaskKey {
                    job_id: JobId::from(1),
                    stage: 0,
                    partition: 0,
                    attempt: 0,
                },
            })
            .await
            .map_err(|e| e.to_string())?;
        yield_tasks().await;
        // No `"task canceled"` injected into stream.
        assert!(futures::poll!(source0.next()).is_pending());

        // Advance past stale pre-admission probe 1 (t = 1100ms > 1000ms): still pending!
        tokio::time::advance(Duration::from_millis(500)).await;
        yield_tasks().await;
        assert!(futures::poll!(source0.next()).is_pending());

        // Advance past re-armed probe 2 (t = 1700ms > 1600ms): fails with creation timeout.
        tokio::time::advance(Duration::from_millis(600)).await;
        yield_tasks().await;
        let Some(Err(error)) = source0.next().await else {
            return Err("orphaned attempt 0 waiter must time out at re-armed probe".into());
        };
        let message = error.to_string();
        assert!(message.contains("local stream is not created within the expected time"));
        assert!(!message.contains("task canceled"));

        // Retry attempt 1 succeeds once preparation unblocks.
        let retry_keys = TaskStreamKeySet {
            job_id: JobId::from(1),
            stage: 0,
            tasks: vec![(0, 1)],
            channels: vec![0],
            release: false,
        };
        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![TaskAttempt {
                partition: 0,
                attempt: 1,
            }],
            definition,
            context,
        )
        .await??;
        let mut source1 = fetch(&runner, retry_keys).await??;
        gate.release().await?;

        let delivered = source1
            .next()
            .await
            .ok_or("missing batch for retry attempt 1")??;
        assert_eq!(value(&delivered), 77);
        assert!(source1.next().await.is_none());
        Ok(())
    })
}

#[test]
fn blocking_task_forwards_running_status_immediately_without_deferral() -> Result<(), TestError> {
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use prost::Message;

    use crate::driver::TaskStatus;

    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let worker_ctx = task_context_with_shuffle();
        let mut runner = TaskRunnerActor::new(worker_components(
            &mut system,
            "blocking-immediate-running",
            Arc::clone(&worker_ctx),
        )?);
        let dummy = task_runner(&mut system, "blocking-immediate-dummy")?;
        let mut ctx = ActorContext::new(&dummy);
        let key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        let empty_plan: Arc<[u8]> = Arc::from(PhysicalPlanNode::default().encode_to_vec());
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);

        runner.handle_run_task_batch(
            &mut ctx,
            key.job_id,
            key.stage,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            blocking_definition(empty_plan, 1),
            TaskBatchContext::Worker(session),
            vec![],
        )?;
        assert!(!runner.extensions.local_streams.is_task_pending(&key));

        let seq_before = worker_sequence(&runner)?;
        runner.handle_report_task_status(
            &mut ctx,
            key.clone(),
            TaskStatus::Running,
            None,
            None,
            vec![],
        );
        assert_eq!(worker_sequence(&runner)?, seq_before + 1);
        assert!(!runner.deferred_running.contains(&key));
        Ok(())
    })
}

#[test]
fn pre_admission_timeout_on_channel_zero_suppresses_running_and_fails_channel_one()
-> Result<(), TestError> {
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use prost::Message;
    use sail_common_datafusion::error::CommonErrorCause;

    use crate::driver::TaskStatus;

    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let worker_ctx = task_context_with_shuffle();
        let mut runner = TaskRunnerActor::new(worker_components(
            &mut system,
            "preadmission-ch0-timeout",
            Arc::clone(&worker_ctx),
        )?);
        let dummy = task_runner(&mut system, "preadmission-ch0-dummy")?;
        let mut ctx = ActorContext::new(&dummy);
        let key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };

        // Pre-admission fetches on channels 0 and 1; channel 0 times out before `RunTaskBatch`.
        let mut ch0 = runner
            .extensions
            .local_streams
            .fetch_stream(&mut ctx, &key.task_stream_key(0))?;
        let mut ch1 = runner
            .extensions
            .local_streams
            .fetch_stream(&mut ctx, &key.task_stream_key(1))?;
        runner.handle_probe_pending_local_stream(key.task_stream_key(0), 1);
        assert!(matches!(ch0.next().await, Some(Err(_))));
        assert!(futures::poll!(ch1.next()).is_pending());

        // Late `RunTaskBatch` arrives and defers `Running`.
        let empty_plan: Arc<[u8]> = Arc::from(PhysicalPlanNode::default().encode_to_vec());
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);
        runner.handle_run_task_batch(
            &mut ctx,
            key.job_id,
            key.stage,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            pipelined_definition(empty_plan, 2),
            TaskBatchContext::Worker(session),
            vec![],
        )?;
        assert!(runner.extensions.local_streams.is_task_pending(&key));

        let seq_before = worker_sequence(&runner)?;
        runner.handle_report_task_status(
            &mut ctx,
            key.clone(),
            TaskStatus::Running,
            None,
            None,
            vec![],
        );
        assert_eq!(worker_sequence(&runner)?, seq_before);
        assert!(runner.deferred_running.contains(&key));

        // `CreateLocalStream` fails due to channel 0 already being `Failed`.
        // `Running` must NOT be sent, `deferred_running` must be cleared, and `pending_tasks` must stay intact.
        let (tx, rx) = oneshot::channel();
        runner.handle_create_local_stream(&mut ctx, key.clone(), 2, 1, false, schema(), tx);
        assert!(rx.await?.is_err());
        assert_eq!(worker_sequence(&runner)?, seq_before);
        assert!(!runner.deferred_running.contains(&key));
        assert!(runner.extensions.local_streams.is_task_pending(&key));

        // Subsequent `Failed` report wakes still-`Pending` channel 1 immediately.
        let start = tokio::time::Instant::now();
        runner.handle_report_task_status(
            &mut ctx,
            key.clone(),
            TaskStatus::Failed,
            Some("create stream failed".into()),
            Some(CommonErrorCause::Execution("create stream failed".into())),
            vec![],
        );
        assert_eq!(worker_sequence(&runner)?, seq_before + 1);
        assert!(!runner.extensions.local_streams.is_task_pending(&key));
        let Some(Err(error)) = ch1.next().await else {
            return Err("channel 1 must wake immediately on TaskStatus::Failed".into());
        };
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(error.to_string().contains("create stream failed"));
        Ok(())
    })
}

#[test]
fn rejected_or_replayed_task_batches_do_not_mutate_pending_or_deferred_state()
-> Result<(), TestError> {
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use prost::Message;

    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let worker_ctx = task_context_with_shuffle();
        let mut runner = TaskRunnerActor::new(worker_components(
            &mut system,
            "rejected-replayed-batches",
            Arc::clone(&worker_ctx),
        )?);
        let dummy = task_runner(&mut system, "rejected-replayed-dummy")?;
        let mut ctx = ActorContext::new(&dummy);
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);
        let valid_plan: Arc<[u8]> = Arc::from(PhysicalPlanNode::default().encode_to_vec());

        // 1. Invalid physical plan bytes.
        let invalid_key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert!(
            runner
                .handle_run_task_batch(
                    &mut ctx,
                    invalid_key.job_id,
                    invalid_key.stage,
                    vec![TaskAttempt {
                        partition: 0,
                        attempt: 0,
                    }],
                    pipelined_definition(Arc::from(vec![0xff]), 1),
                    TaskBatchContext::Worker(Arc::clone(&session)),
                    vec![],
                )
                .is_err()
        );
        assert!(
            !runner
                .extensions
                .local_streams
                .is_task_pending(&invalid_key)
        );
        assert!(runner.deferred_running.is_empty());

        // 2. Empty batch.
        runner.handle_run_task_batch(
            &mut ctx,
            JobId::from(1),
            0,
            vec![],
            pipelined_definition(Arc::clone(&valid_plan), 1),
            TaskBatchContext::Worker(Arc::clone(&session)),
            vec![],
        )?;
        assert!(runner.deferred_running.is_empty());

        // 3. Canceled batch.
        let canceled_key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 1,
            attempt: 0,
        };
        runner.handle_stop_task(&mut ctx, canceled_key.clone());
        assert!(
            runner
                .handle_run_task_batch(
                    &mut ctx,
                    canceled_key.job_id,
                    canceled_key.stage,
                    vec![TaskAttempt {
                        partition: 1,
                        attempt: 0,
                    }],
                    pipelined_definition(Arc::clone(&valid_plan), 1),
                    TaskBatchContext::Worker(Arc::clone(&session)),
                    vec![],
                )
                .is_err()
        );
        assert!(
            !runner
                .extensions
                .local_streams
                .is_task_pending(&canceled_key)
        );
        assert!(runner.deferred_running.is_empty());

        // 4. Closed job batch.
        let closed_key = TaskKey {
            job_id: JobId::from(2),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        runner.handle_close_job(closed_key.job_id);
        assert!(
            runner
                .handle_run_task_batch(
                    &mut ctx,
                    closed_key.job_id,
                    closed_key.stage,
                    vec![TaskAttempt {
                        partition: 0,
                        attempt: 0,
                    }],
                    pipelined_definition(Arc::clone(&valid_plan), 1),
                    TaskBatchContext::Worker(Arc::clone(&session)),
                    vec![],
                )
                .is_err()
        );
        assert!(!runner.extensions.local_streams.is_task_pending(&closed_key));
        assert!(runner.deferred_running.is_empty());

        // 5. Replay of an already-admitted batch whose stream was already created.
        let replay_key = TaskKey {
            job_id: JobId::from(3),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        runner.handle_run_task_batch(
            &mut ctx,
            replay_key.job_id,
            replay_key.stage,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            pipelined_definition(Arc::clone(&valid_plan), 1),
            TaskBatchContext::Worker(Arc::clone(&session)),
            vec![],
        )?;
        let (tx, rx) = oneshot::channel();
        runner.handle_create_local_stream(&mut ctx, replay_key.clone(), 1, 1, false, schema(), tx);
        let _sink = rx.await??;
        assert!(!runner.extensions.local_streams.is_task_pending(&replay_key));

        // Replaying the exact same batch returns Ok(()) without re-registering `pending_tasks`.
        runner.handle_run_task_batch(
            &mut ctx,
            replay_key.job_id,
            replay_key.stage,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            pipelined_definition(valid_plan, 1),
            TaskBatchContext::Worker(session),
            vec![],
        )?;
        assert!(!runner.extensions.local_streams.is_task_pending(&replay_key));
        assert!(runner.deferred_running.is_empty());
        Ok(())
    })
}

#[test]
fn job_local_stream_cleanup_and_close_job_clear_pending_and_deferred_running()
-> Result<(), TestError> {
    use datafusion_proto::protobuf::PhysicalPlanNode;
    use prost::Message;

    use crate::driver::TaskStatus;

    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let worker_ctx = task_context_with_shuffle();
        let mut runner = TaskRunnerActor::new(worker_components(
            &mut system,
            "cleanup-and-close",
            Arc::clone(&worker_ctx),
        )?);
        let dummy = task_runner(&mut system, "cleanup-and-close-dummy")?;
        let mut ctx = ActorContext::new(&dummy);
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);
        let valid_plan: Arc<[u8]> = Arc::from(PhysicalPlanNode::default().encode_to_vec());

        let key1 = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        let key2 = TaskKey {
            job_id: JobId::from(2),
            stage: 0,
            partition: 0,
            attempt: 0,
        };

        for key in [&key1, &key2] {
            runner.handle_run_task_batch(
                &mut ctx,
                key.job_id,
                key.stage,
                vec![TaskAttempt {
                    partition: 0,
                    attempt: 0,
                }],
                pipelined_definition(Arc::clone(&valid_plan), 1),
                TaskBatchContext::Worker(Arc::clone(&session)),
                vec![],
            )?;
            runner.handle_report_task_status(
                &mut ctx,
                key.clone(),
                TaskStatus::Running,
                None,
                None,
                vec![],
            );
            assert!(runner.extensions.local_streams.is_task_pending(key));
            assert!(runner.deferred_running.contains(key));
        }

        // Stage-level cleanup preserves both `pending_tasks` and `deferred_running`.
        runner.handle_clean_up_local_streams(JobId::from(1), Some(0));
        assert!(runner.extensions.local_streams.is_task_pending(&key1));
        assert!(runner.deferred_running.contains(&key1));

        // Job-level `CleanUpLocalStreams(job1, None)` clears both for job 1, leaving job 2 intact.
        runner.handle_clean_up_local_streams(JobId::from(1), None);
        assert!(!runner.extensions.local_streams.is_task_pending(&key1));
        assert!(!runner.deferred_running.contains(&key1));
        assert!(runner.extensions.local_streams.is_task_pending(&key2));
        assert!(runner.deferred_running.contains(&key2));

        // `CloseJob(job2)` clears both for job 2.
        runner.handle_close_job(JobId::from(2));
        assert!(!runner.extensions.local_streams.is_task_pending(&key2));
        assert!(!runner.deferred_running.contains(&key2));
        Ok(())
    })
}

#[test]
fn waiter_turnover_race_with_real_timers_fires_only_rearmed_probe() -> Result<(), TestError> {
    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "waiter-turnover-real-timers")?;
        let plan = encode_memory_plan(&[vec![batch(1)?]], schema())?;
        let definition = pipelined_definition(plan, 1);
        let context = task_context_with_shuffle();

        let gate = BlockingGate::acquire().await?;

        // t = 0: Waiter 1 arrives before admission (schedules probe 1 for t = 1000ms).
        let start = tokio::time::Instant::now();
        let waiter1 = fetch(&runner, keys(&[0], &[0])).await??;

        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            definition,
            context,
        )
        .await??;

        // Waiter 1 drops and waiter 2 joins while task is pending (probes -> 2, no timer).
        drop(waiter1);
        let mut waiter2 = fetch(&runner, keys(&[0], &[0])).await??;

        // t = 400ms: `StopTask` unregisters task -> schedules probe 3 for t = 1400ms.
        tokio::time::advance(Duration::from_millis(400)).await;
        yield_tasks().await;
        runner
            .send(TaskRunnerMessage::StopTask {
                key: TaskKey {
                    job_id: JobId::from(1),
                    stage: 0,
                    partition: 0,
                    attempt: 0,
                },
            })
            .await
            .map_err(|e| e.to_string())?;
        yield_tasks().await;

        // t = 1100ms (past stale probe 1 at t = 1000ms): waiter 2 must still be waiting!
        tokio::time::advance(Duration::from_millis(700)).await;
        yield_tasks().await;
        assert!(futures::poll!(waiter2.next()).is_pending());

        // t = 1399ms (just before re-armed probe 3 at t = 1400ms): still waiting.
        // Note: `BlockingGate` holds a `spawn_blocking` task, which inhibits Tokio's
        // paused-clock auto-advance, so advance time explicitly.
        tokio::time::advance(Duration::from_millis(299)).await;
        yield_tasks().await;
        assert!(futures::poll!(waiter2.next()).is_pending());

        // t = 1400ms: re-armed probe 3 fires at the exact full timeout from `StopTask`.
        tokio::time::advance(Duration::from_millis(1)).await;
        yield_tasks().await;
        let Some(Err(error)) = waiter2.next().await else {
            return Err("waiter 2 must time out at probe 3".into());
        };
        assert_eq!(start.elapsed(), Duration::from_millis(1400));
        assert!(
            error
                .to_string()
                .contains("local stream is not created within the expected time")
        );

        gate.release().await?;
        Ok(())
    })
}
