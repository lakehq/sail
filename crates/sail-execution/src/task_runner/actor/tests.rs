// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{AsArray, Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::prelude::SessionContext;
use datafusion_proto::protobuf::PhysicalPlanNode;
use futures::StreamExt;
use prost::Message;
use sail_common::actor::{Actor, ActorContext, ActorHandle, ActorSystem};
use sail_common_datafusion::error::{CommonErrorCause, RemoteError};
use tokio::sync::oneshot;

use crate::driver::{DriverClientSet, TaskStatus};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{DriverId, JobId, TaskAttempt, TaskKey, TaskStreamKeySet, WorkerId};
use crate::rpc::ClientOptions;
use crate::stream::local::LocalStreamManager;
use crate::stream::writer::{TaskStreamSink, TaskStreamWriteState};
use crate::task::definition::{
    TaskDefinition, TaskOutput, TaskOutputDistribution, TaskOutputLocator,
};
use crate::task_runner::{
    TaskBatchContext, TaskRunnerActor, TaskRunnerComponents, TaskRunnerExtensions,
    TaskRunnerMessage, TaskRunnerPlacement,
};
use crate::test_utils::{
    BlockingGate, TestError, encode_memory_plan, fetch_local_streams as fetch,
    run_paused_single_blocking_thread, run_task_batch, task_context_with_shuffle,
    test_config_and_runtime, test_task_runner as task_runner, yield_tasks,
};
use crate::worker::r#gen::JobSession;
use crate::worker::peer_tracker::{PeerTracker, PeerTrackerOptions};
use crate::worker::{WorkerActor, WorkerOptions};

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
    worker_components_with_driver_port(system, name, context, 1)
}

fn worker_components_with_driver_port(
    system: &mut ActorSystem,
    name: &str,
    context: Arc<TaskContext>,
    port: u16,
) -> Result<TaskRunnerComponents, TestError> {
    let (config, runtime) = test_config_and_runtime()?;
    let worker_options = WorkerOptions::new(&config, runtime, SessionContext::new());
    let local_streams = LocalStreamManager::new((&worker_options).into());
    let driver = DriverClientSet::new(
        DriverId::from(1),
        ClientOptions {
            enable_tls: false,
            host: "127.0.0.1".to_string(),
            port,
            flight_connection_count: std::num::NonZeroUsize::MIN,
            flight_initial_stream_window_size: None,
            flight_initial_connection_window_size: None,
            runtime: worker_options.runtime.clone(),
        },
    );
    let runtime = worker_options.runtime.clone();
    let peers = Box::new(PeerTracker::new(PeerTrackerOptions::from(&worker_options)));
    let retry_strategy = worker_options.rpc_retry_strategy.clone();
    let worker = system.spawn::<WorkerActor>(worker_options);
    Ok(TaskRunnerComponents {
        runtime,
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
        TaskBatchContext::Worker {
            session: Arc::clone(&session1),
            storage_routes: None,
        },
        vec![],
    );
    assert!(matches!(
        invalid_output,
        Err(ExecutionError::InvalidArgument(_))
    ));
    assert!(runner.job_contexts.is_empty());

    // Interleaved batches for JobId(1) and JobId(2) create one isolated context per job.
    let first_1 = TaskRunnerActor::resolve_job_context(
        &mut runner.job_contexts,
        job1,
        &worker,
        &session1,
        None,
    )?;
    let first_2 = TaskRunnerActor::resolve_job_context(
        &mut runner.job_contexts,
        job2,
        &worker,
        &session2,
        None,
    )?;
    let second_1 = TaskRunnerActor::resolve_job_context(
        &mut runner.job_contexts,
        job1,
        &worker,
        &session1,
        None,
    )?;
    let second_2 = TaskRunnerActor::resolve_job_context(
        &mut runner.job_contexts,
        job2,
        &worker,
        &session2,
        None,
    )?;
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
    runner.handle_close_job(job1, oneshot::channel().0);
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
        TaskBatchContext::Worker {
            session: session1,
            storage_routes: None,
        },
        vec![],
    );
    assert!(late_output.is_err());
    assert!(!runner.job_contexts.contains_key(&job1));
    assert_eq!(runner.job_contexts.len(), 1);

    runner.handle_close_job(job2, oneshot::channel().0);
    assert!(runner.job_contexts.is_empty());
    Ok(())
}

fn empty_plan() -> Arc<[u8]> {
    Arc::from(PhysicalPlanNode::default().encode_to_vec())
}

fn task_key(job_id: u64, partition: usize) -> TaskKey {
    TaskKey {
        job_id: JobId::from(job_id),
        stage: 0,
        partition,
        attempt: 0,
    }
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

struct DirectWorkerHarness {
    _system: ActorSystem,
    runner: TaskRunnerActor,
    ctx: ActorContext<TaskRunnerActor>,
    session: Arc<JobSession>,
}

impl DirectWorkerHarness {
    fn new(name: &str) -> Result<Self, TestError> {
        Self::with_driver_port(name, 1)
    }

    fn with_driver_port(name: &str, port: u16) -> Result<Self, TestError> {
        let mut system = ActorSystem::new();
        let runner = TaskRunnerActor::new(worker_components_with_driver_port(
            &mut system,
            name,
            task_context_with_shuffle(),
            port,
        )?);
        let handle = task_runner(&mut system, &format!("{name}-handle"))?;
        let ctx = ActorContext::new(&handle);
        let session = Arc::new(JobSession::capture(&ConfigOptions::default())?);
        Ok(Self {
            _system: system,
            runner,
            ctx,
            session,
        })
    }

    fn sequence(&self) -> Result<u64, TestError> {
        match &self.runner.placement {
            TaskRunnerPlacement::Worker { sequence, .. } => Ok(*sequence),
            TaskRunnerPlacement::Driver { .. } => Err("expected worker placement".into()),
        }
    }

    fn admit(&mut self, key: &TaskKey, definition: Arc<TaskDefinition>) -> ExecutionResult<()> {
        self.runner.handle_run_task_batch(
            &mut self.ctx,
            key.job_id,
            key.stage,
            vec![TaskAttempt {
                partition: key.partition,
                attempt: key.attempt,
            }],
            definition,
            TaskBatchContext::Worker {
                session: Arc::clone(&self.session),
                storage_routes: None,
            },
            vec![],
        )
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
    run_paused_single_blocking_thread(|| async {
        // Part A: Full async `TaskRunnerActor` + `TaskPreparation` failure before `CreateLocalStream`.
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "early-prep-failure-async")?;
        let definition = pipelined_definition(empty_plan(), 1);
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
        let mut direct = DirectWorkerHarness::new("early-prep-failure-direct")?;
        let key = task_key(1, 0);
        direct.admit(&key, pipelined_definition(empty_plan(), 1))?;
        let mut reader = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key.task_stream_key(0))?;
        let seq_before = direct.sequence()?;

        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key.clone(),
            TaskStatus::Running,
            None,
            None,
        );
        assert_eq!(direct.sequence()?, seq_before);
        assert!(direct.runner.deferred_running.contains(&key));

        let start = tokio::time::Instant::now();
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key.clone(),
            TaskStatus::Failed,
            Some("prep failed".into()),
            Some(CommonErrorCause::CommitStateUnknown("ambiguous".into())),
        );
        // Only the single `Failed` report was forwarded; `Running` was never sent.
        assert_eq!(direct.sequence()?, seq_before + 1);
        assert!(!direct.runner.deferred_running.contains(&key));
        assert!(!direct.runner.extensions.local_streams.is_task_pending(&key));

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
    run_paused_single_blocking_thread(|| async {
        // Part A: `StopTask` racing BEFORE `TaskMonitor::run` sends `Running`.
        let mut direct = DirectWorkerHarness::new("stop-before-running-direct")?;
        let key0 = task_key(1, 0);
        direct.admit(&key0, pipelined_definition(empty_plan(), 1))?;
        let mut direct_reader = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key0.task_stream_key(0))?;
        let seq_before = direct.sequence()?;

        direct
            .runner
            .handle_stop_task(&mut direct.ctx, key0.clone());
        assert!(
            !direct
                .runner
                .extensions
                .local_streams
                .is_task_pending(&key0)
        );
        assert!(!direct.runner.deferred_running.contains(&key0));

        // Late `Running` report after `StopTask` must be dropped, not forwarded or deferred.
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key0.clone(),
            TaskStatus::Running,
            None,
            None,
        );
        assert_eq!(direct.sequence()?, seq_before);
        assert!(!direct.runner.deferred_running.contains(&key0));

        // Subsequent `Canceled` report must not inject a `"task canceled"` error into the stream.
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key0,
            TaskStatus::Canceled,
            Some("task canceled".into()),
            None,
        );
        assert!(futures::poll!(direct_reader.next()).is_pending());

        // Part B: Full async `TaskRunnerActor`: `StopTask` during preparation re-arms the
        // orphaned waiter cleanly (invalidating stale pre-admission probe) and retry attempt 1 succeeds.
        let mut system = ActorSystem::new();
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
                key: task_key(1, 0),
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

#[tokio::test]
async fn blocking_task_forwards_running_status_immediately_without_deferral()
-> Result<(), TestError> {
    let mut direct = DirectWorkerHarness::new("blocking-immediate-running")?;
    let key = task_key(1, 0);

    direct.admit(&key, blocking_definition(empty_plan(), 1))?;
    assert!(!direct.runner.extensions.local_streams.is_task_pending(&key));

    let seq_before = direct.sequence()?;
    direct.runner.handle_report_task_status(
        &mut direct.ctx,
        key.clone(),
        TaskStatus::Running,
        None,
        None,
    );
    assert_eq!(direct.sequence()?, seq_before + 1);
    assert!(!direct.runner.deferred_running.contains(&key));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn pre_admission_timeout_on_channel_zero_suppresses_running_and_fails_channel_one()
-> Result<(), TestError> {
    let mut direct = DirectWorkerHarness::new("preadmission-ch0-timeout")?;
    let key = task_key(1, 0);

    // Pre-admission fetches on channels 0 and 1; channel 0 times out before `RunTaskBatch`.
    let mut ch0 = direct
        .runner
        .extensions
        .local_streams
        .fetch_stream(&mut direct.ctx, &key.task_stream_key(0))?;
    let mut ch1 = direct
        .runner
        .extensions
        .local_streams
        .fetch_stream(&mut direct.ctx, &key.task_stream_key(1))?;
    direct
        .runner
        .handle_probe_pending_local_stream(key.task_stream_key(0), 1);
    assert!(matches!(ch0.next().await, Some(Err(_))));
    assert!(futures::poll!(ch1.next()).is_pending());

    // Late `RunTaskBatch` arrives and defers `Running`.
    direct.admit(&key, pipelined_definition(empty_plan(), 2))?;
    assert!(direct.runner.extensions.local_streams.is_task_pending(&key));

    let seq_before = direct.sequence()?;
    direct.runner.handle_report_task_status(
        &mut direct.ctx,
        key.clone(),
        TaskStatus::Running,
        None,
        None,
    );
    assert_eq!(direct.sequence()?, seq_before);
    assert!(direct.runner.deferred_running.contains(&key));

    // `CreateLocalStream` fails due to channel 0 already being `Failed`.
    // `Running` must NOT be sent, `deferred_running` must be cleared, and the task must stay pending.
    let (tx, rx) = oneshot::channel();
    direct.runner.handle_create_local_stream(
        &mut direct.ctx,
        key.clone(),
        2,
        1,
        false,
        schema(),
        tx,
    );
    assert!(rx.await?.is_err());
    assert_eq!(direct.sequence()?, seq_before);
    assert!(!direct.runner.deferred_running.contains(&key));
    assert!(direct.runner.extensions.local_streams.is_task_pending(&key));

    // Subsequent `Failed` report wakes still-`Pending` channel 1 immediately.
    let start = tokio::time::Instant::now();
    direct.runner.handle_report_task_status(
        &mut direct.ctx,
        key.clone(),
        TaskStatus::Failed,
        Some("create stream failed".into()),
        Some(CommonErrorCause::Execution("create stream failed".into())),
    );
    assert_eq!(direct.sequence()?, seq_before + 1);
    assert!(!direct.runner.extensions.local_streams.is_task_pending(&key));
    let Some(Err(error)) = ch1.next().await else {
        return Err("channel 1 must wake immediately on TaskStatus::Failed".into());
    };
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(error.to_string().contains("create stream failed"));
    Ok(())
}

#[tokio::test]
async fn rejected_or_replayed_task_batches_do_not_mutate_pending_or_deferred_state()
-> Result<(), TestError> {
    let mut direct = DirectWorkerHarness::new("rejected-replayed-batches")?;
    let plan = empty_plan();

    // 1. Invalid physical plan bytes.
    let invalid_key = task_key(1, 0);
    assert!(
        direct
            .admit(&invalid_key, pipelined_definition(Arc::from(vec![0xff]), 1))
            .is_err()
    );
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&invalid_key)
    );
    assert!(direct.runner.deferred_running.is_empty());

    // 2. Empty batch.
    direct.runner.handle_run_task_batch(
        &mut direct.ctx,
        JobId::from(1),
        0,
        vec![],
        pipelined_definition(Arc::clone(&plan), 1),
        TaskBatchContext::Worker {
            session: Arc::clone(&direct.session),
            storage_routes: None,
        },
        vec![],
    )?;
    assert!(direct.runner.deferred_running.is_empty());

    // 3. Canceled batch.
    let canceled_key = task_key(1, 1);
    direct
        .runner
        .handle_stop_task(&mut direct.ctx, canceled_key.clone());
    assert!(
        direct
            .admit(&canceled_key, pipelined_definition(Arc::clone(&plan), 1))
            .is_err()
    );
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&canceled_key)
    );
    assert!(direct.runner.deferred_running.is_empty());

    // 4. Closed job batch.
    let closed_key = task_key(2, 0);
    direct
        .runner
        .handle_close_job(closed_key.job_id, oneshot::channel().0);
    assert!(
        direct
            .admit(&closed_key, pipelined_definition(Arc::clone(&plan), 1))
            .is_err()
    );
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&closed_key)
    );
    assert!(direct.runner.deferred_running.is_empty());

    // 5. Replay of an already-admitted batch whose stream was already created.
    let replay_key = task_key(3, 0);
    direct.admit(&replay_key, pipelined_definition(Arc::clone(&plan), 1))?;
    let (tx, rx) = oneshot::channel();
    direct.runner.handle_create_local_stream(
        &mut direct.ctx,
        replay_key.clone(),
        1,
        1,
        false,
        schema(),
        tx,
    );
    let _sink = rx.await??;
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&replay_key)
    );

    // Replaying the exact same batch returns Ok(()) without re-registering the task as pending.
    direct.admit(&replay_key, pipelined_definition(plan, 1))?;
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&replay_key)
    );
    assert!(direct.runner.deferred_running.is_empty());
    Ok(())
}

#[tokio::test]
async fn close_job_cleans_worker_celeborn_cache_even_if_the_rpc_is_dropped() -> Result<(), TestError>
{
    use sail_celeborn::lifecycle::{
        LifecycleManagerActor, LifecycleManagerMessage, LifecycleManagerOptions,
        LocalLifecycleManager,
    };
    use sail_celeborn::master::MasterClientOptions;
    use sail_celeborn::shuffle::{ShuffleClient, ShuffleClientActor, ShuffleClientOptions};

    use crate::stream::celeborn::CelebornStreamManager;

    let mut direct = DirectWorkerHarness::new("close-celeborn")?;
    let mut system = ActorSystem::new();
    let manager = system.spawn::<LifecycleManagerActor>(LifecycleManagerOptions::new(
        "test",
        MasterClientOptions::new(vec![]),
    ));
    let client = ShuffleClient::new(
        system.spawn::<ShuffleClientActor>(ShuffleClientOptions::new(
            "test".into(),
            Arc::new(LocalLifecycleManager::new(manager.clone())),
            None,
            Default::default(),
        )),
    );
    direct.runner.extensions.celeborn_streams = Some(CelebornStreamManager::new(client.clone()));
    let key = task_key(1, 0);
    direct.admit(&key, pipelined_definition(empty_plan(), 1))?;
    // Simulate driver unregistration, leaving only the worker's cached ID.
    let shuffle_id = client.get_shuffle_id(1, 0).await?;
    let (reply, rx) = oneshot::channel();
    manager
        .send(LifecycleManagerMessage::UnregisterShuffleComplete {
            shuffle_id,
            result: Ok(()),
            reply,
        })
        .await
        .map_err(|e| e.to_string())?;
    rx.await??;
    assert_eq!(client.get_job_shuffle_ids(1).await?, vec![(0, shuffle_id)]);

    let (drained, rx) = oneshot::channel();
    drop(rx);
    direct
        .runner
        .receive(
            &mut direct.ctx,
            TaskRunnerMessage::CloseJob {
                job_id: key.job_id,
                drained,
            },
        )
        .await;
    yield_tasks().await;
    assert!(direct.runner.running.contains_key(&key.job_id));
    assert!(client.get_job_shuffle_ids(1).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn closing_a_job_waits_for_stopped_and_running_monitors() -> Result<(), TestError> {
    let mut direct = DirectWorkerHarness::new("close-drain")?;
    let first = task_key(1, 0);
    let second = task_key(1, 1);
    for key in [&first, &second] {
        direct.admit(key, pipelined_definition(empty_plan(), 1))?;
    }
    direct
        .runner
        .handle_stop_task(&mut direct.ctx, first.clone());
    let (tx, mut closed) = oneshot::channel();
    direct.runner.handle_close_job(first.job_id, tx);
    let (tx, mut replay) = oneshot::channel();
    direct.runner.handle_close_job(first.job_id, tx);
    assert!(
        direct
            .admit(&task_key(1, 2), pipelined_definition(empty_plan(), 1))
            .is_err()
    );
    for key in [second, first] {
        assert_eq!(closed.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert_eq!(replay.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key,
            TaskStatus::Canceled,
            None,
            None,
        );
    }
    assert_eq!(closed.try_recv(), Ok(()));
    assert_eq!(replay.try_recv(), Ok(()));
    assert!(direct.runner.running.is_empty());
    Ok(())
}

#[tokio::test]
async fn job_local_stream_cleanup_and_close_job_clear_pending_and_deferred_running()
-> Result<(), TestError> {
    let mut direct = DirectWorkerHarness::new("cleanup-and-close")?;
    let plan = empty_plan();
    let key1 = task_key(1, 0);
    let key2 = task_key(2, 0);

    for key in [&key1, &key2] {
        direct.admit(key, pipelined_definition(Arc::clone(&plan), 1))?;
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key.clone(),
            TaskStatus::Running,
            None,
            None,
        );
        assert!(direct.runner.extensions.local_streams.is_task_pending(key));
        assert!(direct.runner.deferred_running.contains(key));
    }

    // Stage-level cleanup preserves both pending tasks and `deferred_running`.
    direct
        .runner
        .handle_clean_up_local_streams(JobId::from(1), Some(0));
    assert!(
        direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&key1)
    );
    assert!(direct.runner.deferred_running.contains(&key1));

    // Job-level `CleanUpLocalStreams(job1, None)` clears both for job 1, leaving job 2 intact.
    direct
        .runner
        .handle_clean_up_local_streams(JobId::from(1), None);
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&key1)
    );
    assert!(!direct.runner.deferred_running.contains(&key1));
    assert!(
        direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&key2)
    );
    assert!(direct.runner.deferred_running.contains(&key2));

    // `CloseJob(job2)` clears both for job 2.
    direct
        .runner
        .handle_close_job(JobId::from(2), oneshot::channel().0);
    assert!(
        !direct
            .runner
            .extensions
            .local_streams
            .is_task_pending(&key2)
    );
    assert!(!direct.runner.deferred_running.contains(&key2));
    Ok(())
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

        // Waiter 1 drops and waiter 2 joins while task is pending (probes stays 1, no timer).
        drop(waiter1);
        let mut waiter2 = fetch(&runner, keys(&[0], &[0])).await??;

        // t = 400ms: `StopTask` unregisters task -> schedules probe 2 for t = 1400ms.
        tokio::time::advance(Duration::from_millis(400)).await;
        yield_tasks().await;
        runner
            .send(TaskRunnerMessage::StopTask {
                key: task_key(1, 0),
            })
            .await
            .map_err(|e| e.to_string())?;
        yield_tasks().await;

        // t = 1100ms (past stale probe 1 at t = 1000ms): waiter 2 must still be waiting!
        tokio::time::advance(Duration::from_millis(700)).await;
        yield_tasks().await;
        assert!(futures::poll!(waiter2.next()).is_pending());

        // t = 1399ms (just before re-armed probe 2 at t = 1400ms): still waiting.
        // Note: `BlockingGate` holds a `spawn_blocking` task, which inhibits Tokio's
        // paused-clock auto-advance, so advance time explicitly.
        tokio::time::advance(Duration::from_millis(299)).await;
        yield_tasks().await;
        assert!(futures::poll!(waiter2.next()).is_pending());

        // t = 1400ms: re-armed probe 2 fires at the exact full timeout from `StopTask`.
        tokio::time::advance(Duration::from_millis(1)).await;
        yield_tasks().await;
        let Some(Err(error)) = waiter2.next().await else {
            return Err("waiter 2 must time out at probe 2".into());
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

#[test]
fn early_preparation_failure_retains_cause_for_unfetched_channels_after_late_stop_task()
-> Result<(), TestError> {
    run_paused_single_blocking_thread(|| async {
        // Part A: Full async `TaskRunnerActor` with a 2-channel task failing in preparation:
        // channel 0 is fetched before failure, channel 1 is unseen until after a late `StopTask`.
        let mut system = ActorSystem::new();
        let runner = task_runner(&mut system, "early-prep-unfetched-channels-async")?;
        let definition = pipelined_definition(empty_plan(), 2);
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

        let mut p0_ch0 = fetch(&runner, keys(&[0], &[0])).await??;
        let start = tokio::time::Instant::now();
        gate.release().await?;

        let Some(Err(p0_ch0_err)) = p0_ch0.next().await else {
            return Err("fetched channel 0 must wake immediately on prep failure".into());
        };
        assert_eq!(start.elapsed(), Duration::ZERO);
        let p0_ch0_msg = p0_ch0_err.to_string();
        assert!(
            !p0_ch0_msg.contains("local stream is not created within the expected time"),
            "unexpected timeout error: {p0_ch0_msg}"
        );

        // Late `StopTask` for the failed task must not erase its retained failure cause.
        runner
            .send(TaskRunnerMessage::StopTask {
                key: task_key(1, 0),
            })
            .await
            .map_err(|e| e.to_string())?;
        yield_tasks().await;

        let Err(ExecutionError::RemoteError(RemoteError { cause })) =
            fetch(&runner, keys(&[0], &[1])).await?
        else {
            return Err("expected RemoteError for unseen channel 1".into());
        };
        let cause_msg = cause.to_string();
        assert!(
            !cause_msg.contains("local stream is not created within the expected time"),
            "unexpected timeout error for unseen channel 1: {cause_msg}"
        );

        // Part B: Direct `TaskRunnerActor` checks verifying exact structured `RemoteError`
        // via `handle_fetch_local_streams` after late `StopTask` for both partially-fetched
        // (partition 0) and never-fetched (partition 1) 2-channel tasks.
        let mut direct = DirectWorkerHarness::new("early-prep-unfetched-channels-direct")?;
        let key0 = task_key(1, 0);
        direct.admit(&key0, pipelined_definition(empty_plan(), 2))?;
        let mut ch0 = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key0.task_stream_key(0))?;

        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key0.clone(),
            TaskStatus::Failed,
            Some("prep failed".into()),
            Some(CommonErrorCause::CommitStateUnknown("ambiguous".into())),
        );
        let Some(Err(ch0_err)) = ch0.next().await else {
            return Err("channel 0 must wake immediately on TaskStatus::Failed".into());
        };
        assert!(matches!(
            CommonErrorCause::from(ch0_err),
            CommonErrorCause::CommitStateUnknown(ref m) if m == "ambiguous"
        ));

        // Late `StopTask` and duplicate `Canceled` report must preserve the failed task's cause.
        direct
            .runner
            .handle_stop_task(&mut direct.ctx, key0.clone());
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key0,
            TaskStatus::Canceled,
            Some("task canceled".into()),
            None,
        );

        let (tx, rx) = oneshot::channel();
        direct
            .runner
            .handle_fetch_local_streams(&mut direct.ctx, keys(&[0], &[1]), tx);
        let Err(ExecutionError::RemoteError(RemoteError { cause })) = rx.await? else {
            return Err("FetchLocalStreams for unseen channel 1 must return RemoteError".into());
        };
        assert!(!cause.is_retryable());
        assert!(matches!(
            cause,
            CommonErrorCause::CommitStateUnknown(ref m) if m == "ambiguous"
        ));

        // Partition 1: 2-channel task fails before any consumer fetches either channel.
        let key1 = task_key(1, 1);
        direct.admit(&key1, pipelined_definition(empty_plan(), 2))?;
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key1.clone(),
            TaskStatus::Failed,
            Some("fast prep failure".into()),
            Some(CommonErrorCause::CommitStateUnknown("fast-fail".into())),
        );
        direct.runner.handle_stop_task(&mut direct.ctx, key1);

        for channel in [0, 1] {
            let (tx, rx) = oneshot::channel();
            direct
                .runner
                .handle_fetch_local_streams(&mut direct.ctx, keys(&[1], &[channel]), tx);
            let Err(ExecutionError::RemoteError(RemoteError { cause })) = rx.await? else {
                return Err(format!(
                    "FetchLocalStreams for never-fetched channel {channel} must return RemoteError"
                )
                .into());
            };
            assert!(!cause.is_retryable());
            assert!(matches!(
                cause,
                CommonErrorCause::CommitStateUnknown(ref m) if m == "fast-fail"
            ));
        }
        Ok(())
    })
}

#[tokio::test]
async fn handle_report_task_status_bounds_huge_message_and_cause_sent_to_driver()
-> Result<(), TestError> {
    use sail_common::config::GRPC_MAX_MESSAGE_LENGTH_DEFAULT;
    use sail_common::server::ServerBuilder;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio_util::task::AbortOnDropHandle;
    use tonic::codec::CompressionEncoding;
    use tonic::{Request, Response, Status};

    use crate::driver::r#gen::driver_service_server::{DriverService, DriverServiceServer};
    use crate::driver::r#gen::{
        GetStorageCredentialsRequest, GetStorageCredentialsResponse, RegisterWorkerRequest,
        RegisterWorkerResponse, ReportFailedStorageRoutesRequest,
        ReportFailedStorageRoutesResponse, ReportMetricsRequest, ReportMetricsResponse,
        ReportTaskStatusRequest, ReportTaskStatusResponse, ReportWorkerHeartbeatRequest,
        ReportWorkerHeartbeatResponse, ReportWorkerKnownPeersRequest,
        ReportWorkerKnownPeersResponse,
    };
    use crate::rpc::server_options;
    use crate::stream::error::{MAX_STATUS_CAUSE_JSON_BYTES, MAX_STATUS_MESSAGE_BYTES};

    struct CapturingDriverService {
        tx: mpsc::UnboundedSender<ReportTaskStatusRequest>,
    }

    #[tonic::async_trait]
    impl DriverService for CapturingDriverService {
        async fn register_worker(
            &self,
            _request: Request<RegisterWorkerRequest>,
        ) -> Result<Response<RegisterWorkerResponse>, Status> {
            Ok(Response::new(RegisterWorkerResponse {}))
        }

        async fn report_worker_heartbeat(
            &self,
            _request: Request<ReportWorkerHeartbeatRequest>,
        ) -> Result<Response<ReportWorkerHeartbeatResponse>, Status> {
            Ok(Response::new(ReportWorkerHeartbeatResponse {}))
        }

        async fn report_worker_known_peers(
            &self,
            _request: Request<ReportWorkerKnownPeersRequest>,
        ) -> Result<Response<ReportWorkerKnownPeersResponse>, Status> {
            Ok(Response::new(ReportWorkerKnownPeersResponse {}))
        }

        async fn report_task_status(
            &self,
            request: Request<ReportTaskStatusRequest>,
        ) -> Result<Response<ReportTaskStatusResponse>, Status> {
            let _ = self.tx.send(request.into_inner());
            Ok(Response::new(ReportTaskStatusResponse {}))
        }

        async fn report_metrics(
            &self,
            _request: Request<ReportMetricsRequest>,
        ) -> Result<Response<ReportMetricsResponse>, Status> {
            Ok(Response::new(ReportMetricsResponse {}))
        }

        async fn get_storage_credentials(
            &self,
            _request: Request<GetStorageCredentialsRequest>,
        ) -> Result<Response<GetStorageCredentialsResponse>, Status> {
            Err(Status::unimplemented("storage credentials not configured"))
        }

        async fn report_failed_storage_routes(
            &self,
            _request: Request<ReportFailedStorageRoutesRequest>,
        ) -> Result<Response<ReportFailedStorageRoutesResponse>, Status> {
            Ok(Response::new(ReportFailedStorageRoutesResponse {}))
        }
    }

    with_timeout(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let service = DriverServiceServer::new(CapturingDriverService { tx })
            .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Zstd);
        let _server = AbortOnDropHandle::new(tokio::spawn(async move {
            ServerBuilder::new("test-driver-capture", server_options())
                .add_service(service, None)
                .await
                .serve(listener, std::future::pending())
                .await
                .map_err(|e| e.to_string())
        }));

        let mut direct =
            DirectWorkerHarness::with_driver_port("report-status-bounds-driver-rpc", port)?;
        let key = task_key(1, 0);
        direct.admit(&key, pipelined_definition(empty_plan(), 2))?;
        let mut ch0 = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key.task_stream_key(0))?;

        let raw_message = format!("HEAD_MSG:{}:TAIL_MSG", "\0".repeat(1024 * 1024));
        let raw_cause = CommonErrorCause::CommitStateUnknown(format!(
            "HEAD_CAUSE:{}:TAIL_CAUSE",
            "\0".repeat(1024 * 1024)
        ));
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key.clone(),
            TaskStatus::Failed,
            Some(raw_message),
            Some(raw_cause),
        );

        let request = rx.recv().await.ok_or("missing first task status report")?;
        let captured_message = request
            .message
            .ok_or("expected captured ReportTaskStatusRequest message")?;
        assert!(captured_message.len() <= MAX_STATUS_MESSAGE_BYTES);
        assert!(captured_message.starts_with("HEAD_MSG:"));
        assert!(captured_message.contains("\n[truncated]\n"));
        assert!(captured_message.ends_with(":TAIL_MSG"));

        let captured_cause_json = request
            .cause
            .ok_or("expected captured ReportTaskStatusRequest cause")?;
        assert!(captured_cause_json.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        let captured_cause: CommonErrorCause = serde_json::from_str(&captured_cause_json)?;
        assert!(!captured_cause.is_retryable());
        assert!(matches!(
            captured_cause,
            CommonErrorCause::CommitStateUnknown(ref text)
                if text.starts_with("HEAD_CAUSE:")
                    && text.contains("\n[truncated]\n")
                    && text.ends_with(":TAIL_CAUSE")
        ));

        let Some(Err(ch0_err)) = ch0.next().await else {
            return Err("channel 0 waiter must wake immediately on TaskStatus::Failed".into());
        };
        let ch0_cause = CommonErrorCause::from(ch0_err);
        assert_eq!(serde_json::to_string(&ch0_cause)?, captured_cause_json);

        let Err(ExecutionError::RemoteError(RemoteError { cause: ch1_cause })) = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key.task_stream_key(1))
        else {
            return Err("late fetch of channel 1 must return bounded RemoteError".into());
        };
        assert_eq!(serde_json::to_string(&ch1_cause)?, captured_cause_json);

        // Also verify huge `StreamAborted(Some(NonRetryable(...)))` bounds with exact parity
        // between `ReportTaskStatus` and woken/late local-stream fetches.
        let key2 = task_key(1, 1);
        direct.admit(&key2, pipelined_definition(empty_plan(), 2))?;
        let mut p1_ch0 = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key2.task_stream_key(0))?;
        let raw_aborted = CommonErrorCause::StreamAborted(Some(Box::new(
            CommonErrorCause::NonRetryable(Box::new(CommonErrorCause::Execution(format!(
                "ABT_HEAD:{}:ABT_TAIL",
                "\0".repeat(1024 * 1024)
            )))),
        )));
        direct.runner.handle_report_task_status(
            &mut direct.ctx,
            key2.clone(),
            TaskStatus::Failed,
            Some(format!(
                "ABT_MSG_HEAD:{}:ABT_MSG_TAIL",
                "\0".repeat(1024 * 1024)
            )),
            Some(raw_aborted),
        );
        let request2 = rx.recv().await.ok_or("missing second task status report")?;
        let captured_message2 = request2
            .message
            .ok_or("expected captured ReportTaskStatusRequest message for key2")?;
        assert!(captured_message2.len() <= MAX_STATUS_MESSAGE_BYTES);
        assert!(captured_message2.starts_with("ABT_MSG_HEAD:"));
        assert!(captured_message2.contains("\n[truncated]\n"));
        assert!(captured_message2.ends_with(":ABT_MSG_TAIL"));

        let captured_cause_json2 = request2
            .cause
            .ok_or("expected captured ReportTaskStatusRequest cause for key2")?;
        assert!(captured_cause_json2.len() <= MAX_STATUS_CAUSE_JSON_BYTES);

        let Some(Err(p1_ch0_err)) = p1_ch0.next().await else {
            return Err("partition 1 channel 0 waiter must wake on TaskStatus::Failed".into());
        };
        let p1_ch0_cause = CommonErrorCause::from(p1_ch0_err);
        let p1_ch0_json = serde_json::to_string(&p1_ch0_cause)?;
        assert_eq!(captured_cause_json2, p1_ch0_json);
        assert!(!p1_ch0_cause.is_retryable());
        assert!(matches!(
            p1_ch0_cause,
            CommonErrorCause::StreamAborted(Some(inner))
                if matches!(inner.as_ref(), CommonErrorCause::NonRetryable(_))
        ));
        let Err(ExecutionError::RemoteError(RemoteError {
            cause: p1_ch1_cause,
        })) = direct
            .runner
            .extensions
            .local_streams
            .fetch_stream(&mut direct.ctx, &key2.task_stream_key(1))
        else {
            return Err("late fetch of partition 1 channel 1 must return RemoteError".into());
        };
        assert_eq!(serde_json::to_string(&p1_ch1_cause)?, captured_cause_json2);
        Ok(())
    })
    .await
}
