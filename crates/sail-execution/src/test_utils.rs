// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::prelude::{SessionConfig, SessionContext};
use sail_common::actor::{ActorHandle, ActorSystem};
use sail_common::config::{AppConfig, SystemCatalogStore};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
use tokio::sync::oneshot;

use crate::driver::job_scheduler::event_reporter;
use crate::driver::{DriverActor, DriverComponents, DriverOptions};
use crate::error::ExecutionResult;
use crate::id::{DriverId, JobId, TaskAttempt, TaskStreamKeySet};
use crate::proto::{RemoteExecutionCodec, encode_remote_physical_plan};
use crate::stream::local::LocalStreamManager;
use crate::stream::reader::TaskStreamSource;
use crate::task::definition::TaskDefinition;
use crate::task_runner::{
    TaskBatchContext, TaskRunnerActor, TaskRunnerComponents, TaskRunnerExtensions,
    TaskRunnerMessage, TaskRunnerPlacement,
};
use crate::worker_manager::LocalWorkerManager;

pub(crate) type TestError = Box<dyn std::error::Error>;

/// Occupies the runtime's sole blocking thread so `TaskPreparation::spawn_blocking`
/// stays deterministically queued until released. Always unblocks on drop.
pub(crate) struct BlockingGate {
    release: Option<std::sync::mpsc::Sender<()>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl BlockingGate {
    pub(crate) async fn acquire() -> Result<Self, TestError> {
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

    pub(crate) async fn release(mut self) -> Result<(), TestError> {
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

pub(crate) fn test_config_and_runtime() -> Result<(AppConfig, RuntimeHandle), TestError> {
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
pub(crate) fn test_task_runner(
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
        std::sync::Arc::new(std::sync::OnceLock::new()),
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

pub(crate) fn run_paused_single_blocking_thread<F, Fut>(f: F) -> Result<(), TestError>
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

pub(crate) async fn yield_tasks() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

pub(crate) fn task_context_with_shuffle() -> Arc<TaskContext> {
    let config = SessionConfig::new()
        .with_extension(Arc::new(RepartitionBufferConfig::new(16)))
        .with_extension(Arc::new(ShuffleWriteConfig::new(1024 * 1024)));
    SessionContext::new_with_config(config).task_ctx()
}

pub(crate) fn encode_memory_plan(
    partitions: &[Vec<RecordBatch>],
    schema: SchemaRef,
) -> Result<Arc<[u8]>, TestError> {
    let plan = MemorySourceConfig::try_new_exec(partitions, schema, None)?;
    let bytes = encode_remote_physical_plan(&RemoteExecutionCodec, plan)?;
    Ok(Arc::from(bytes))
}

pub(crate) async fn fetch_local_streams(
    runner: &ActorHandle<TaskRunnerActor>,
    keys: TaskStreamKeySet,
) -> Result<ExecutionResult<TaskStreamSource>, TestError> {
    let (result, rx) = oneshot::channel();
    let message = TaskRunnerMessage::FetchLocalStreams { keys, result };
    runner.send(message).await.map_err(|e| e.to_string())?;
    Ok(rx.await?)
}

pub(crate) async fn run_task_batch(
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
