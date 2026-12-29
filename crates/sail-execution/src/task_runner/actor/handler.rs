// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion_proto::protobuf::PhysicalPlanNode;
use log::{error, warn};
use prost::Message;
use sail_common::actor::{ActorAction, ActorContext};
use sail_common_datafusion::error::CommonErrorCause;
use tokio::sync::oneshot;

use crate::driver::{DriverMessage, TaskStatus};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{
    JobId, TaskAttempt, TaskKey, TaskKeyDisplay, TaskStreamKey, TaskStreamKeySet, WorkerId,
};
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamSink};
use crate::task::definition::{TaskDefinition, TaskOutputLocator};
use crate::task_runner::monitor::TaskMonitor;
use crate::task_runner::preparation::TaskPreparation;
use crate::task_runner::{
    TaskBatchContext, TaskRunnerActor, TaskRunnerMessage, TaskRunnerPlacement,
};
use crate::worker::r#gen::JobSession;
use crate::worker::{
    WorkerLocation, WorkerMessage, WorkerStorageSession, WorkerStorageState,
    create_job_context_with_storage,
};

fn flush_data_plane_timeout(task_stream_creation_timeout: Duration) -> Duration {
    if task_stream_creation_timeout.is_zero() {
        Duration::ZERO
    } else {
        Duration::from_secs(2).min(task_stream_creation_timeout / 2)
    }
}

impl TaskRunnerActor {
    pub(crate) const REPORT_STATUS_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

    pub(super) fn handle_run_task_batch(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        stage: usize,
        tasks: Vec<TaskAttempt>,
        definition: Arc<TaskDefinition>,
        context: TaskBatchContext,
        peers: Vec<WorkerLocation>,
    ) -> ExecutionResult<()> {
        // Peer tracking is independent of task admission, including canceled or replayed batches.
        if !peers.is_empty()
            && let TaskRunnerPlacement::Worker {
                worker_id,
                driver,
                peers: tracker,
                ..
            } = &mut self.placement
        {
            let peer_worker_ids = peers.iter().map(|peer| peer.worker_id).collect::<Vec<_>>();
            tracker.track(peers);
            let client = driver.core.clone();
            let worker_id = *worker_id;
            ctx.spawn(async move {
                if let Err(error) = client
                    .report_worker_known_peers(worker_id, peer_worker_ids)
                    .await
                {
                    warn!("failed to report worker known peers: {error}");
                }
            });
        }
        // Storage routes are applied before task admission (like peer tracking) so that a
        // replayed or empty batch returning Ok(()) still leaves the worker synchronized with
        // the driver's acknowledged route version.
        if let TaskBatchContext::Worker {
            storage_routes: Some(routes),
            ..
        } = &context
        {
            let TaskRunnerPlacement::Worker {
                context: worker_context,
                ..
            } = &self.placement
            else {
                return Err(ExecutionError::InternalError(
                    "worker task batch sent to driver task runner".to_string(),
                ));
            };
            let storage = self.storage_session.as_mut().ok_or_else(|| {
                ExecutionError::InternalError(
                    "worker task runner is missing storage session state".to_string(),
                )
            })?;
            storage.apply(worker_context, routes)?;
        }
        if !self.tasks.check_batch(job_id, stage, &tasks)? {
            return Ok(());
        }
        // Validate shared descriptions before admitting any task. Only descriptions are shared;
        // every task gets a fresh converter, executable plan, and shuffle reader/writer.
        let proto = Arc::new(PhysicalPlanNode::decode(definition.plan.as_ref()).map_err(
            |error| ExecutionError::InvalidArgument(format!("invalid physical plan: {error}")),
        )?);
        // Build the job context so task preparation converts the plan with the job's options.
        let context = match context {
            TaskBatchContext::Driver(context) => context,
            TaskBatchContext::Worker { session, .. } => {
                let TaskRunnerPlacement::Worker { context, .. } = &self.placement else {
                    return Err(ExecutionError::InternalError(
                        "worker task batch sent to driver task runner".to_string(),
                    ));
                };
                let storage = self
                    .storage_session
                    .as_ref()
                    .and_then(WorkerStorageState::session);
                Self::resolve_job_context(
                    &mut self.job_contexts,
                    job_id,
                    context,
                    &session,
                    storage,
                )?
            }
        };
        self.tasks.record_batch(job_id, stage, &tasks);
        let running = self.running.entry(job_id).or_default();
        for task in tasks {
            let key = task.task_key(job_id, stage);
            if matches!(
                definition.output.locator,
                TaskOutputLocator::Pipelined { .. }
            ) {
                self.extensions
                    .local_streams
                    .register_task(key.clone(), definition.output.channels());
            }
            let stream = TaskPreparation {
                session_id: self.session_id.clone(),
                handle: ctx.handle().clone(),
                celeborn: self.extensions.celeborn_streams.is_some(),
            }
            .stream(
                key.clone(),
                definition.clone(),
                proto.clone(),
                context.clone(),
            );
            let (tx, rx) = oneshot::channel();
            running.signals.insert(key.clone(), Some(tx));
            ctx.spawn(
                TaskMonitor::new(ctx.handle().clone(), key, stream, rx)
                    .supervise(self.runtime.clone()),
            );
        }
        Ok(())
    }

    pub(super) fn handle_stop_task(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskKey,
    ) -> ActorAction {
        self.tasks.cancel(&key);
        if let Some(signal) = self
            .running
            .get_mut(&key.job_id)
            .and_then(|job| job.signals.get_mut(&key))
            .and_then(Option::take)
        {
            let _ = signal.send(());
        }
        self.deferred_running.remove(&key);
        self.extensions.local_streams.unregister_task(ctx, &key);
        ActorAction::Continue
    }

    /// Returns the task context of a job on a worker, which is created on the first task batch
    /// of the job and dropped when the job is closed (a lost `CleanUpJob` keeps it until the
    /// worker stops, like the other per-job state).
    pub(super) fn resolve_job_context(
        job_contexts: &mut HashMap<JobId, Arc<TaskContext>>,
        job_id: JobId,
        worker: &TaskContext,
        session: &JobSession,
        storage: Option<&WorkerStorageSession>,
    ) -> ExecutionResult<Arc<TaskContext>> {
        if let Some(context) = job_contexts.get(&job_id)
            && storage.is_none_or(|storage| {
                storage
                    .runtime_env()
                    .is_none_or(|env| Arc::ptr_eq(&context.runtime_env(), env))
            })
        {
            return Ok(context.clone());
        }
        let context = Arc::new(create_job_context_with_storage(
            worker,
            session.config_options()?,
            storage,
        ));
        job_contexts.insert(job_id, context.clone());
        Ok(context)
    }

    pub(super) fn handle_close_job(
        &mut self,
        job_id: JobId,
        drained: oneshot::Sender<()>,
    ) -> ActorAction {
        self.tasks.close_job(job_id);
        self.job_contexts.remove(&job_id);
        self.extensions.local_streams.remove_streams(job_id, None);
        if let Some(job) = self.running.get_mut(&job_id) {
            for signal in job.signals.values_mut() {
                signal.take();
            }
            job.drained.push(drained);
        } else {
            let _ = drained.send(());
        }
        self.deferred_running.retain(|key| key.job_id != job_id);
        ActorAction::Continue
    }

    pub(super) fn handle_report_task_status(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskKey,
        status: TaskStatus,
        message: Option<String>,
        cause: Option<CommonErrorCause>,
    ) -> ActorAction {
        if matches!(status, TaskStatus::Running) && message.is_none() && cause.is_none() {
            if self.tasks.is_canceled(&key) || self.tasks.is_job_closed(key.job_id) {
                return ActorAction::Continue;
            }
            if self.extensions.local_streams.is_task_pending(&key) {
                self.deferred_running.insert(key);
                return ActorAction::Continue;
            }
        }
        let message = message.map(TaskStreamError::bound_message);
        let cause = cause.map(TaskStreamError::bound_cause);
        let is_terminal = !matches!(status, TaskStatus::Running);
        let fail_cause = if is_terminal {
            if let Some(job) = self.running.get_mut(&key.job_id) {
                job.signals.remove(&key);
                if job.signals.is_empty() {
                    for drained in job.drained.drain(..) {
                        let _ = drained.send(());
                    }
                    self.running.remove(&key.job_id);
                }
            }
            self.deferred_running.remove(&key);
            (matches!(status, TaskStatus::Failed)
                && !self.tasks.is_canceled(&key)
                && self.extensions.local_streams.is_task_pending(&key))
            .then(|| {
                cause.clone().unwrap_or_else(|| {
                    CommonErrorCause::Execution(
                        message
                            .clone()
                            .unwrap_or_else(|| format!("{} failed", TaskKeyDisplay(&key))),
                    )
                })
            })
        } else {
            None
        };
        let mut action = ActorAction::Continue;
        let mut data_plane_flush_rx = None;
        match &mut self.placement {
            TaskRunnerPlacement::Driver { driver } => {
                let driver = driver.clone();
                let key = key.clone();
                ctx.spawn(async move {
                    let _ = driver
                        .send(DriverMessage::UpdateTask {
                            key,
                            status,
                            message,
                            cause,
                            sequence: None,
                        })
                        .await;
                });
            }
            TaskRunnerPlacement::Worker {
                sequence,
                driver,
                worker,
                retry_strategy,
                ..
            } => {
                let seq = *sequence;
                match seq.checked_add(1) {
                    Some(next_seq) => {
                        *sequence = next_seq;
                        let flush_rx = if is_terminal {
                            self.storage_session
                                .as_ref()
                                .and_then(WorkerStorageState::trigger_failed_routes_flush)
                        } else {
                            None
                        };
                        data_plane_flush_rx = flush_rx.clone();
                        let driver = driver.core.clone();
                        let worker = worker.clone();
                        let retry_strategy = retry_strategy.clone();
                        let key = key.clone();
                        ctx.spawn(async move {
                            if let Some(mut flush_rx) = flush_rx {
                                let _ = tokio::time::timeout(
                                    Self::REPORT_STATUS_FLUSH_TIMEOUT,
                                    flush_rx.wait_for(|done| *done),
                                )
                                .await;
                            }
                            let output = retry_strategy
                                .run(|| {
                                    let driver = driver.clone();
                                    let key = key.clone();
                                    let message = message.clone();
                                    let cause = cause.clone();
                                    async move {
                                        driver
                                            .report_task_status(key, status, message, cause, seq)
                                            .await
                                    }
                                })
                                .await;
                            if let Err(error) = output {
                                error!("failed to report task status with retries: {error}");
                                let _ = worker.send(WorkerMessage::Shutdown).await;
                            }
                        });
                    }
                    None => {
                        error!("sequence number overflow");
                        action = ActorAction::Stop;
                    }
                }
            }
        }
        if is_terminal {
            if let Some(fail_cause) = fail_cause {
                let cap = flush_data_plane_timeout(
                    self.extensions.local_streams.task_stream_creation_timeout(),
                );
                if let Some(mut flush_rx) = data_plane_flush_rx
                    && !cap.is_zero()
                {
                    let handle = ctx.handle().clone();
                    ctx.spawn(async move {
                        let _ = tokio::time::timeout(cap, flush_rx.wait_for(|done| *done)).await;
                        let _ = handle
                            .send(TaskRunnerMessage::FailPendingLocalStream {
                                key,
                                cause: fail_cause,
                            })
                            .await;
                    });
                } else {
                    self.extensions
                        .local_streams
                        .fail_task_if_pending(&key, fail_cause);
                }
            } else {
                self.extensions.local_streams.unregister_task(ctx, &key);
            }
        }
        action
    }

    pub(super) fn handle_flush_failed_storage_routes(
        &mut self,
        ctx: &mut ActorContext<Self>,
        reply: oneshot::Sender<()>,
    ) -> ActorAction {
        if !matches!(self.placement, TaskRunnerPlacement::Worker { .. }) {
            let _ = reply.send(());
            return ActorAction::Continue;
        }
        let cap =
            flush_data_plane_timeout(self.extensions.local_streams.task_stream_creation_timeout());
        if cap.is_zero() {
            let _ = reply.send(());
            return ActorAction::Continue;
        }
        let Some(mut flush_rx) = self
            .storage_session
            .as_ref()
            .and_then(WorkerStorageState::trigger_failed_routes_flush)
        else {
            let _ = reply.send(());
            return ActorAction::Continue;
        };
        ctx.spawn(async move {
            let _ = tokio::time::timeout(cap, flush_rx.wait_for(|done| *done)).await;
            let _ = reply.send(());
        });
        ActorAction::Continue
    }

    pub(super) fn handle_fail_pending_local_stream(
        &mut self,
        key: TaskKey,
        cause: CommonErrorCause,
    ) -> ActorAction {
        self.extensions
            .local_streams
            .fail_task_if_pending(&key, cause);
        ActorAction::Continue
    }

    pub(super) fn handle_probe_pending_local_stream(
        &mut self,
        key: TaskStreamKey,
        probe: usize,
    ) -> ActorAction {
        self.extensions
            .local_streams
            .fail_stream_if_pending(&key, probe);
        ActorAction::Continue
    }

    pub(super) fn handle_create_local_stream(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskKey,
        channels: usize,
        replicas: usize,
        bounded: bool,
        schema: Arc<Schema>,
        result: oneshot::Sender<ExecutionResult<Box<dyn TaskStreamSink>>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(key.job_id) || self.tasks.is_canceled(&key) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        let output = self
            .extensions
            .local_streams
            .create_stream(&key, channels, replicas, bounded, schema);
        let deferred = self.deferred_running.remove(&key);
        let action = if output.is_ok() && deferred {
            self.handle_report_task_status(ctx, key, TaskStatus::Running, None, None)
        } else {
            ActorAction::Continue
        };
        if !matches!(action, ActorAction::Stop) {
            let _ = result.send(output);
        }
        action
    }

    pub(super) fn handle_create_storage_stream(
        &mut self,
        key: TaskStreamKey,
        schema: Arc<Schema>,
        context: Arc<TaskContext>,
        result: oneshot::Sender<ExecutionResult<Box<dyn TaskStreamChannelSink>>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(key.job_id)
            || self.tasks.is_canceled(&TaskKey::from(key.clone()))
        {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        let output = self
            .extensions
            .storage_streams()
            .and_then(|streams| streams.create_stream(key, schema, &context));
        let _ = result.send(output);
        ActorAction::Continue
    }

    pub(super) fn handle_create_celeborn_stream(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskKey,
        mappers: usize,
        channels: usize,
        schema: Arc<Schema>,
        result: oneshot::Sender<ExecutionResult<Box<dyn TaskStreamSink>>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(key.job_id) || self.tasks.is_canceled(&key) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        if let Some(streams) = self.extensions.celeborn_streams.clone() {
            ctx.spawn(async move {
                let output = streams
                    .create_stream(key, mappers, channels, schema)
                    .await
                    .map_err(ExecutionError::from);
                let _ = result.send(output);
            });
            return ActorAction::Continue;
        }
        let _ = result.send(Err(ExecutionError::InternalError(
            "Celeborn stream requested without a Celeborn shuffle backend".to_string(),
        )));
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_driver_stream(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskStreamKey,
        schema: Arc<Schema>,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(key.job_id) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        match &self.placement {
            TaskRunnerPlacement::Driver { .. } => {
                let _ = result.send(self.extensions.local_streams.fetch_stream(ctx, &key));
            }
            TaskRunnerPlacement::Worker { driver, .. } => {
                let client = driver.flight.clone();
                ctx.spawn(async move {
                    let _ = result.send(client.fetch_task_streams(key.into(), schema).await);
                });
            }
        }
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_worker_streams(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        keys: TaskStreamKeySet,
        schema: Arc<Schema>,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(keys.job_id) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        match &mut self.placement {
            TaskRunnerPlacement::Driver { driver } => {
                let driver = driver.clone();
                ctx.spawn(async move {
                    let _ = driver
                        .send(DriverMessage::FetchWorkerStreams {
                            worker_id,
                            keys,
                            schema,
                            result,
                        })
                        .await;
                });
            }
            TaskRunnerPlacement::Worker {
                worker_id: this_worker_id,
                ..
            } if worker_id == *this_worker_id => {
                let _ = result.send(self.extensions.local_streams.fetch_streams(ctx, &keys));
            }
            TaskRunnerPlacement::Worker { peers, .. } => match peers.get_client_set(worker_id) {
                Ok(client) => {
                    ctx.spawn(async move {
                        let _ = result.send(client.flight.fetch_task_streams(keys, schema).await);
                    });
                }
                Err(error) => {
                    let _ = result.send(Err(error));
                    return ActorAction::Continue;
                }
            },
        }
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_local_streams(
        &mut self,
        ctx: &mut ActorContext<Self>,
        keys: TaskStreamKeySet,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(keys.job_id) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        let _ = result.send(self.extensions.local_streams.fetch_streams(ctx, &keys));
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_storage_stream(
        &mut self,
        key: TaskStreamKey,
        schema: Arc<Schema>,
        context: Arc<TaskContext>,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(key.job_id) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        let output = self
            .extensions
            .storage_streams()
            .and_then(|streams| streams.fetch_stream(key, schema, &context));
        let _ = result.send(output);
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_celeborn_stream(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        stage: usize,
        channels: Vec<usize>,
        schema: Arc<Schema>,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        if self.tasks.is_job_closed(job_id) {
            let _ = result.send(Err(ExecutionError::InvalidArgument(
                "task or job has been canceled".into(),
            )));
            return ActorAction::Continue;
        }
        let streams = self.extensions.celeborn_streams.clone();
        ctx.spawn(async move {
            let output = match streams {
                Some(streams) => streams.fetch_stream(job_id, stage, channels, schema).await,
                None => Err(DataFusionError::Internal(
                    "Celeborn stream requested without a Celeborn shuffle backend".to_string(),
                )),
            };
            let _ = result.send(output.map_err(ExecutionError::from));
        });
        ActorAction::Continue
    }

    pub(super) fn handle_clean_up_local_streams(
        &mut self,
        job_id: JobId,
        stage: Option<usize>,
    ) -> ActorAction {
        if stage.is_none() {
            self.deferred_running.retain(|key| key.job_id != job_id);
        }
        self.extensions.local_streams.remove_streams(job_id, stage);
        ActorAction::Continue
    }

    pub(super) fn handle_clean_up_storage_streams(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        stage: Option<usize>,
        context: Arc<TaskContext>,
    ) -> ActorAction {
        if let Some(streams) = self.extensions.storage_streams.clone() {
            ctx.spawn(async move {
                if let Err(error) = streams.remove_streams(job_id, stage, &context).await {
                    warn!("failed to remove storage shuffle data for job {job_id}: {error}");
                }
            });
        }
        ActorAction::Continue
    }

    pub(super) fn handle_clean_up_celeborn_streams(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        stage: Option<usize>,
    ) -> ActorAction {
        if let Some(streams) = self.extensions.celeborn_streams.clone() {
            let unregister = matches!(self.placement, TaskRunnerPlacement::Driver { .. });
            ctx.spawn(async move {
                if let Err(error) = streams.remove_streams(job_id, stage, unregister).await {
                    warn!("failed to remove Celeborn shuffle data for job {job_id}: {error}");
                }
            });
        }
        ActorAction::Continue
    }

    pub(super) fn handle_shutdown(&mut self) -> ActorAction {
        ActorAction::Stop
    }
}
