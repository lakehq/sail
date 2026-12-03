// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion_proto::protobuf::PhysicalPlanNode;
use log::{error, warn};
use prost::Message;
use sail_common::actor::{ActorAction, ActorContext};
use sail_common::config::GRPC_MAX_MESSAGE_LENGTH_DEFAULT;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::extension::{TaskCommitMessages, task_context_with_extension};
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
use crate::task_runner::{TaskBatchContext, TaskRunnerActor, TaskRunnerPlacement};
use crate::worker::r#gen::JobSession;
use crate::worker::{WorkerLocation, WorkerMessage, create_job_context};

/// The bytes of a task status report that are kept for everything but
/// the commit messages of the task, such as the message of an error.
const TASK_STATUS_REPORT_RESERVE: usize = 1024 * 1024;

/// The byte limit for the commit messages of one task status report. Larger
/// sets of messages are sent in several reports, each well within the message
/// size limit of the transport.
const TASK_STATUS_REPORT_COMMIT_MESSAGES: usize = 16 * 1024 * 1024;

impl TaskRunnerActor {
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
            TaskBatchContext::Worker(session) => {
                let TaskRunnerPlacement::Worker { context, .. } = &self.placement else {
                    return Err(ExecutionError::InternalError(
                        "worker task batch sent to driver task runner".to_string(),
                    ));
                };
                Self::resolve_job_context(&mut self.job_contexts, job_id, context, &session)?
            }
        };
        self.tasks.record_batch(job_id, stage, &tasks);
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
            // Each message must fit in one status report of the task.
            let commit_messages = Arc::new(TaskCommitMessages::with_limit(
                GRPC_MAX_MESSAGE_LENGTH_DEFAULT - TASK_STATUS_REPORT_RESERVE,
            ));
            let stream = TaskPreparation {
                session_id: self.session_id.clone(),
                handle: ctx.handle().clone(),
                celeborn: self.extensions.celeborn_streams.is_some(),
            }
            .stream(
                key.clone(),
                definition.clone(),
                proto.clone(),
                task_context_with_extension(&context, Arc::clone(&commit_messages)),
            );
            let (tx, rx) = oneshot::channel();
            self.signals.insert(key.clone(), tx);
            ctx.spawn(
                TaskMonitor::new(ctx.handle().clone(), key, stream, rx, commit_messages)
                    .supervise(),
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
        if let Some(signal) = self.signals.remove(&key) {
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
    ) -> ExecutionResult<Arc<TaskContext>> {
        if let Some(context) = job_contexts.get(&job_id) {
            return Ok(context.clone());
        }
        let context = Arc::new(create_job_context(worker, session.config_options()?));
        job_contexts.insert(job_id, context.clone());
        Ok(context)
    }

    pub(super) fn handle_close_job(&mut self, job_id: JobId) -> ActorAction {
        self.tasks.close_job(job_id);
        self.job_contexts.remove(&job_id);
        self.extensions.local_streams.remove_streams(job_id, None);
        self.signals.retain(|key, _| key.job_id != job_id);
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
        commit_messages: Vec<Vec<u8>>,
    ) -> ActorAction {
        if matches!(status, TaskStatus::Running)
            && message.is_none()
            && cause.is_none()
            && commit_messages.is_empty()
        {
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
            self.signals.remove(&key);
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
        let mut reports =
            commit_message_reports(commit_messages, TASK_STATUS_REPORT_COMMIT_MESSAGES);
        let last = reports.pop().unwrap_or_default();
        let mut action = ActorAction::Continue;
        match &mut self.placement {
            TaskRunnerPlacement::Driver { driver } => {
                let driver = driver.clone();
                let key = key.clone();
                ctx.spawn(async move {
                    for commit_messages in reports {
                        if driver
                            .send(DriverMessage::UpdateTask {
                                key: key.clone(),
                                status: TaskStatus::Running,
                                message: None,
                                cause: None,
                                commit_messages,
                                sequence: None,
                            })
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    let _ = driver
                        .send(DriverMessage::UpdateTask {
                            key,
                            status,
                            message,
                            cause,
                            commit_messages: last,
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
                match u64::try_from(reports.len())
                    .ok()
                    .and_then(|n| n.checked_add(1))
                    .and_then(|count| seq.checked_add(count).map(|next| (count, next)))
                {
                    Some((count, next_seq)) => {
                        *sequence = next_seq;
                        let driver = driver.core.clone();
                        let worker = worker.clone();
                        let retry_strategy = retry_strategy.clone();
                        let key = key.clone();
                        ctx.spawn(async move {
                            // Send intermediate commit-message chunks sequentially with
                            // `Running` status before the final status of the attempt,
                            // so every message is recorded before the attempt ends.
                            for (i, commit_messages) in reports.into_iter().enumerate() {
                                let chunk_seq = seq + i as u64;
                                let output = retry_strategy
                                    .run(|| {
                                        let driver = driver.clone();
                                        let key = key.clone();
                                        let commit_messages = commit_messages.clone();
                                        async move {
                                            driver
                                                .report_task_status(
                                                    key,
                                                    TaskStatus::Running,
                                                    None,
                                                    None,
                                                    commit_messages,
                                                    chunk_seq,
                                                )
                                                .await
                                        }
                                    })
                                    .await;
                                if let Err(error) = output {
                                    error!("failed to report task status with retries: {error}");
                                    let _ = worker.send(WorkerMessage::Shutdown).await;
                                    return;
                                }
                            }
                            let last_seq = seq + (count - 1);
                            let output = retry_strategy
                                .run(|| {
                                    let driver = driver.clone();
                                    let key = key.clone();
                                    let message = message.clone();
                                    let cause = cause.clone();
                                    let commit_messages = last.clone();
                                    async move {
                                        driver
                                            .report_task_status(
                                                key,
                                                status,
                                                message,
                                                cause,
                                                commit_messages,
                                                last_seq,
                                            )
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
                self.extensions
                    .local_streams
                    .fail_task_if_pending(&key, fail_cause);
            } else {
                self.extensions.local_streams.unregister_task(ctx, &key);
            }
        }
        action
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
            self.handle_report_task_status(ctx, key, TaskStatus::Running, None, None, vec![])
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

/// Groups the commit messages of a task into chunks of at most `limit` bytes,
/// with at least one message per chunk.
fn commit_message_reports(messages: Vec<Vec<u8>>, limit: usize) -> Vec<Vec<Vec<u8>>> {
    let mut reports = vec![];
    let mut report = vec![];
    let mut size: usize = 0;
    for message in messages {
        if !report.is_empty() && size.saturating_add(message.len()) > limit {
            reports.push(std::mem::take(&mut report));
            size = 0;
        }
        size = size.saturating_add(message.len());
        report.push(message);
    }
    if !report.is_empty() {
        reports.push(report);
    }
    reports
}

#[cfg(test)]
mod tests {
    use super::commit_message_reports;

    #[test]
    fn test_commit_message_reports() {
        assert_eq!(
            commit_message_reports(vec![], 4),
            Vec::<Vec<Vec<u8>>>::new()
        );
        let messages = || vec![vec![1, 2], vec![3, 4], vec![5]];
        assert_eq!(
            commit_message_reports(messages(), 0),
            vec![vec![vec![1, 2]], vec![vec![3, 4]], vec![vec![5]]]
        );
        assert_eq!(
            commit_message_reports(messages(), 4),
            vec![vec![vec![1, 2], vec![3, 4]], vec![vec![5]]]
        );
        assert_eq!(
            commit_message_reports(messages(), 5),
            vec![vec![vec![1, 2], vec![3, 4], vec![5]]]
        );
        // A message larger than the soft chunk target still forms a single report.
        assert_eq!(
            commit_message_reports(vec![vec![1, 2, 3, 4, 5], vec![6]], 3),
            vec![vec![vec![1, 2, 3, 4, 5]], vec![vec![6]]]
        );
    }
}
