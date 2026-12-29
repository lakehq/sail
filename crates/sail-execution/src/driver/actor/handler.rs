// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use futures::TryStreamExt;
use log::{debug, error, info, warn};
use sail_celeborn::lifecycle::{LifecycleManagerActor, LocalLifecycleManager};
use sail_common::actor::{ActorAction, ActorContext, ActorHandle};
use sail_common_datafusion::catalog::TableAccessCleanup;
use sail_common_datafusion::error::CommonErrorCause;
use sail_data_source::listing::commit::AbortedWriteCleanup;
use sail_object_store::{StorageRoutes, VendedObjectStores};
use sail_physical_plan::range_split::range_split_from_batches;
use sail_python_udf::error::PyErrExtractor;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::driver::actor::DriverActor;
use crate::driver::job_scheduler::{JobAction, TaskState};
use crate::driver::output::{JobOutputItem, JobOutputOutcome};
use crate::driver::worker_scaler::{WorkerLaunchRequest, WorkerRetryRequest};
use crate::driver::{DriverMessage, TaskStatus};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{
    JobId, TaskAttempt, TaskKey, TaskKeyDisplay, TaskStreamKey, TaskStreamKeyDisplay,
    TaskStreamKeySet, WorkerId,
};
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::task::scheduling::{TaskAssignment, TaskAssignmentGetter, TaskStreamAssignment};
use crate::task_runner::{TaskBatchContext, TaskRunnerActor, TaskRunnerMessage};
use crate::worker::WorkerTaskBatch;

pub(super) struct TaskStatusUpdate {
    pub(super) key: TaskKey,
    pub(super) status: TaskStatus,
    pub(super) message: Option<String>,
    pub(super) cause: Option<CommonErrorCause>,
    pub(super) sequence: Option<u64>,
}

impl DriverActor {
    pub(super) fn handle_celeborn_get_lifecycle_manager(
        &mut self,
        result: oneshot::Sender<Option<ActorHandle<LifecycleManagerActor>>>,
    ) -> ActorAction {
        let _ = result.send(
            self.extensions
                .lifecycle_manager
                .as_ref()
                .map(LocalLifecycleManager::handle),
        );
        ActorAction::Continue
    }

    pub(super) fn handle_activate(
        &mut self,
        ctx: &mut ActorContext<Self>,
        result: oneshot::Sender<ExecutionResult<()>>,
    ) -> ActorAction {
        let output = if self.activated {
            Ok(())
        } else {
            info!("activating driver {}", self.options.driver_id);
            let count = self
                .task_assigner
                .request_initial_workers(self.options.worker_initial_count);
            self.worker_scaler
                .request_initial_workers(count)
                .and_then(|requests| self.start_worker_launch(ctx, requests))
                .inspect(|_| {
                    self.activated = true;
                })
        };
        if result.send(output).is_err() {
            warn!("failed to send driver activation result");
        }
        ActorAction::Continue
    }

    pub(super) fn handle_register_worker(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        host: String,
        port: u16,
        result: oneshot::Sender<ExecutionResult<()>>,
    ) -> ActorAction {
        info!("worker {worker_id} is available at {host}:{port}");
        let out = self.worker_pool.register_worker(ctx, worker_id, host, port);
        if out.is_ok() {
            self.worker_scaler.worker_registered(worker_id);
            self.task_assigner.activate_worker(worker_id);
            self.run_tasks(ctx);
            self.reconcile_worker_demands(ctx);
        }
        if result.send(out).is_err() {
            warn!("failed to send worker registration result");
        }
        ActorAction::Continue
    }

    pub(super) fn handle_worker_heartbeat(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
    ) -> ActorAction {
        self.worker_pool.update_worker_heartbeat(ctx, worker_id);
        ActorAction::Continue
    }

    pub(super) fn handle_worker_known_peers(
        &mut self,
        _ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        peer_worker_ids: Vec<WorkerId>,
    ) -> ActorAction {
        self.worker_pool
            .update_worker_known_peers(worker_id, peer_worker_ids);
        ActorAction::Continue
    }

    pub(super) fn handle_worker_known_storage_routes(
        &mut self,
        _ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        version: u64,
    ) -> ActorAction {
        self.worker_pool
            .update_worker_known_storage_routes(worker_id, version);
        ActorAction::Continue
    }

    pub(super) fn handle_probe_pending_worker(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
    ) -> ActorAction {
        self.fail_worker_launch_if_pending(
            ctx,
            worker_id,
            "worker registration timeout".to_string(),
        );
        ActorAction::Continue
    }

    pub(super) fn handle_worker_failed_to_start(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        message: String,
    ) -> ActorAction {
        self.fail_worker_launch_if_pending(ctx, worker_id, message);
        ActorAction::Continue
    }

    pub(super) fn handle_retry_worker_demand(
        &mut self,
        ctx: &mut ActorContext<Self>,
        request: WorkerRetryRequest,
    ) -> ActorAction {
        if let Some(request) = self.worker_scaler.retry(request)
            && let Err(e) = self.start_worker_launch(ctx, vec![request])
        {
            error!("failed to retry worker launch: {e}");
            ctx.send(DriverMessage::Shutdown { result: None });
        }
        ActorAction::Continue
    }

    fn is_worker_idle(&self, worker_id: WorkerId) -> bool {
        self.task_assigner.is_worker_idle(worker_id)
            && !self.job_scheduler.has_pending_writes(worker_id)
    }

    // The last task, local stream or writer drain may outlive all earlier probes.
    fn mark_worker_idle_if_ready(&mut self, ctx: &mut ActorContext<Self>, worker_id: WorkerId) {
        if self.is_worker_idle(worker_id) {
            self.worker_pool.mark_worker_idle(ctx, worker_id);
        }
    }

    pub(super) fn handle_probe_idle_worker(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        instant: Instant,
    ) -> ActorAction {
        if self.is_worker_idle(worker_id)
            && self
                .worker_pool
                .get_worker_last_update(worker_id)
                .is_some_and(|x| x <= instant)
        {
            self.worker_pool.stop_worker(
                ctx,
                worker_id,
                Some("worker has been idle for too long".to_string()),
            );
            self.task_assigner.deactivate_worker(worker_id);
        }
        ActorAction::Continue
    }

    pub(super) fn handle_probe_lost_worker(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        instant: Instant,
    ) -> ActorAction {
        if self
            .worker_pool
            .get_worker_last_heartbeat(worker_id)
            .is_some_and(|x| x <= instant)
        {
            self.worker_pool.stop_worker(
                ctx,
                worker_id,
                Some("worker heartbeat timeout".to_string()),
            );

            let message = "task failed for lost worker".to_string();
            let keys = self.task_assigner.find_worker_tasks(worker_id);
            self.task_assigner.deactivate_worker(worker_id);
            for key in keys.iter() {
                self.job_scheduler.update_task(
                    key,
                    TaskState::Failed,
                    Some(message.clone()),
                    Some(CommonErrorCause::Execution(message.clone())),
                );
            }

            let job_ids = keys.iter().map(|k| k.job_id).collect::<HashSet<_>>();
            for job_id in job_ids {
                self.refresh_job(ctx, job_id);
                self.run_tasks(ctx);
                self.reconcile_worker_demands(ctx);
            }
        }
        ActorAction::Continue
    }

    pub(super) fn handle_execute_job(
        &mut self,
        ctx: &mut ActorContext<Self>,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        access_cleanups: Vec<TableAccessCleanup>,
        result: oneshot::Sender<ExecutionResult<SendableRecordBatchStream>>,
    ) -> ActorAction {
        if self.vended_object_stores.get().is_none()
            && let Some(stores) = context
                .session_config()
                .get_extension::<VendedObjectStores>()
        {
            let _ = self.vended_object_stores.set(stores);
        }
        let out = self
            .job_scheduler
            .accept_job(ctx, plan, context, access_cleanups);
        if let Ok((job_id, _)) = &out {
            self.refresh_job(ctx, *job_id);
            self.run_tasks(ctx);
            self.reconcile_worker_demands(ctx);
        }
        let _ = result.send(out.map(|(_, stream)| stream));
        ActorAction::Continue
    }

    pub(super) fn handle_clean_up_job(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        outcome: JobOutputOutcome,
    ) -> ActorAction {
        self.clean_up_job(ctx, job_id, outcome);
        self.run_tasks(ctx);
        self.reconcile_worker_demands(ctx);
        ActorAction::Continue
    }

    fn wait_for_writer_worker(
        &self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        worker_id: WorkerId,
        closed: Option<oneshot::Receiver<()>>,
    ) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        let driver = ctx.handle().clone();
        let grace = self.options.worker_heartbeat_timeout;
        ctx.spawn(async move {
            let drained = if let Some(closed) = closed
                && closed.await.is_ok()
            {
                Some(tx)
            } else {
                // Do not hold up the initial sweep. Allow in-flight reports
                // and writes from a lost worker to arrive before another pass.
                drop(tx);
                tokio::time::sleep(grace).await;
                None
            };
            let _ = driver
                .send(DriverMessage::FinishWorkerWrites {
                    job_id,
                    worker_id,
                    drained,
                })
                .await;
        });
        rx
    }

    pub(super) fn handle_finish_worker_writes(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        worker_id: WorkerId,
        drained: Option<oneshot::Sender<()>>,
    ) -> ActorAction {
        let Some(expiry) = self.job_scheduler.worker_write_expiry(job_id, worker_id) else {
            // Terminal reports already accounted for every writer.
            if let Some(tx) = drained {
                let _ = tx.send(());
            }
            return ActorAction::Continue;
        };
        if drained.is_none() {
            if self
                .worker_pool
                .get_worker_last_heartbeat(worker_id)
                .is_some()
            {
                let closed = self.worker_pool.clean_up_job(ctx, worker_id, job_id, None);
                drop(self.wait_for_writer_worker(ctx, job_id, worker_id, closed));
                return ActorAction::Continue;
            }
            // Heartbeat loss does not fence writes. Allow another heartbeat window
            // plus the status flush and retry delays before the final best-effort sweep.
            let retention = self.options.rpc_retry_strategy.retries().fold(
                self.options
                    .worker_heartbeat_timeout
                    .saturating_add(TaskRunnerActor::REPORT_STATUS_FLUSH_TIMEOUT),
                |delay, step| delay.saturating_add(step.delay),
            );
            expiry.reset(
                ctx,
                DriverMessage::ExpireWorkerWrites { job_id, worker_id },
                retention,
            );
        }
        for cleanup in
            self.job_scheduler
                .worker_write_cleanups(job_id, worker_id, drained.is_some())
        {
            cleanup.schedule();
        }
        if let Some(tx) = drained {
            self.mark_worker_idle_if_ready(ctx, worker_id);
            let _ = tx.send(());
        }
        ActorAction::Continue
    }

    pub(super) fn handle_expire_worker_writes(
        &mut self,
        job_id: JobId,
        worker_id: WorkerId,
    ) -> ActorAction {
        for cleanup in self
            .job_scheduler
            .worker_write_cleanups(job_id, worker_id, true)
        {
            cleanup.schedule();
        }
        ActorAction::Continue
    }

    pub(super) fn handle_update_task(
        &mut self,
        ctx: &mut ActorContext<Self>,
        update: TaskStatusUpdate,
    ) -> ActorAction {
        let TaskStatusUpdate {
            key,
            status,
            message,
            cause,
            sequence,
        } = update;
        let Some(attempt) = self.job_scheduler.task_attempt_mut(&key) else {
            // CloseJob can race a final status update. Only aborted writes
            // still need work, and only when a writer has stopped.
            if !matches!(status, TaskStatus::Running) {
                self.task_assigner.exclude_task(&key);
                if self.unassign_task(ctx, &key).is_some() {
                    self.run_tasks(ctx);
                    self.reconcile_worker_demands(ctx);
                }
                let (finished, cleanups) = self.job_scheduler.late_abort_cleanups(&key, sequence);
                for cleanup in cleanups {
                    cleanup.schedule();
                }
                if let Some(worker_id) = finished {
                    self.mark_worker_idle_if_ready(ctx, worker_id);
                }
            }
            return ActorAction::Continue;
        };
        if let Some(sequence) = sequence {
            if attempt.sequence.is_some_and(|s| sequence <= s) {
                // The task status update is outdated, so we skip the remaining logic.
                warn!("{} sequence {sequence} is stale", TaskKeyDisplay(&key));
                return ActorAction::Continue;
            }
            attempt.sequence = Some(sequence);
        }
        if !matches!(status, TaskStatus::Running) {
            self.job_scheduler.writer_finished(&key, sequence);
        }
        match status {
            TaskStatus::Running => {
                self.job_scheduler
                    .update_task(&key, TaskState::Running, message, cause);
                self.refresh_job(ctx, key.job_id);
            }
            TaskStatus::Succeeded => {
                self.job_scheduler
                    .update_task(&key, TaskState::Succeeded, message, cause);
                self.unassign_task(ctx, &key);
                self.refresh_job(ctx, key.job_id);
                self.run_tasks(ctx);
                self.reconcile_worker_demands(ctx);
            }
            TaskStatus::Failed => {
                // Some canceled tasks may report failed status due to closed streams,
                // but it is fine to handle them as failed tasks again.
                self.job_scheduler
                    .update_task(&key, TaskState::Failed, message, cause);
                self.task_assigner.exclude_task(&key);
                self.unassign_task(ctx, &key);
                self.refresh_job(ctx, key.job_id);
                self.run_tasks(ctx);
                self.reconcile_worker_demands(ctx);
            }
            TaskStatus::Canceled => {
                // The task attempt state should already be "canceled" but we update it
                // for the message and cause.
                self.job_scheduler
                    .update_task(&key, TaskState::Canceled, message, cause);
                // Task cancellation must have been initiated by the driver itself,
                // so it is a no-op to handle canceled tasks here.
            }
        }
        ActorAction::Continue
    }

    pub(super) fn handle_range_split_points_read(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        shuffle: usize,
        partitions: ExecutionResult<usize>,
    ) -> ActorAction {
        for action in self
            .job_scheduler
            .resolve_range_shuffle(job_id, shuffle, partitions)
        {
            self.run_job_action(ctx, action);
        }
        self.refresh_job(ctx, job_id);
        self.run_tasks(ctx);
        self.reconcile_worker_demands(ctx);
        ActorAction::Continue
    }

    pub(super) fn handle_probe_pending_task(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskKey,
    ) -> ActorAction {
        if self
            .job_scheduler
            .running_job_task_state(&key)
            .is_some_and(|x| matches!(x, TaskState::Created))
        {
            // The task has not been assigned to a worker within the launch
            // timeout. If workers are still launching, the task can be assigned
            // once one registers (`handle_register_worker` runs pending tasks),
            // so reschedule the probe instead of failing. This keeps long,
            // many-stage jobs alive while the worker pool scales between stages.
            // It cannot loop forever: each worker launch has a finite retry
            // schedule. A worker demand remains pending while waiting for its
            // retry so the replacement capacity is not requested twice.
            //
            // Re-probe at `worker_launch_timeout` (capped by `task_launch_timeout`)
            // rather than a full `task_launch_timeout`: that is the window a
            // pending worker takes to register or be failed, so once the last
            // pending worker resolves the task fails promptly instead of waiting
            // another full launch window.
            if self.worker_scaler.has_pending_worker_demands() {
                let delay = self
                    .options
                    .worker_launch_timeout
                    .min(self.options.task_launch_timeout);
                if let Some(attempt) = self.job_scheduler.task_attempt_mut(&key) {
                    attempt
                        .launch_timer
                        .reset(ctx, DriverMessage::ProbePendingTask { key }, delay);
                }
            } else {
                let message = "task scheduling timeout".to_string();
                let cause = CommonErrorCause::Execution(message.clone());
                // Retire the attempt before another mailbox message can free a slot
                // and dispatch the timed-out region.
                return self.handle_update_task(
                    ctx,
                    TaskStatusUpdate {
                        key,
                        status: TaskStatus::Failed,
                        message: Some(message),
                        cause: Some(cause),
                        sequence: None,
                    },
                );
            }
        }
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_driver_stream(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskStreamKey,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        let Some(task_runner) = self.task_runner.clone() else {
            let _ = result.send(Err(ExecutionError::InternalError(
                "task runner is not started".to_string(),
            )));
            return ActorAction::Continue;
        };
        ctx.spawn(async move {
            let _ = task_runner
                .send(TaskRunnerMessage::FetchDriverStream {
                    key,
                    schema: Arc::new(Schema::empty()),
                    result,
                })
                .await;
        });
        ActorAction::Continue
    }

    pub(super) fn handle_fetch_worker_streams(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        keys: TaskStreamKeySet,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ActorAction {
        let _ = result.send(
            self.worker_pool
                .fetch_task_streams(ctx, worker_id, keys, schema),
        );
        ActorAction::Continue
    }

    pub(super) fn handle_shutdown(
        &mut self,
        _ctx: &mut ActorContext<Self>,
        result: Option<oneshot::Sender<()>>,
    ) -> ActorAction {
        if self.shutdown_notifier.is_some() {
            warn!("overriding existing shutdown notifier");
        }
        self.shutdown_notifier = result;
        ActorAction::Stop
    }

    fn refresh_job(&mut self, ctx: &mut ActorContext<Self>, job_id: JobId) {
        for action in self.job_scheduler.refresh_job(job_id) {
            self.run_job_action(ctx, action);
        }
    }

    fn clean_up_job(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        outcome: JobOutputOutcome,
    ) {
        for action in self.job_scheduler.clean_up_job(job_id, outcome) {
            self.run_job_action(ctx, action);
        }
    }

    fn run_job_action(&mut self, ctx: &mut ActorContext<Self>, action: JobAction) {
        debug!("job action: {action:?}");
        match action {
            JobAction::ScheduleTaskRegion { region } => {
                if let Err(e) = self.task_assigner.enqueue_tasks(&region) {
                    // Failing one task fails the entire region. Report this as a
                    // separate message so that the current job actions finish first.
                    if let Some(key) = region.tasks.iter().flat_map(|(_, set)| set.tasks()).next() {
                        ctx.send(DriverMessage::UpdateTask {
                            key: key.clone(),
                            status: TaskStatus::Failed,
                            message: Some(e.to_string()),
                            cause: Some(CommonErrorCause::new::<PyErrExtractor>(&e)),
                            sequence: None,
                        });
                    }
                    return;
                }
                for (_, set) in &region.tasks {
                    for entry in &set.entries {
                        if let Some(attempt) = self.job_scheduler.task_attempt_mut(&entry.key) {
                            attempt.launch_timer.reset(
                                ctx,
                                DriverMessage::ProbePendingTask {
                                    key: entry.key.clone(),
                                },
                                self.options.task_launch_timeout,
                            );
                        }
                    }
                }
            }
            JobAction::CancelTask { key } => {
                self.task_assigner.exclude_task(&key);
                if let Some(assignment) = self.unassign_task(ctx, &key) {
                    match assignment {
                        TaskAssignment::Driver => {
                            if let Some(task_runner) = self.task_runner.clone() {
                                ctx.spawn(async move {
                                    let _ =
                                        task_runner.send(TaskRunnerMessage::StopTask { key }).await;
                                });
                            }
                        }
                        TaskAssignment::Worker { worker_id, slot: _ } => {
                            self.worker_pool.stop_task(ctx, worker_id, &key)
                        }
                    }
                }
            }
            JobAction::ExtendJobOutput {
                handle,
                key,
                schema,
                retry_cause,
            } => {
                let assignment =
                    TaskAssignmentGetter::get(&self.task_assigner, &TaskKey::from(key.clone()));
                let (result, receiver) = oneshot::channel();
                match assignment {
                    None => {
                        warn!(
                            "cannot fetch unassigned stream {}",
                            TaskStreamKeyDisplay(&key)
                        );
                        return;
                    }
                    Some(TaskAssignment::Driver) => {
                        if let Some(task_runner) = self.task_runner.clone() {
                            let task_key = key.clone();
                            let task_schema = schema.clone();
                            ctx.spawn(async move {
                                let _ = task_runner
                                    .send(TaskRunnerMessage::FetchDriverStream {
                                        key: task_key,
                                        schema: task_schema,
                                        result,
                                    })
                                    .await;
                            });
                        } else {
                            let _ = result.send(Err(ExecutionError::InternalError(
                                "task runner is not started".to_string(),
                            )));
                        }
                    }
                    Some(TaskAssignment::Worker { worker_id, slot: _ }) => {
                        let _ = result.send(self.worker_pool.fetch_task_streams(
                            ctx,
                            *worker_id,
                            key.clone().into(),
                            schema,
                        ));
                    }
                }
                let stream = futures::stream::once(async move {
                    receiver
                        .await
                        .map_err(|error| TaskStreamError::External(Arc::new(error)))?
                        .map_err(TaskStreamError::from)
                })
                .try_flatten();
                ctx.spawn(async move {
                    handle
                        .send(JobOutputItem::Stream {
                            key,
                            stream: Box::pin(stream),
                            retry_cause,
                        })
                        .await;
                });
            }
            JobAction::FailJobOutput { handle, cause } => {
                ctx.spawn(async move {
                    handle.send(JobOutputItem::Error { cause }).await;
                });
            }
            JobAction::ReadRangeSplitPoints {
                job_id,
                shuffle,
                key,
                schema,
            } => {
                // The split points are picked on the driver, so their stream is local.
                let task_runner = self.task_runner.clone();
                let driver = ctx.handle().clone();
                ctx.spawn(async move {
                    let partitions = async {
                        let task_runner = task_runner.ok_or_else(|| {
                            ExecutionError::InternalError("task runner is not started".to_string())
                        })?;
                        let (result, receiver) = oneshot::channel();
                        task_runner
                            .send(TaskRunnerMessage::FetchDriverStream {
                                key,
                                schema,
                                result,
                            })
                            .await?;
                        let batches =
                            receiver
                                .await??
                                .try_collect::<Vec<_>>()
                                .await
                                .map_err(|e| {
                                    ExecutionError::InternalError(format!(
                                        "cannot read the range split points: {e}"
                                    ))
                                })?;
                        Ok(range_split_from_batches(&batches)?.partitions())
                    }
                    .await;
                    let _ = driver
                        .send(DriverMessage::RangeSplitPointsRead {
                            job_id,
                            shuffle,
                            partitions,
                        })
                        .await;
                });
            }
            JobAction::CleanUpJob {
                job_id,
                stage,
                context,
                abort_cleanups,
            } => {
                // Job closure is a lifecycle operation, independent of shuffle ownership.
                // Keep a closed-job record even on workers whose streams were cleaned earlier.
                if stage.is_none() {
                    for worker_id in self.task_assigner.forget_job_assignments(job_id) {
                        self.mark_worker_idle_if_ready(ctx, worker_id);
                    }
                    let driver_closed = self.task_runner.clone().map(|task_runner| {
                        let (tx, rx) = oneshot::channel();
                        ctx.spawn(async move {
                            let _ = task_runner
                                .send(TaskRunnerMessage::CloseJob {
                                    job_id,
                                    drained: tx,
                                })
                                .await;
                        });
                        rx
                    });
                    let mut worker_closed = Vec::new();
                    let mut writers = self.job_scheduler.pending_writer_workers(job_id);
                    for worker_id in self.task_assigner.active_worker_ids() {
                        let closed = self.worker_pool.clean_up_job(ctx, worker_id, job_id, None);
                        if writers.swap_remove(&worker_id) {
                            worker_closed
                                .push(self.wait_for_writer_worker(ctx, job_id, worker_id, closed));
                        } else if let Some(rx) = closed {
                            worker_closed.push(rx);
                        }
                    }
                    for worker_id in writers {
                        drop(self.wait_for_writer_worker(ctx, job_id, worker_id, None));
                    }
                    if !abort_cleanups.is_empty() {
                        tokio::spawn(async move {
                            let wait_closed = async move {
                                if let Some(rx) = driver_closed {
                                    let _ = rx.await;
                                }
                                for rx in worker_closed {
                                    let _ = rx.await;
                                }
                            };
                            let _ = tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                wait_closed,
                            )
                            .await;
                            futures::future::join_all(
                                abort_cleanups.iter().map(AbortedWriteCleanup::run),
                            )
                            .await;
                        });
                    }
                }
                if self.task_assigner.untrack_storage_streams(job_id, stage)
                    && let Some(task_runner) = self.task_runner.clone()
                {
                    ctx.spawn(async move {
                        let _ = task_runner
                            .send(TaskRunnerMessage::CleanUpStorageStreams {
                                job_id,
                                stage,
                                context,
                            })
                            .await;
                    });
                }
                if self.task_assigner.untrack_external_streams(job_id, stage) {
                    if let Some(task_runner) = self.task_runner.clone() {
                        ctx.spawn(async move {
                            let _ = task_runner
                                .send(TaskRunnerMessage::CleanUpCelebornStreams { job_id, stage })
                                .await;
                        });
                    }
                    if stage.is_some() {
                        for worker_id in self.task_assigner.active_worker_ids() {
                            self.worker_pool.clean_up_job(ctx, worker_id, job_id, stage);
                        }
                    }
                }
                for x in self.task_assigner.untrack_local_streams(job_id, stage) {
                    match x {
                        TaskStreamAssignment::Driver => {
                            if let Some(task_runner) = self.task_runner.clone() {
                                ctx.spawn(async move {
                                    let _ = task_runner
                                        .send(TaskRunnerMessage::CleanUpLocalStreams {
                                            job_id,
                                            stage,
                                        })
                                        .await;
                                });
                            }
                        }
                        TaskStreamAssignment::Worker { worker_id } => {
                            if stage.is_some() {
                                self.worker_pool.clean_up_job(ctx, worker_id, job_id, stage);
                            }
                            self.mark_worker_idle_if_ready(ctx, worker_id);
                        }
                    }
                }
            }
        }
    }

    fn unassign_task(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: &TaskKey,
    ) -> Option<TaskAssignment> {
        let assignment = self.task_assigner.unassign_task(key)?;
        if let TaskAssignment::Worker { worker_id, .. } = &assignment {
            self.mark_worker_idle_if_ready(ctx, *worker_id);
        }
        Some(assignment)
    }

    /// Reserve complete regions before resolving any routing. Definitions are scoped to this
    /// scheduling snapshot; batches additionally preserve region and worker boundaries.
    fn run_tasks(&mut self, ctx: &mut ActorContext<Self>) {
        // Validate each region before reserving slots or tracking streams.
        let assignments = self.task_assigner.assign_pending_tasks(|region| {
            region.tasks.iter().all(|(_, set)| {
                set.tasks().all(|key| {
                    if !matches!(
                        self.job_scheduler.running_job_task_state(key),
                        Some(TaskState::Created)
                    ) {
                        return false;
                    }
                    if self.job_scheduler.task_region(key).is_none() {
                        ctx.send(DriverMessage::UpdateTask {
                            key: key.clone(),
                            status: TaskStatus::Failed,
                            message: Some("task region not found".into()),
                            cause: None,
                            sequence: None,
                        });
                        return false;
                    }
                    true
                })
            })
        });
        self.task_assigner.track_streams(&assignments);
        let mut batches = indexmap::IndexMap::<_, Vec<TaskKey>>::new();
        for assignment in assignments {
            let worker_id = match assignment.assignment {
                TaskAssignment::Driver => None,
                TaskAssignment::Worker { worker_id, .. } => Some(worker_id),
            };
            for entry in assignment.set.entries {
                let Some(region) = self.job_scheduler.task_region(&entry.key) else {
                    self.unassign_task(ctx, &entry.key);
                    ctx.send(DriverMessage::UpdateTask {
                        key: entry.key,
                        status: TaskStatus::Failed,
                        message: Some("task region not found".into()),
                        cause: None,
                        sequence: None,
                    });
                    continue;
                };
                batches
                    .entry((entry.key.job_id, region, entry.key.stage, worker_id))
                    .or_default()
                    .push(entry.key);
            }
        }
        let mut definitions = std::collections::HashMap::new();
        // Only snapshot and transmit storage routes when at least one worker is behind the
        // session's current route version.
        let routes_version = self
            .vended_object_stores
            .get()
            .map_or(0, |stores| stores.routes_version());
        let mut storage_routes_snapshot: Option<Arc<StorageRoutes>> = None;
        for ((job_id, _, stage, worker_id), keys) in batches {
            let Some(first) = keys.first() else { continue };
            let definition = definitions.entry((job_id, stage)).or_insert_with(|| {
                let started = Instant::now();
                let result = self
                    .job_scheduler
                    .get_task_definition(first, &self.task_assigner)
                    .map(|(definition, context, session)| (Arc::new(definition), context, session))
                    .map_err(|error| {
                        (
                            error.to_string(),
                            CommonErrorCause::new::<PyErrExtractor>(&error),
                        )
                    });
                debug!(
                    "job {job_id} stage {stage} definition construction {:?}",
                    started.elapsed()
                );
                result
            });
            let (definition, context, session) = match &*definition {
                Ok((definition, context, session)) => (definition.clone(), context, session),
                Err((message, cause)) => {
                    for key in keys {
                        ctx.send(DriverMessage::UpdateTask {
                            key,
                            status: TaskStatus::Failed,
                            message: Some(message.clone()),
                            cause: Some(cause.clone()),
                            sequence: None,
                        });
                    }
                    continue;
                }
            };
            for key in &keys {
                self.job_scheduler
                    .update_task(key, TaskState::Scheduled, None, None);
                self.job_scheduler.track_writer(key, worker_id);
            }
            let tasks = keys
                .into_iter()
                .map(|key| TaskAttempt {
                    partition: key.partition,
                    attempt: key.attempt,
                })
                .collect::<Vec<_>>();
            if let Some(worker_id) = worker_id {
                let storage_routes = if routes_version > 0
                    && self
                        .worker_pool
                        .needs_storage_routes(worker_id, routes_version)
                {
                    if storage_routes_snapshot.is_none() {
                        storage_routes_snapshot = self
                            .vended_object_stores
                            .get()
                            .and_then(|stores| stores.routes());
                    }
                    storage_routes_snapshot.clone()
                } else {
                    None
                };
                self.worker_pool.run_task_batch(
                    ctx,
                    worker_id,
                    WorkerTaskBatch {
                        job_id,
                        stage,
                        tasks,
                        definition,
                        session: session.clone(),
                        storage_routes,
                    },
                );
            } else {
                let context = context.clone();
                let task_runner = self.task_runner.clone();
                let driver = ctx.handle().clone();
                ctx.spawn(async move {
                    let output = async {
                        let task_runner = task_runner.ok_or_else(|| {
                            ExecutionError::InternalError("task runner is not started".into())
                        })?;
                        let (result, rx) = oneshot::channel();
                        task_runner
                            .send(TaskRunnerMessage::RunTaskBatch {
                                job_id,
                                stage,
                                tasks: tasks.clone(),
                                definition,
                                context: TaskBatchContext::Driver(context),
                                peers: vec![],
                                result,
                            })
                            .await
                            .map_err(ExecutionError::from)?;
                        rx.await.map_err(|_| {
                            ExecutionError::InternalError(
                                "task runner stopped before admission".into(),
                            )
                        })?
                    }
                    .await;
                    if let Err(error) = output {
                        for task in tasks {
                            let _ = driver
                                .send(DriverMessage::UpdateTask {
                                    key: task.task_key(job_id, stage),
                                    status: TaskStatus::Failed,
                                    message: Some(error.to_string()),
                                    cause: Some(CommonErrorCause::new::<PyErrExtractor>(&error)),
                                    sequence: None,
                                })
                                .await;
                        }
                    }
                });
            }
        }
    }

    fn reconcile_worker_demands(&mut self, ctx: &mut ActorContext<Self>) {
        let output = self
            .worker_scaler
            .reconcile(self.task_assigner.count_worker_demands())
            .and_then(|requests| self.start_worker_launch(ctx, requests));
        if let Err(e) = output {
            error!("failed to request workers: {e}");
            ctx.send(DriverMessage::Shutdown { result: None });
        }
    }

    fn start_worker_launch(
        &mut self,
        ctx: &mut ActorContext<Self>,
        requests: Vec<WorkerLaunchRequest>,
    ) -> ExecutionResult<()> {
        for request in requests {
            let demand_id = request.demand_id;
            debug!(
                "launching worker demand {} attempt {}",
                demand_id, request.attempt
            );
            let worker_id = self.worker_pool.start_worker(ctx)?;
            if !self.worker_scaler.bind_worker(request, worker_id) {
                return Err(ExecutionError::InternalError(format!(
                    "failed to bind worker {worker_id} to demand {}",
                    demand_id
                )));
            }
        }
        Ok(())
    }

    fn fail_worker_launch_if_pending(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        message: String,
    ) {
        if !self.worker_pool.fail_worker_if_pending(worker_id, message) {
            return;
        }
        if let Some(request) = self.worker_scaler.worker_failed(worker_id) {
            warn!(
                "scheduling worker demand {} launch retry {} in {:?}",
                request.demand_id, request.attempt, request.delay,
            );
            ctx.send_with_delay(DriverMessage::RetryWorkerDemand { request }, request.delay);
        }
        self.reconcile_worker_demands(ctx);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use datafusion::arrow::datatypes::Schema;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::prelude::SessionContext;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use sail_common::actor::{Actor, ActorContext, ActorSystem};
    use sail_data_source::listing::commit::FileWriteCommitExec;
    use url::Url;
    use uuid::Uuid;

    use crate::driver::job_scheduler::{test_driver_args, test_driver_args_with_config};
    use crate::driver::output::JobOutputOutcome;
    use crate::driver::{DriverActor, TaskStatus};
    use crate::id::TaskKey;

    #[tokio::test]
    async fn timeout_prevents_dispatch_before_job_cleanup_and_releases_slots()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::id::WorkerId;
        use crate::task::scheduling::TaskAssignmentGetter;

        let mut system = ActorSystem::new();
        let other = system.spawn::<DriverActor>(test_driver_args("driver-timeout-leak-sink")?);
        let mut ctx = ActorContext::new(&other);
        let args = test_driver_args_with_config("driver-timeout-leak", |config| {
            config.cluster.worker_task_slots = 1;
            config.cluster.worker_max_count = 1;
            config.cluster.task_max_attempts = 1;
        })?;
        let mut actor = DriverActor::new(args);

        let worker_id = WorkerId::from(1);
        actor.task_assigner.activate_worker(worker_id);

        let session = SessionContext::new();
        let make_plan = || -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>, Box<dyn std::error::Error>> {
            Ok(MemorySourceConfig::try_new_exec(
                &[vec![]],
                Arc::new(Schema::empty()),
                None,
            )?)
        };

        // Job 1 occupies the only slot on Worker 1.
        let (job1, _out1) = actor.job_scheduler.accept_job(
            &mut ctx,
            make_plan()?,
            session.task_ctx(),
            Vec::new(),
        )?;
        actor.refresh_job(&mut ctx, job1);
        actor.run_tasks(&mut ctx);
        let job1_key = TaskKey {
            job_id: job1,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert_eq!(
            actor.task_assigner.find_worker_tasks(worker_id),
            vec![job1_key.clone()]
        );

        // Two independent regions of Job 2 queue behind Job 1.
        let (job2, _out2) = actor.job_scheduler.accept_job(
            &mut ctx,
            MemorySourceConfig::try_new_exec(&[vec![], vec![]], Arc::new(Schema::empty()), None)?,
            session.task_ctx(),
            Vec::new(),
        )?;
        actor.refresh_job(&mut ctx, job2);
        actor.run_tasks(&mut ctx);
        let job2_key = TaskKey {
            job_id: job2,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert_eq!(
            actor.task_assigner.find_worker_tasks(worker_id),
            vec![job1_key.clone()]
        );

        // A slot becomes available immediately after the timeout probe, before
        // the driver can receive any further messages about Job 2.
        let _ = actor.handle_probe_pending_task(&mut ctx, job2_key.clone());
        let _ = actor.handle_update_task(
            &mut ctx,
            super::TaskStatusUpdate {
                key: job1_key,
                status: TaskStatus::Succeeded,
                message: None,
                cause: None,
                sequence: Some(1),
            },
        );
        assert!(TaskAssignmentGetter::get(&actor.task_assigner, &job2_key).is_none());
        assert!(actor.task_assigner.find_worker_tasks(worker_id).is_empty());
        let _ = actor.handle_clean_up_job(&mut ctx, job2, JobOutputOutcome::Failed);
        let _ = actor.handle_clean_up_job(&mut ctx, job1, JobOutputOutcome::Completed);

        assert!(actor.task_assigner.find_worker_tasks(worker_id).is_empty());
        assert!(actor.task_assigner.is_worker_idle(worker_id));
        assert!(TaskAssignmentGetter::get(&actor.task_assigner, &job2_key).is_none());

        // Job 3 must be scheduled cleanly on Worker 1 without slot leak or deadlock.
        let (job3, _out3) = actor.job_scheduler.accept_job(
            &mut ctx,
            make_plan()?,
            session.task_ctx(),
            Vec::new(),
        )?;
        actor.refresh_job(&mut ctx, job3);
        actor.run_tasks(&mut ctx);
        let job3_key = TaskKey {
            job_id: job3,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert_eq!(
            actor.task_assigner.find_worker_tasks(worker_id),
            vec![job3_key]
        );
        Ok(())
    }

    #[tokio::test]
    async fn run_tasks_drops_stale_queued_region_for_closed_job_without_leaking_slots_or_streams()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::id::{JobId, WorkerId};
        use crate::job_graph::TaskPlacement;
        use crate::task::scheduling::{
            TaskAssignmentGetter, TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry,
        };

        let mut system = ActorSystem::new();
        let other = system.spawn::<DriverActor>(test_driver_args("driver-stale-region-sink")?);
        let mut ctx = ActorContext::new(&other);
        let args = test_driver_args_with_config("driver-stale-region", |config| {
            config.cluster.worker_task_slots = 1;
            config.cluster.worker_max_count = 1;
        })?;
        let mut actor = DriverActor::new(args);

        let worker_id = WorkerId::from(1);
        actor.task_assigner.activate_worker(worker_id);

        // Place a stale region for an already-closed job at the front of `task_queue`.
        let stale_job = JobId::from(999);
        let stale_key = TaskKey {
            job_id: stale_job,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        actor.task_assigner.enqueue_tasks(&TaskRegion {
            tasks: vec![(
                TaskPlacement::Worker,
                TaskSet {
                    entries: vec![TaskSetEntry {
                        key: stale_key.clone(),
                        output: TaskOutputKind::Local,
                    }],
                },
            )],
        })?;

        // Queue a valid job behind the stale region and run scheduling.
        let session = SessionContext::new();
        let plan = MemorySourceConfig::try_new_exec(&[vec![]], Arc::new(Schema::empty()), None)?;
        let (job_id, _out) =
            actor
                .job_scheduler
                .accept_job(&mut ctx, plan, session.task_ctx(), Vec::new())?;
        actor.refresh_job(&mut ctx, job_id);
        actor.run_tasks(&mut ctx);

        let valid_key = TaskKey {
            job_id,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert_eq!(
            actor.task_assigner.find_worker_tasks(worker_id),
            vec![valid_key]
        );
        assert!(TaskAssignmentGetter::get(&actor.task_assigner, &stale_key).is_none());
        assert!(
            actor
                .task_assigner
                .untrack_local_streams(stale_job, None)
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn clean_up_job_and_late_terminal_tasks_sweep_staged_files_of_aborted_write()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut system = ActorSystem::new();
        let other = system.spawn::<DriverActor>(test_driver_args("driver-abort-cleanup-sink")?);
        let mut ctx = ActorContext::new(&other);
        let mut actor = DriverActor::new(test_driver_args("driver-abort-cleanup")?);

        let store = CountingListStore::new();
        let session = SessionContext::new();
        session.register_object_store(
            &Url::parse("memory://test/")?,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let store_url = ObjectStoreUrl::parse("memory://test/")?;
        let table_path = ObjectPath::from("tbl");
        let keep = ObjectPath::from("tbl/keep.parquet");
        store.put(&keep, PutPayload::from_static(b"keep")).await?;

        let write_id = Uuid::new_v4();
        let input = MemorySourceConfig::try_new_exec(&[vec![]], Arc::new(Schema::empty()), None)?;
        let plan = Arc::new(FileWriteCommitExec::new(
            input,
            store_url,
            table_path.clone(),
            write_id,
        ));
        let (job_id, _output) =
            actor
                .job_scheduler
                .accept_job(&mut ctx, plan, session.task_ctx(), Vec::new())?;
        actor.refresh_job(&mut ctx, job_id);
        let key = TaskKey {
            job_id,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert!(
            actor
                .job_scheduler
                .late_abort_cleanups(&key, None)
                .1
                .is_empty()
        );

        let stage_object = || {
            let store = Arc::clone(&store);
            let path = ObjectPath::from(format!(
                "tbl/_staged-{}-{}",
                write_id.as_hyphenated(),
                Uuid::new_v4().as_hyphenated()
            ));
            async move {
                store.put(&path, PutPayload::from_static(b"x")).await?;
                Ok::<_, Box<dyn std::error::Error>>(path)
            }
        };
        let wait_until_only_keep = || {
            let store = Arc::clone(&store);
            let prefix = table_path.clone();
            let expected = vec![keep.to_string()];
            async move {
                for _ in 0..100 {
                    let mut paths: Vec<String> = store
                        .list(Some(&prefix))
                        .map_ok(|meta| meta.location.to_string())
                        .try_collect()
                        .await?;
                    paths.sort();
                    if paths == expected {
                        return Ok::<_, Box<dyn std::error::Error>>(());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let paths: Vec<String> = store
                    .list(Some(&prefix))
                    .map_ok(|meta| meta.location.to_string())
                    .try_collect()
                    .await?;
                Err(format!("expected only {expected:?}, found {paths:?}").into())
            }
        };

        let writer = |attempt| TaskKey {
            attempt,
            ..key.clone()
        };
        let worker = crate::id::WorkerId::from(1);
        for attempt in 1..=3 {
            actor
                .job_scheduler
                .track_writer(&writer(attempt), Some(worker));
        }
        actor.job_scheduler.track_writer(&key, None);
        let _staged_before_cancel = stage_object().await?;
        let _ = actor.handle_clean_up_job(&mut ctx, job_id, JobOutputOutcome::Canceled);
        wait_until_only_keep().await?;

        let update = |seq, status| super::TaskStatusUpdate {
            key: writer(seq as usize),
            status,
            message: None,
            cause: None,
            sequence: Some(seq),
        };
        // A new terminal report sweeps files staged after cancellation.
        for (seq, status) in [
            (1, TaskStatus::Succeeded),
            (2, TaskStatus::Failed),
            (3, TaskStatus::Canceled),
        ] {
            let _staged_late = stage_object().await?;
            let _ = actor.handle_update_task(&mut ctx, update(seq, status));
            wait_until_only_keep().await?;
        }
        assert_eq!(store.list_count(), 4);

        // Replaying the last report or an older one after the sweep must not list again.
        let _ = actor.handle_update_task(&mut ctx, update(3, TaskStatus::Canceled));
        let _ = actor.handle_update_task(&mut ctx, update(2, TaskStatus::Failed));
        // Await one explicit pass so any sweeps queued by the replays have also finished.
        let (_, cleanups) = actor.job_scheduler.late_abort_cleanups(&key, None);
        assert_eq!(cleanups.len(), 1);
        cleanups[0].run().await;
        assert_eq!(store.list_count(), 5);
        assert!(
            actor
                .job_scheduler
                .pending_writer_workers(job_id)
                .is_empty()
        );
        Ok(())
    }

    struct ListOpGuard {
        active: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Drop for ListOpGuard {
        fn drop(&mut self) {
            self.active
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[derive(Debug)]
    struct CountingListStore {
        inner: Arc<InMemory>,
        list_count: Arc<std::sync::atomic::AtomicUsize>,
        active_lists: Arc<std::sync::atomic::AtomicUsize>,
        max_concurrent_lists: Arc<std::sync::atomic::AtomicUsize>,
        list_waiting: Arc<std::sync::atomic::AtomicUsize>,
        list_gate: std::sync::Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    }

    impl std::fmt::Display for CountingListStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingListStore")
        }
    }

    impl CountingListStore {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(InMemory::new()),
                list_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                active_lists: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                max_concurrent_lists: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                list_waiting: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                list_gate: std::sync::Mutex::new(None),
            })
        }

        fn set_list_gate(&self, gate: Option<Arc<tokio::sync::Semaphore>>) {
            *self
                .list_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = gate;
        }

        fn list_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
            self.list_gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }

        fn list_count(&self) -> usize {
            self.list_count.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn max_concurrent_lists(&self) -> usize {
            self.max_concurrent_lists
                .load(std::sync::atomic::Ordering::SeqCst)
        }

        async fn wait_for_list_waiting(
            &self,
            expected: usize,
        ) -> Result<(), Box<dyn std::error::Error>> {
            for _ in 0..500 {
                if self.list_waiting.load(std::sync::atomic::Ordering::SeqCst) >= expected {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Err(format!(
                "timed out waiting for list_waiting >= {expected} (got {})",
                self.list_waiting.load(std::sync::atomic::Ordering::SeqCst)
            )
            .into())
        }
    }

    #[tonic::async_trait]
    impl ObjectStore for CountingListStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            options: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &ObjectPath,
            ranges: &[std::ops::Range<u64>],
        ) -> object_store::Result<Vec<bytes::Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            let active = self
                .active_lists
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            self.max_concurrent_lists
                .fetch_max(active, std::sync::atomic::Ordering::SeqCst);
            let _guard = ListOpGuard {
                active: Arc::clone(&self.active_lists),
            };
            self.list_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(gate) = self.list_gate() {
                self.list_waiting
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if let Ok(permit) = gate.acquire().await {
                    permit.forget();
                }
            }
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn late_terminal_tasks_coalesce_sweeps_and_ignore_non_writer_stages()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::num::NonZeroUsize;

        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::common::config::TableParquetOptions;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use sail_data_source::formats::parquet::writer::exec::ParquetWriteExec;

        let mut system = ActorSystem::new();
        let other = system.spawn::<DriverActor>(test_driver_args("driver-coalesce-sink")?);
        let mut ctx = ActorContext::new(&other);
        let mut actor = DriverActor::new(test_driver_args("driver-coalesce")?);

        let store = CountingListStore::new();
        let session = SessionContext::new();
        session.register_object_store(
            &Url::parse("memory://test/")?,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let store_url = ObjectStoreUrl::parse("memory://test/")?;
        let table_path = ObjectPath::from("tbl");
        let keep = ObjectPath::from("tbl/keep.parquet");
        store.put(&keep, PutPayload::from_static(b"keep")).await?;

        let write_id = Uuid::new_v4();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let source = MemorySourceConfig::try_new_exec(&[vec![], vec![]], schema, None)?;
        let repartition = Arc::new(RepartitionExec::try_new(
            source,
            Partitioning::RoundRobinBatch(2),
        )?);
        let writer: Arc<dyn ExecutionPlan> = Arc::new(ParquetWriteExec::try_new(
            repartition,
            store_url.clone(),
            table_path.clone(),
            write_id,
            vec![],
            TableParquetOptions::default(),
            ".parquet".to_string(),
            None,
            false,
            NonZeroUsize::MIN,
        )?);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(FileWriteCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            store_url,
            table_path.clone(),
            write_id,
        ));
        let (job_id, _output) =
            actor
                .job_scheduler
                .accept_job(&mut ctx, plan, session.task_ctx(), Vec::new())?;
        actor.refresh_job(&mut ctx, job_id);

        let stage_object = |suffix: &str| {
            let store = Arc::clone(&store);
            let path =
                ObjectPath::from(format!("tbl/_staged-{}-{suffix}", write_id.as_hyphenated()));
            async move {
                store.put(&path, PutPayload::from_static(b"x")).await?;
                Ok::<_, Box<dyn std::error::Error>>(path)
            }
        };
        let wait_until_only_keep = || {
            let store = Arc::clone(&store);
            let prefix = table_path.clone();
            let expected = vec![keep.to_string()];
            async move {
                for _ in 0..200 {
                    let mut paths: Vec<String> = store
                        .list(Some(&prefix))
                        .map_ok(|meta| meta.location.to_string())
                        .try_collect()
                        .await?;
                    paths.sort();
                    if paths == expected {
                        return Ok::<_, Box<dyn std::error::Error>>(());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let paths: Vec<String> = store
                    .list(Some(&prefix))
                    .map_ok(|meta| meta.location.to_string())
                    .try_collect()
                    .await?;
                Err(format!("expected only {expected:?}, found {paths:?}").into())
            }
        };

        let writer_stage = 1;
        for partition in 0..100 {
            actor.job_scheduler.track_writer(
                &TaskKey {
                    job_id,
                    stage: writer_stage,
                    partition,
                    attempt: 0,
                },
                None,
            );
        }

        // Initial post-`CleanUpJob` sweep removes `initial` with exactly 1 LIST.
        stage_object("initial").await?;
        let _ = actor.handle_clean_up_job(&mut ctx, job_id, JobOutputOutcome::Canceled);
        wait_until_only_keep().await?;
        assert_eq!(store.list_count(), 1);

        // 20 late terminal task updates from non-writer stages (scan=0, commit=2) trigger 0 sweeps.
        let statuses = [
            TaskStatus::Succeeded,
            TaskStatus::Failed,
            TaskStatus::Canceled,
        ];
        for i in 0..20usize {
            let non_writer_stage = if i % 2 == 0 { 0 } else { 2 };
            let _ = actor.handle_update_task(
                &mut ctx,
                super::TaskStatusUpdate {
                    key: TaskKey {
                        job_id,
                        stage: non_writer_stage,
                        partition: 0,
                        attempt: 0,
                    },
                    status: statuses[i % statuses.len()],
                    message: None,
                    cause: None,
                    sequence: None,
                },
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(store.list_count(), 1);

        // Gate LIST so Sweep 2 stays in-flight while 100 late writer-stage updates arrive.
        let list_gate = Arc::new(tokio::sync::Semaphore::new(0));
        store.set_list_gate(Some(Arc::clone(&list_gate)));

        stage_object("late1").await?;
        for i in 0..50usize {
            let _ = actor.handle_update_task(
                &mut ctx,
                super::TaskStatusUpdate {
                    key: TaskKey {
                        job_id,
                        stage: writer_stage,
                        partition: i,
                        attempt: 0,
                    },
                    status: statuses[i % statuses.len()],
                    message: None,
                    cause: None,
                    sequence: None,
                },
            );
        }
        store.wait_for_list_waiting(1).await?;

        // Stage `late2` while Sweep 2 is blocked and fire 50 more writer-stage updates.
        stage_object("late2").await?;
        for i in 50..100usize {
            let _ = actor.handle_update_task(
                &mut ctx,
                super::TaskStatusUpdate {
                    key: TaskKey {
                        job_id,
                        stage: writer_stage,
                        partition: i,
                        attempt: 0,
                    },
                    status: statuses[i % statuses.len()],
                    message: None,
                    cause: None,
                    sequence: None,
                },
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(store.list_count(), 2);
        assert_eq!(store.max_concurrent_lists(), 1);

        // Release gate: both `late1` and `late2` are deleted with single-flight concurrency <= 1.
        store.set_list_gate(None);
        list_gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS / 2);
        wait_until_only_keep().await?;
        assert_eq!(store.max_concurrent_lists(), 1);
        assert!(
            store.list_count() <= 3,
            "expected at most 3 LISTs, got {}",
            store.list_count()
        );
        Ok(())
    }

    struct NoopWorkerManager;

    #[tonic::async_trait]
    impl crate::worker_manager::WorkerManager for NoopWorkerManager {
        fn launch_worker(
            &self,
            _system: &mut ActorSystem,
            _id: crate::id::WorkerId,
            _options: crate::worker_manager::WorkerLaunchOptions,
        ) -> futures::future::BoxFuture<'static, crate::error::ExecutionResult<()>> {
            Box::pin(async { Ok(()) })
        }

        async fn stop(&self) -> crate::error::ExecutionResult<()> {
            Ok(())
        }
    }

    struct IdleTimerTestDriver {
        system: ActorSystem,
        handle: sail_common::actor::ActorHandle<DriverActor>,
    }

    impl IdleTimerTestDriver {
        async fn start(
            session_id: &str,
            worker_max_idle_time_secs: u64,
        ) -> Result<(Self, crate::id::WorkerId), Box<dyn std::error::Error>> {
            use sail_common::config::{AppConfig, SystemCatalogStore};
            use sail_common::runtime::RuntimeHandle;

            use crate::driver::job_scheduler::event_reporter;
            use crate::driver::{DriverComponents, DriverMessage, DriverOptions};
            use crate::id::{DriverId, WorkerId};

            let mut config = AppConfig::load()?;
            config.catalog.system.store = SystemCatalogStore::Memory;
            config.telemetry.disable();
            config.cluster.worker_initial_count = 1;
            config.cluster.worker_max_count = 2;
            config.cluster.worker_task_slots = 4;
            config.cluster.worker_max_idle_time_secs = worker_max_idle_time_secs;
            config.cluster.worker_heartbeat_timeout_secs = 3600;
            config.cluster.rpc_retry_strategy = sail_common::config::RetryStrategy::Fixed(
                sail_common::config::FixedRetryStrategy {
                    max_count: 2,
                    delay_secs: 10,
                },
            );
            config.cluster.worker_launch_timeout_secs = 3600;
            config.cluster.task_launch_timeout_secs = 3600;

            let reporter = event_reporter(&config)?;
            let runtime = RuntimeHandle::current();
            let options = DriverOptions::try_new(
                &config,
                runtime,
                session_id.to_string(),
                DriverId::from(1),
                0,
            )?;
            let components = DriverComponents {
                worker_manager: Box::new(NoopWorkerManager),
                event_reporter: reporter,
            };

            let mut system = ActorSystem::new();
            let handle = system.spawn::<DriverActor>((
                options,
                components,
                Arc::new(std::sync::OnceLock::new()),
            ));

            let (tx, rx) = tokio::sync::oneshot::channel();
            handle
                .send(DriverMessage::Activate { result: tx })
                .await
                .map_err(|e| e.to_string())?;
            rx.await??;

            let worker_id = WorkerId::from(1);
            let (tx, rx) = tokio::sync::oneshot::channel();
            handle
                .send(DriverMessage::RegisterWorker {
                    worker_id,
                    host: "127.0.0.1".to_string(),
                    port: 1,
                    result: tx,
                })
                .await
                .map_err(|e| e.to_string())?;
            rx.await??;

            Ok((Self { system, handle }, worker_id))
        }

        async fn inspect<R, F>(&self, f: F) -> Result<R, Box<dyn std::error::Error>>
        where
            R: Send + 'static,
            F: FnOnce(&mut DriverActor, &mut ActorContext<DriverActor>) -> R + Send + 'static,
        {
            use crate::driver::DriverMessage;

            let (tx, rx) = tokio::sync::oneshot::channel();
            self.handle
                .send(DriverMessage::Inspect {
                    callback: Box::new(move |actor, ctx| {
                        let _ = tx.send(f(actor, ctx));
                    }),
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok(rx.await?)
        }

        async fn is_worker_running(
            &self,
            worker_id: crate::id::WorkerId,
        ) -> Result<bool, Box<dyn std::error::Error>> {
            self.inspect(move |actor, _| {
                actor
                    .worker_pool
                    .get_worker_last_update(worker_id)
                    .is_some()
            })
            .await
        }

        async fn is_worker_idle(
            &self,
            worker_id: crate::id::WorkerId,
        ) -> Result<bool, Box<dyn std::error::Error>> {
            self.inspect(move |actor, _| actor.is_worker_idle(worker_id))
                .await
        }

        async fn assign_local_stream_task(
            &self,
            worker_id: crate::id::WorkerId,
            key: TaskKey,
        ) -> Result<(), Box<dyn std::error::Error>> {
            use crate::job_graph::TaskPlacement;
            use crate::task::scheduling::{TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry};

            self.inspect(move |actor, ctx| {
                let region = TaskRegion {
                    tasks: vec![(
                        TaskPlacement::Worker,
                        TaskSet {
                            entries: vec![TaskSetEntry {
                                key,
                                output: TaskOutputKind::Local,
                            }],
                        },
                    )],
                };
                actor.task_assigner.enqueue_tasks(&region)?;
                let assignments = actor.task_assigner.assign_tasks();
                assert_eq!(assignments.len(), 1);
                actor.task_assigner.track_streams(&assignments);
                // Match `run_task_batch` activity tracking without issuing a network RPC.
                actor.worker_pool.mark_worker_idle(ctx, worker_id);
                Ok::<_, crate::error::ExecutionError>(())
            })
            .await??;
            Ok(())
        }

        async fn unassign_task(&self, key: TaskKey) -> Result<(), Box<dyn std::error::Error>> {
            self.inspect(move |actor, ctx| {
                assert!(actor.unassign_task(ctx, &key).is_some());
            })
            .await
        }

        async fn clean_up_job(
            &self,
            job_id: crate::id::JobId,
            stage: Option<usize>,
        ) -> Result<(), Box<dyn std::error::Error>> {
            use crate::driver::job_scheduler::JobAction;

            let context = SessionContext::new().task_ctx();
            self.inspect(move |actor, ctx| {
                actor.run_job_action(
                    ctx,
                    JobAction::CleanUpJob {
                        job_id,
                        stage,
                        context,
                        abort_cleanups: vec![],
                    },
                );
            })
            .await
        }

        async fn advance(&self, duration: Duration) {
            tokio::time::advance(duration).await;
            crate::test_utils::yield_tasks().await;
        }

        async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error>> {
            use crate::driver::DriverMessage;

            let (tx, rx) = tokio::sync::oneshot::channel();
            let _ = self
                .handle
                .send(DriverMessage::Shutdown { result: Some(tx) })
                .await;
            let _ = rx.await;
            self.system.join().await;
            Ok(())
        }
    }

    async fn abort_worker_write(
        driver: &IdleTimerTestDriver,
        worker_id: crate::id::WorkerId,
        lost: bool,
    ) -> Result<(TaskKey, Arc<CountingListStore>, Uuid), Box<dyn std::error::Error>> {
        let store = CountingListStore::new();
        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory://test/")?, store.clone());
        let write_id = Uuid::new_v4();
        let input = MemorySourceConfig::try_new_exec(&[vec![]], Arc::new(Schema::empty()), None)?;
        let plan = Arc::new(FileWriteCommitExec::new(
            input,
            ObjectStoreUrl::parse("memory://test/")?,
            ObjectPath::from("tbl"),
            write_id,
        ));
        let key = driver
            .inspect(move |actor, ctx| {
                let (job_id, _output) =
                    actor
                        .job_scheduler
                        .accept_job(ctx, plan, session.task_ctx(), vec![])?;
                actor.refresh_job(ctx, job_id);
                let key = TaskKey {
                    job_id,
                    stage: 0,
                    partition: 0,
                    attempt: 0,
                };
                actor.job_scheduler.track_writer(&key, Some(worker_id));
                if lost {
                    actor.handle_probe_lost_worker(ctx, worker_id, tokio::time::Instant::now());
                }
                actor.handle_clean_up_job(ctx, job_id, JobOutputOutcome::Failed);
                Ok::<_, crate::error::ExecutionError>(key)
            })
            .await??;
        crate::test_utils::yield_tasks().await;
        Ok((key, store, write_id))
    }

    #[tokio::test(start_paused = true)]
    async fn idle_window_starts_after_the_last_writer_drain()
    -> Result<(), Box<dyn std::error::Error>> {
        for report_last in [false, true] {
            let (driver, worker_id) = IdleTimerTestDriver::start("idle-writer", 10).await?;
            let (first, _, _) = abort_worker_write(&driver, worker_id, false).await?;
            let (second, _, _) = abort_worker_write(&driver, worker_id, false).await?;
            assert!(!driver.is_worker_idle(worker_id).await?);
            for (key, report) in [(first, !report_last), (second, report_last)] {
                driver.advance(Duration::from_secs(12)).await;
                assert!(driver.is_worker_running(worker_id).await?);
                driver
                    .inspect(move |actor, ctx| {
                        if report {
                            actor.handle_update_task(
                                ctx,
                                super::TaskStatusUpdate {
                                    key,
                                    status: TaskStatus::Canceled,
                                    message: None,
                                    cause: None,
                                    sequence: Some(42),
                                },
                            );
                        } else {
                            actor.handle_finish_worker_writes(
                                ctx,
                                key.job_id,
                                worker_id,
                                Some(tokio::sync::oneshot::channel().0),
                            );
                        }
                    })
                    .await?;
            }
            driver.advance(Duration::from_secs(9)).await;
            assert!(driver.is_worker_running(worker_id).await?);
            driver.advance(Duration::from_secs(1)).await;
            assert!(!driver.is_worker_running(worker_id).await?);
            driver.shutdown().await?;
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn lost_writer_expires_with_a_final_sweep_without_a_report()
    -> Result<(), Box<dyn std::error::Error>> {
        let (driver, worker_id) = IdleTimerTestDriver::start("expired-writer", 7200).await?;
        let (key, store, write_id) = abort_worker_write(&driver, worker_id, true).await?;
        driver.advance(Duration::from_secs(3601)).await;
        assert_eq!(store.list_count(), 2);
        let staged = ObjectPath::from(format!("tbl/_staged-{write_id}-last"));
        store.put(&staged, PutPayload::from_static(b"x")).await?;
        // Another heartbeat window, 5s to flush status and two 10s retry delays.
        driver.advance(Duration::from_secs(3624)).await;
        assert_eq!(store.list_count(), 2);
        driver.advance(Duration::from_secs(1)).await;
        assert_eq!(store.list_count(), 3);
        assert!(matches!(
            store.head(&staged).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(
            driver
                .inspect(move |actor, _| actor
                    .job_scheduler
                    .pending_writer_workers(key.job_id)
                    .is_empty())
                .await?
        );
        assert_eq!(Arc::strong_count(&store), 1);
        driver.shutdown().await
    }

    #[tokio::test(start_paused = true)]
    async fn lost_writer_remains_tracked_until_its_terminal_report()
    -> Result<(), Box<dyn std::error::Error>> {
        let (driver, worker_id) = IdleTimerTestDriver::start("lost-writer", 7200).await?;
        let (key, store, write_id) = abort_worker_write(&driver, worker_id, true).await?;
        let job_id = key.job_id;
        assert_eq!(store.list_count(), 1);
        let staged = ObjectPath::from(format!("tbl/_staged-{write_id}-late"));
        store.put(&staged, PutPayload::from_static(b"x")).await?;
        driver.advance(Duration::from_secs(3599)).await;
        assert_eq!(store.list_count(), 1);
        driver.advance(Duration::from_secs(2)).await;
        assert_eq!(store.list_count(), 2);
        assert!(matches!(
            store.head(&staged).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(
            driver
                .inspect(move |actor, _| actor
                    .job_scheduler
                    .pending_writer_workers(job_id)
                    .contains(&worker_id))
                .await?
        );

        // A partitioned worker can still reach storage after the delayed sweep.
        let later = ObjectPath::from(format!("tbl/_staged-{write_id}-after-timeout"));
        store.put(&later, PutPayload::from_static(b"y")).await?;
        driver
            .inspect(move |actor, ctx| {
                actor.handle_update_task(
                    ctx,
                    super::TaskStatusUpdate {
                        key,
                        status: TaskStatus::Canceled,
                        message: None,
                        cause: None,
                        sequence: Some(42),
                    },
                );
            })
            .await?;
        crate::test_utils::yield_tasks().await;
        assert_eq!(store.list_count(), 3);
        assert!(matches!(
            store.head(&later).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(
            driver
                .inspect(move |actor, _| actor
                    .job_scheduler
                    .pending_writer_workers(job_id)
                    .is_empty())
                .await?
        );
        driver.shutdown().await
    }

    #[tokio::test(start_paused = true)]
    async fn local_stream_cleanup_gives_full_idle_window_after_long_task()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::id::JobId;

        let (driver, worker_id) =
            IdleTimerTestDriver::start("idle-after-long-local-stream", 10).await?;
        let job_id = JobId::from(1);
        let key = TaskKey {
            job_id,
            stage: 0,
            partition: 0,
            attempt: 0,
        };

        driver
            .assign_local_stream_task(worker_id, key.clone())
            .await?;
        assert!(!driver.is_worker_idle(worker_id).await?);

        // Exceed worker_max_idle_time while the task is running; initial probe must not stop it.
        driver.advance(Duration::from_secs(12)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // Task finishes while local streams are still tracked; worker is not idle yet.
        driver.unassign_task(key).await?;
        assert!(!driver.is_worker_idle(worker_id).await?);
        driver.advance(Duration::from_secs(1)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // Releasing local streams makes the worker idle and must arm a full 10s grace window.
        driver.clean_up_job(job_id, None).await?;
        assert!(driver.is_worker_idle(worker_id).await?);

        driver.advance(Duration::from_millis(1)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        driver
            .advance(Duration::from_secs(9) - Duration::from_millis(1))
            .await;
        assert!(driver.is_worker_running(worker_id).await?);

        // After a full 10s of genuine idleness, the idle probe stops the worker.
        driver.advance(Duration::from_secs(1)).await;
        assert!(!driver.is_worker_running(worker_id).await?);

        driver.shutdown().await
    }

    #[tokio::test(start_paused = true)]
    async fn unrelated_clean_up_job_broadcast_does_not_extend_idle_worker_timer()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::id::JobId;

        let (driver, worker_id) =
            IdleTimerTestDriver::start("unrelated-cleanup-no-extend", 10).await?;
        assert!(driver.is_worker_running(worker_id).await?);
        assert!(driver.is_worker_idle(worker_id).await?);

        // Advance 7s into the 10s idle window, then broadcast an unrelated job close.
        driver.advance(Duration::from_secs(7)).await;
        assert!(driver.is_worker_running(worker_id).await?);
        driver.clean_up_job(JobId::from(99), None).await?;

        // 2s later (9s total idle): worker is still running.
        driver.advance(Duration::from_secs(2)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // 1s later (10s total idle, only 3s after the broadcast): worker must stop on schedule.
        driver.advance(Duration::from_secs(1)).await;
        assert!(!driver.is_worker_running(worker_id).await?);

        driver.shutdown().await
    }

    #[tokio::test(start_paused = true)]
    async fn stage_local_stream_cleanup_gives_full_idle_window_after_medium_task()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::id::JobId;

        let (driver, worker_id) =
            IdleTimerTestDriver::start("idle-after-medium-stage-cleanup", 10).await?;
        let job_id = JobId::from(1);
        let key = TaskKey {
            job_id,
            stage: 0,
            partition: 0,
            attempt: 0,
        };

        driver
            .assign_local_stream_task(worker_id, key.clone())
            .await?;
        driver.advance(Duration::from_secs(6)).await;
        driver.unassign_task(key).await?;
        driver.clean_up_job(job_id, Some(0)).await?;
        assert!(driver.is_worker_idle(worker_id).await?);

        // 5s later (11s since task launch, 5s since becoming idle): worker must stay running.
        driver.advance(Duration::from_secs(5)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // 4s later (9s since becoming idle): still running.
        driver.advance(Duration::from_secs(4)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // 1s later (10s since becoming idle): stopped.
        driver.advance(Duration::from_secs(1)).await;
        assert!(!driver.is_worker_running(worker_id).await?);

        driver.shutdown().await
    }

    #[tokio::test(start_paused = true)]
    async fn partial_stream_cleanup_waits_until_last_stream_is_released()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::id::JobId;

        let (driver, worker_id) = IdleTimerTestDriver::start("partial-stream-cleanup", 10).await?;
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

        driver
            .assign_local_stream_task(worker_id, key1.clone())
            .await?;
        driver
            .assign_local_stream_task(worker_id, key2.clone())
            .await?;
        driver.unassign_task(key1).await?;
        driver.unassign_task(key2).await?;

        driver.advance(Duration::from_secs(12)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // Cleaning up job 1 leaves job 2's stream tracked; worker must remain busy and running.
        driver.clean_up_job(JobId::from(1), None).await?;
        assert!(!driver.is_worker_idle(worker_id).await?);
        driver.advance(Duration::from_secs(12)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        // Cleaning up job 2 releases the last stream and starts the full 10s idle window.
        driver.clean_up_job(JobId::from(2), None).await?;
        assert!(driver.is_worker_idle(worker_id).await?);
        driver.advance(Duration::from_secs(9)).await;
        assert!(driver.is_worker_running(worker_id).await?);

        driver.advance(Duration::from_secs(1)).await;
        assert!(!driver.is_worker_running(worker_id).await?);

        driver.shutdown().await
    }
}
