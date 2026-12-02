// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use futures::TryStreamExt;
use log::{debug, error, info, warn};
use sail_celeborn::lifecycle::{LifecycleManagerActor, LocalLifecycleManager};
use sail_common::actor::{ActorAction, ActorContext, ActorHandle};
use sail_common_datafusion::error::CommonErrorCause;
use sail_physical_plan::range_split::range_split_from_batches;
use sail_python_udf::error::PyErrExtractor;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::driver::actor::DriverActor;
use crate::driver::job_scheduler::{
    EncodedStagePlan, JobAction, PlannedJob, RangeShuffleUpdate, TaskState,
};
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
use crate::task::definition::TaskDefinition;
use crate::task::scheduling::{TaskAssignment, TaskAssignmentGetter, TaskStreamAssignment};
use crate::task_runner::{TaskBatchContext, TaskRunnerMessage};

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

    pub(super) fn handle_probe_idle_worker(
        &mut self,
        ctx: &mut ActorContext<Self>,
        worker_id: WorkerId,
        instant: Instant,
    ) -> ActorAction {
        if self.task_assigner.is_worker_idle(worker_id)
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
        graph: PlannedJob,
        result: oneshot::Sender<ExecutionResult<SendableRecordBatchStream>>,
    ) -> ActorAction {
        let out = self.job_scheduler.accept_job(ctx, graph);
        if let Ok((job_id, _)) = &out {
            self.refresh_job(ctx, *job_id);
            self.run_tasks(ctx);
            self.reconcile_worker_demands(ctx);
        }
        let _ = result.send(out.map(|(_, stream)| stream));
        ActorAction::Continue
    }

    pub(super) fn handle_commit_job(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        result: oneshot::Sender<datafusion::common::Result<()>>,
    ) -> ActorAction {
        // The job has ended for its commit from here on, so the commit
        // messages that arrive later are aborted. The job keeps its status
        // until it is cleaned up with the result of the commit.
        let commit = self
            .job_scheduler
            .end_job_commits(job_id, JobOutputOutcome::Completed);
        ctx.spawn(async move {
            let _ = result.send(commit.await);
        });
        ActorAction::Continue
    }

    pub(super) fn handle_clean_up_job(
        &mut self,
        ctx: &mut ActorContext<Self>,
        job_id: JobId,
        outcome: JobOutputOutcome,
    ) -> ActorAction {
        // Cancel running tasks before ending the commit, so workers stop
        // staging files before leftover staged objects are listed.
        self.clean_up_job(ctx, job_id, outcome);
        // The commit of a job that has failed or is canceled is aborted.
        // Nothing is left to do here for a commit that has been run.
        let commit = self.job_scheduler.end_job_commits(job_id, outcome);
        ctx.spawn(async move {
            let _ = commit.await;
        });
        self.run_tasks(ctx);
        self.reconcile_worker_demands(ctx);
        ActorAction::Continue
    }

    pub(super) fn handle_update_task(
        &mut self,
        ctx: &mut ActorContext<Self>,
        key: TaskKey,
        status: TaskStatus,
        message: Option<String>,
        cause: Option<CommonErrorCause>,
        commit_messages: Vec<Vec<u8>>,
        sequence: Option<u64>,
    ) -> ActorAction {
        if let Some(sequence) = sequence {
            if self
                .task_sequences
                .get(&key)
                .is_some_and(|s| sequence <= *s)
            {
                // The task status update is outdated, so we skip the remaining logic.
                // Its commit messages are those of the update that was handled.
                warn!("{} sequence {sequence} is stale", TaskKeyDisplay(&key));
                return ActorAction::Continue;
            }
            self.task_sequences.insert(key.clone(), sequence);
        }
        // The commit messages are recorded before the status can end the job.
        if let Some(abort) = self
            .job_scheduler
            .add_commit_messages(&key, commit_messages)
        {
            ctx.spawn(abort);
        }
        match status {
            TaskStatus::Running => {
                if self
                    .job_scheduler
                    .update_task(&key, TaskState::Running, message, cause)
                {
                    self.refresh_job(ctx, key.job_id);
                }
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
        update: ExecutionResult<RangeShuffleUpdate>,
    ) -> ActorAction {
        for action in self
            .job_scheduler
            .resolve_range_shuffle(job_id, shuffle, update)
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
            .get_task_state(&key)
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
                ctx.send_with_delay(DriverMessage::ProbePendingTask { key }, delay);
            } else {
                let message = "task scheduling timeout".to_string();
                let cause = CommonErrorCause::Execution(message.clone());
                ctx.send(DriverMessage::UpdateTask {
                    key,
                    status: TaskStatus::Failed,
                    message: Some(message),
                    cause: Some(cause),
                    commit_messages: vec![],
                    sequence: None,
                })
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
        match action {
            JobAction::ScheduleTaskRegion { region } => {
                debug!(
                    "scheduling task region with {} task sets",
                    region.tasks.len()
                );
                if let Err(e) = self.task_assigner.enqueue_tasks(&region) {
                    // Failing one task fails the entire region. Report this as a
                    // separate message so that the current job actions finish first.
                    if let Some(key) = region.tasks.iter().flat_map(|(_, set)| set.tasks()).next() {
                        ctx.send(DriverMessage::UpdateTask {
                            key: key.clone(),
                            status: TaskStatus::Failed,
                            message: Some(e.to_string()),
                            cause: Some(CommonErrorCause::new::<PyErrExtractor>(&e)),
                            commit_messages: vec![],
                            sequence: None,
                        });
                    }
                    return;
                }
                for (_, set) in &region.tasks {
                    for entry in &set.entries {
                        ctx.send_with_delay(
                            DriverMessage::ProbePendingTask {
                                key: entry.key.clone(),
                            },
                            self.options.task_launch_timeout,
                        );
                    }
                }
            }
            JobAction::CancelTask { key } => {
                debug!("canceling task {}", TaskKeyDisplay(&key));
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
                debug!("extending job output with {}", TaskStreamKeyDisplay(&key));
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
                        .map_err(|error| TaskStreamError::External(Arc::new(error)))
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
                debug!("failing job output");
                ctx.spawn(async move {
                    handle.send(JobOutputItem::Error { cause }).await;
                });
            }
            JobAction::ReadRangeSplitPoints {
                graph,
                job_id,
                shuffle,
                key,
                schema,
            } => {
                debug!("reading split points for job {job_id} range shuffle {shuffle}");
                // The split points are picked on the driver, so their stream is local.
                let task_runner = self.task_runner.clone();
                let driver = ctx.handle().clone();
                let compute = self.options.runtime.compute().clone();
                ctx.spawn(async move {
                    let plan = compute.spawn(async move {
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
                        RangeShuffleUpdate::try_new(
                            job_id,
                            &graph,
                            shuffle,
                            range_split_from_batches(&batches)?.partitions(),
                        )
                    });
                    let update = tokio_util::task::AbortOnDropHandle::new(plan)
                        .await
                        .map_err(ExecutionError::from)
                        .and_then(|result| result);
                    let _ = driver
                        .send(DriverMessage::RangeSplitPointsRead {
                            job_id,
                            shuffle,
                            update,
                        })
                        .await;
                });
            }
            JobAction::CleanUpJob {
                job_id,
                stage,
                context,
            } => {
                debug!("cleaning up job {job_id} stage {stage:?}");
                // Job closure is a lifecycle operation, independent of shuffle ownership.
                // Keep a closed-job record even on workers whose streams were cleaned earlier.
                if stage.is_none() {
                    if let Some(task_runner) = self.task_runner.clone() {
                        ctx.spawn(async move {
                            let _ = task_runner
                                .send(TaskRunnerMessage::CloseJob { job_id })
                                .await;
                        });
                    }
                    for worker_id in self.task_assigner.active_worker_ids() {
                        self.worker_pool.clean_up_job(ctx, worker_id, job_id, None);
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
        if let TaskAssignment::Worker { worker_id, .. } = &assignment
            && self.task_assigner.is_worker_idle(*worker_id)
        {
            // A long-running task may outlive every previously scheduled idle probe.
            // Start a fresh idle window when its worker has no remaining work or streams.
            self.worker_pool.mark_worker_idle(ctx, *worker_id);
        }
        Some(assignment)
    }

    /// Reserve complete regions before resolving any routing. Definitions are scoped to this
    /// scheduling snapshot; batches additionally preserve region and worker boundaries.
    fn run_tasks(&mut self, ctx: &mut ActorContext<Self>) {
        let assignments = self.task_assigner.assign_tasks();
        self.task_assigner.track_streams(&assignments);
        let mut batches = indexmap::IndexMap::<_, Vec<TaskKey>>::new();
        for assignment in assignments {
            let worker_id = match assignment.assignment {
                TaskAssignment::Driver => None,
                TaskAssignment::Worker { worker_id, .. } => Some(worker_id),
            };
            for entry in assignment.set.entries {
                let Some(region) = self.job_scheduler.task_region(&entry.key) else {
                    ctx.send(DriverMessage::UpdateTask {
                        key: entry.key,
                        status: TaskStatus::Failed,
                        message: Some("task region not found".into()),
                        cause: None,
                        commit_messages: vec![],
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
                            commit_messages: vec![],
                            sequence: None,
                        });
                    }
                    continue;
                }
            };
            for key in &keys {
                self.job_scheduler
                    .update_task(key, TaskState::Scheduled, None, None);
            }
            let tasks = keys
                .into_iter()
                .map(|key| TaskAttempt {
                    partition: key.partition,
                    attempt: key.attempt,
                })
                .collect::<Vec<_>>();
            if let Some(worker_id) = worker_id {
                let TaskDefinition {
                    plan,
                    inputs,
                    output,
                } = Arc::unwrap_or_clone(definition);
                let EncodedStagePlan::Worker(plan) = plan else {
                    for task in tasks {
                        ctx.send(DriverMessage::UpdateTask {
                            key: task.task_key(job_id, stage),
                            status: TaskStatus::Failed,
                            message: Some("driver stage assigned to worker".into()),
                            cause: None,
                            commit_messages: vec![],
                            sequence: None,
                        });
                    }
                    continue;
                };
                self.worker_pool.run_task_batch(
                    ctx,
                    worker_id,
                    job_id,
                    stage,
                    tasks,
                    Arc::new(TaskDefinition {
                        plan,
                        inputs,
                        output,
                    }),
                    session.clone(),
                );
            } else {
                let TaskDefinition {
                    plan,
                    inputs,
                    output,
                } = Arc::unwrap_or_clone(definition);
                let EncodedStagePlan::Driver(plan) = plan else {
                    for task in tasks {
                        ctx.send(DriverMessage::UpdateTask {
                            key: task.task_key(job_id, stage),
                            status: TaskStatus::Failed,
                            message: Some("worker stage assigned to driver".into()),
                            cause: None,
                            commit_messages: vec![],
                            sequence: None,
                        });
                    }
                    continue;
                };
                let definition = Arc::new(TaskDefinition {
                    plan,
                    inputs,
                    output,
                });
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
                                    commit_messages: vec![],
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

    use datafusion::execution::SendableRecordBatchStream;
    use sail_common::actor::{Actor, ActorContext, ActorSystem};
    use tokio::sync::oneshot::error::TryRecvError;
    use tokio::sync::{Semaphore, oneshot};

    use crate::driver::job_scheduler::commit_tests::{
        CommitCalls, RecordingCommit, TASKS, TestError, abort, accept_job, commit, driver_options,
        job_status, message, settle, strs,
    };
    use crate::driver::output::JobOutputOutcome;
    use crate::driver::{DriverActor, TaskStatus};
    use crate::id::{JobId, TaskKey};

    /// A driver with a job of two stages with two partitions each, whose
    /// tasks are not run, so that the test decides what they report.
    struct Driver {
        actor: DriverActor,
        ctx: ActorContext<DriverActor>,
        job_id: JobId,
        calls: CommitCalls,
        _output: SendableRecordBatchStream,
        _system: ActorSystem,
    }

    impl Driver {
        /// Accepts a job with a commit.
        fn try_new(
            name: &str,
            commit: impl FnOnce(RecordingCommit) -> RecordingCommit,
        ) -> Result<Self, TestError> {
            let calls = CommitCalls::default();
            let mut system = ActorSystem::new();
            // The messages that the driver sends to itself go to another driver,
            // which does not have the job, so that the test decides their order.
            let other = system.spawn::<DriverActor>(driver_options(name, 4)?);
            let mut ctx = ActorContext::new(&other);
            let mut actor = DriverActor::new(driver_options(name, 4)?);
            let commit = commit(RecordingCommit::new(&calls));
            let (job_id, output) = accept_job(&mut actor.job_scheduler, &mut ctx, commit)?;
            actor.refresh_job(&mut ctx, job_id);
            actor.run_tasks(&mut ctx);
            Ok(Self {
                actor,
                ctx,
                job_id,
                calls,
                _output: output,
                _system: system,
            })
        }

        /// Handles the status of a task attempt that a worker reports.
        fn report(
            &mut self,
            (stage, partition, attempt): (usize, usize, usize),
            status: TaskStatus,
            messages: Vec<Vec<u8>>,
            sequence: u64,
        ) {
            let key = TaskKey {
                job_id: self.job_id,
                stage,
                partition,
                attempt,
            };
            let _ = self.actor.handle_update_task(
                &mut self.ctx,
                key,
                status,
                None,
                None,
                messages,
                Some(sequence),
            );
        }

        /// Every task attempt succeeds with one message, whose payload names
        /// the task attempt. Each report is delivered as many times as told,
        /// with the sequence of the task. Returns the payloads.
        fn succeed_all(&mut self, attempt: usize, deliveries: usize) -> Vec<String> {
            let mut payloads = vec![];
            for (sequence, (stage, partition)) in TASKS.into_iter().enumerate() {
                let payload = format!("s{stage}p{partition}a{attempt}");
                for _ in 0..deliveries {
                    self.report(
                        (stage, partition, attempt),
                        TaskStatus::Succeeded,
                        vec![message(&payload)],
                        10 + sequence as u64,
                    );
                }
                payloads.push(payload);
            }
            payloads
        }

        /// Handles the request of the output of the job, which has completed,
        /// for its commit. Returns the receiver of the result of the commit.
        fn commit(&mut self) -> oneshot::Receiver<datafusion::common::Result<()>> {
            let (sender, result) = oneshot::channel();
            let _ = self
                .actor
                .handle_commit_job(&mut self.ctx, self.job_id, sender);
            result
        }

        /// Ends the job as its output does when it has ended with the outcome.
        /// Returns the result of the commit of a job that has completed.
        async fn end(
            &mut self,
            outcome: JobOutputOutcome,
        ) -> Result<datafusion::common::Result<()>, TestError> {
            let result = match outcome {
                JobOutputOutcome::Completed => self.commit().await?,
                JobOutputOutcome::Failed | JobOutputOutcome::Canceled => Ok(()),
            };
            let outcome = match result {
                Ok(()) => outcome,
                Err(_) => JobOutputOutcome::Failed,
            };
            let _ = self
                .actor
                .handle_clean_up_job(&mut self.ctx, self.job_id, outcome);
            Ok(result)
        }

        fn status(&self) -> &'static str {
            job_status(&self.actor.job_scheduler, self.job_id)
        }
    }

    /// A worker sends a report again, with the same sequence, when it has not
    /// seen the response of the driver. The messages of the report are not
    /// recorded again and not aborted, since the first delivery has given them
    /// to the commit of the job.
    #[tokio::test]
    async fn task_report_that_is_delivered_twice_is_recorded_once() -> Result<(), TestError> {
        let mut driver = Driver::try_new("commit-duplicate-report", |commit| commit)?;
        // An attempt fails, and every task gets a second attempt.
        for _ in 0..2 {
            driver.report((0, 0, 0), TaskStatus::Failed, vec![message("s0p0a0")], 1);
        }
        let last = driver.succeed_all(1, 2);
        assert_eq!(driver.status(), "DRAINING");
        settle().await;
        assert_eq!(driver.calls.take(), vec![]);

        driver.end(JobOutputOutcome::Completed).await??;
        assert_eq!(driver.status(), "SUCCEEDED");
        assert_eq!(
            driver.calls.take(),
            vec![
                abort(&["s0p0a0"], false),
                commit(&strs(&last)),
                abort(&[], true),
            ]
        );

        // The reports are delivered again when the job has ended. The files
        // of the last attempts are committed, so nothing aborts them.
        driver.succeed_all(1, 1);
        driver.report((0, 0, 0), TaskStatus::Failed, vec![message("s0p0a0")], 1);
        settle().await;
        assert_eq!(driver.calls.take(), vec![]);

        // A report that the driver has not handled before is aborted once.
        for _ in 0..2 {
            driver.report((1, 0, 0), TaskStatus::Canceled, vec![message("s1p0a0")], 2);
        }
        settle().await;
        assert_eq!(driver.calls.take(), vec![abort(&["s1p0a0"], false)]);
        Ok(())
    }

    /// A task attempt with a large list of staged files sends its commit
    /// messages in several `Running` reports before the status that ends it.
    /// Intermediate `Running` reports do not re-trigger task state transitions.
    #[tokio::test]
    async fn task_messages_of_several_reports_are_committed_together() -> Result<(), TestError> {
        use crate::driver::job_scheduler::TaskState;

        let mut driver = Driver::try_new("commit-split-report", |commit| commit)?;
        let key0 = TaskKey {
            job_id: driver.job_id,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert!(
            driver
                .actor
                .job_scheduler
                .update_task(&key0, TaskState::Running, None, None)
        );
        assert!(
            !driver
                .actor
                .job_scheduler
                .update_task(&key0, TaskState::Running, None, None)
        );

        // An attempt sends two parts and then fails.
        driver.report((0, 0, 0), TaskStatus::Running, vec![message("a0p0")], 1);
        driver.report((0, 0, 0), TaskStatus::Failed, vec![message("a0p1")], 2);

        // On the second attempt, task (0, 0, 1) sends its messages in three
        // reports, each delivered twice.
        for _ in 0..2 {
            driver.report((0, 0, 1), TaskStatus::Running, vec![message("a1p0")], 3);
        }
        for _ in 0..2 {
            driver.report((0, 0, 1), TaskStatus::Running, vec![message("a1p1")], 4);
        }
        for _ in 0..2 {
            driver.report((0, 0, 1), TaskStatus::Succeeded, vec![message("a1p2")], 5);
        }
        let mut expected = vec!["a1p0".to_string(), "a1p1".to_string(), "a1p2".to_string()];
        for (i, (stage, partition)) in TASKS.into_iter().skip(1).enumerate() {
            let payload = format!("s{stage}p{partition}a1");
            driver.report(
                (stage, partition, 1),
                TaskStatus::Succeeded,
                vec![message(&payload)],
                10 + i as u64,
            );
            expected.push(payload);
        }
        assert_eq!(driver.status(), "DRAINING");
        driver.end(JobOutputOutcome::Completed).await??;
        assert_eq!(driver.status(), "SUCCEEDED");
        assert_eq!(
            driver.calls.take(),
            vec![
                abort(&["a0p0", "a0p1"], false),
                commit(&strs(&expected)),
                abort(&[], true),
            ]
        );

        // After the job has ended, each late report is aborted once.
        driver.report((1, 0, 0), TaskStatus::Running, vec![message("late0")], 20);
        driver.report((1, 0, 0), TaskStatus::Canceled, vec![message("late1")], 21);
        settle().await;
        assert_eq!(
            driver.calls.take(),
            vec![abort(&["late0"], false), abort(&["late1"], false)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn end_of_a_job_reports_the_result_of_its_commit_when_the_commit_has_ended()
    -> Result<(), TestError> {
        for error in [None, Some("commit failure")] {
            let gate = Arc::new(Semaphore::new(0));
            let mut driver = Driver::try_new("commit-result", |commit| {
                let commit = commit.with_gate(&gate);
                match error {
                    Some(error) => commit.with_error(error),
                    None => commit,
                }
            })?;
            let last = driver.succeed_all(0, 1);
            let mut result = driver.commit();
            // The commit runs, and nothing is reported before it has ended.
            settle().await;
            assert_eq!(
                driver.calls.take(),
                vec![abort(&[], false), commit(&strs(&last))]
            );
            assert!(matches!(result.try_recv(), Err(TryRecvError::Empty)));
            assert_eq!(driver.status(), "DRAINING");
            gate.add_permits(1);
            let result = result.await?;
            match error {
                Some(error) => assert!(
                    matches!(&result, Err(e) if e.to_string().contains(error)),
                    "{result:?}"
                ),
                None => assert!(result.is_ok(), "{result:?}"),
            }
            // The job has no final status before it is cleaned up.
            assert_eq!(driver.status(), "DRAINING");
            settle().await;
            assert_eq!(driver.calls.take(), vec![]);
        }
        Ok(())
    }

    /// A job has succeeded only when its commit has. The job of a write whose
    /// files cannot be published has failed, as the write has.
    #[tokio::test]
    async fn job_has_failed_when_its_commit_has_failed() -> Result<(), TestError> {
        let mut driver = Driver::try_new("commit-failure-status", |commit| {
            commit.with_error("commit failure")
        })?;
        driver.succeed_all(0, 1);
        assert_eq!(driver.status(), "DRAINING");
        let result = driver.end(JobOutputOutcome::Completed).await?;
        assert!(
            matches!(&result, Err(e) if e.to_string().contains("commit failure")),
            "{result:?}"
        );
        assert_eq!(driver.status(), "FAILED");
        Ok(())
    }

    #[tokio::test]
    async fn job_that_is_canceled_while_its_tasks_succeed_commits_nothing() -> Result<(), TestError>
    {
        // The job ends before the report of the last task.
        let mut driver = Driver::try_new("commit-cancel-race", |commit| commit)?;
        for (sequence, task) in [(0, 0, 0), (0, 1, 0), (1, 0, 0)].into_iter().enumerate() {
            let payload = format!("task{sequence}");
            driver.report(
                task,
                TaskStatus::Succeeded,
                vec![message(&payload)],
                sequence as u64,
            );
        }
        assert_eq!(driver.status(), "RUNNING");
        driver.end(JobOutputOutcome::Canceled).await??;
        settle().await;
        assert_eq!(driver.status(), "CANCELED");
        assert_eq!(
            driver.calls.take(),
            vec![abort(&["task0", "task1", "task2"], true)]
        );
        driver.report((1, 1, 0), TaskStatus::Succeeded, vec![message("task3")], 3);
        settle().await;
        assert_eq!(driver.calls.take(), vec![abort(&["task3"], false)]);
        assert_eq!(driver.status(), "CANCELED");

        // The job ends after the report of the last task.
        for outcome in [JobOutputOutcome::Canceled, JobOutputOutcome::Failed] {
            let mut driver = Driver::try_new("commit-cancel-race", |commit| commit)?;
            let last = driver.succeed_all(0, 1);
            assert_eq!(driver.status(), "DRAINING");
            driver.end(outcome).await??;
            settle().await;
            assert_eq!(driver.calls.take(), vec![abort(&strs(&last), true)]);
        }
        Ok(())
    }

    /// Every task has succeeded and the driver has ended the job. The driver
    /// then stops before the work that it has spawned is polled. The commit
    /// runs in a task of its own, so the messages are still committed.
    #[tokio::test]
    async fn driver_that_stops_after_the_job_has_ended_still_commits_the_messages()
    -> Result<(), TestError> {
        let mut driver = Driver::try_new("commit-stop-before-commit", |commit| commit)?;
        let last = driver.succeed_all(0, 1);
        let result = driver.commit();
        // The driver stops: `ActorRunner` drops the context of the actor, and
        // the actor stops its scheduler.
        let Driver {
            mut actor,
            ctx,
            calls,
            ..
        } = driver;
        drop(ctx);
        actor.job_scheduler.stop();
        settle().await;
        // Nothing is left to receive the result of the commit.
        assert!(result.await.is_err());
        let calls = calls.take();
        let handled = |payload: &String| {
            calls.iter().any(|call| match call {
                crate::driver::job_scheduler::commit_tests::CommitCall::Commit {
                    payloads, ..
                }
                | crate::driver::job_scheduler::commit_tests::CommitCall::Abort {
                    payloads, ..
                } => payloads.contains(payload),
            })
        };
        assert!(
            last.iter().all(handled),
            "messages {last:?} are neither committed nor aborted: {calls:?}"
        );
        Ok(())
    }
}
