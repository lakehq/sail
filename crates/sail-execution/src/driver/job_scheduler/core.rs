// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_proto::physical_plan::PhysicalExtensionCodec;
use indexmap::{IndexMap, IndexSet};
use log::{debug, warn};
use sail_common::actor::{ActorContext, ActorTimer};
use sail_common_datafusion::catalog::{TableAccessCleanup, TableAccessCleanupGuard};
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::session::job::extract_access_cleanups;
use sail_data_source::formats::parquet::writer::exec::ParquetWriteExec;
use sail_data_source::listing::commit::{AbortedWriteCleanup, FileWriteCommitExec};
use sail_data_source::listing::staged_commit::{StagedFileWriteCommitExec, StagedFileWriteExec};
use sail_python_udf::error::PyErrExtractor;
use sail_system_store::SystemEvent;
use sail_telemetry::events::SystemEventReporter;
use uuid::Uuid;

use crate::driver::DriverActor;
use crate::driver::job_scheduler::state::{
    AbortedJobWrites, JobAbortCleanup, JobDescriptor, PendingWriter, RangeShuffleState, StageState,
    TaskAttemptDescriptor, TaskRegionState, TaskState, WorkerWriteDrain,
};
use crate::driver::job_scheduler::topology::{TaskRegionTopology, TaskTopology};
use crate::driver::job_scheduler::{JobAction, JobScheduler, JobState};
use crate::driver::output::{JobOutputOutcome, build_job_output};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskKey, TaskKeyDisplay, TaskStreamKey, WorkerId};
use crate::job_graph::{
    InputMode, JobGraph, OutputDistribution, OutputMode, Stage, StageInput, TaskPlacement,
};
use crate::plan::StageInputExec;
use crate::proto::{
    encode_remote_partitioning, encode_remote_physical_expr, encode_remote_physical_plan,
};
use crate::shuffle::ShuffleBackendKind;
use crate::task::definition::{
    TaskDefinition, TaskInput, TaskInputKey, TaskInputLocator, TaskOutput, TaskOutputDistribution,
    TaskOutputLocator,
};
use crate::task::scheduling::{
    TaskAssignment, TaskAssignmentGetter, TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry,
};
use crate::worker::r#gen::JobSession;

impl JobScheduler {
    fn next_job_id(&mut self) -> ExecutionResult<JobId> {
        self.job_id_generator.generate()
    }

    pub fn accept_job(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        mut access_cleanups: Vec<TableAccessCleanup>,
    ) -> ExecutionResult<(JobId, SendableRecordBatchStream)> {
        let mut cleanup_guard = TableAccessCleanupGuard::new(access_cleanups.clone());
        let (plan, extracted_cleanups) = extract_access_cleanups(plan)?;
        if !extracted_cleanups.is_empty() {
            cleanup_guard.extend(extracted_cleanups.clone());
            access_cleanups.extend(extracted_cleanups);
        }
        let job_id = self.next_job_id()?;

        debug!(
            "job {job_id} execution plan\n{}",
            DisplayableExecutionPlan::new(plan.as_ref()).indent(true)
        );
        let graph = JobGraph::try_new(
            plan,
            crate::job_graph::JobGraphOptions {
                shuffle_backend: self.options.shuffle_backend.clone(),
            },
        )?;
        debug!("job {job_id} job graph \n{graph}");
        let (context, abort_cleanups) = Self::register_abort_cleanups(&graph, &context)?;

        let (output, stream) = build_job_output(
            ctx,
            job_id,
            graph.schema().clone(),
            self.shutdown.clone(),
            access_cleanups.clone(),
        );
        let mut descriptor = JobDescriptor::try_new(graph, JobState::Running { output }, context)?;
        descriptor.abort_cleanups = abort_cleanups;
        descriptor.access_cleanups = access_cleanups;
        cleanup_guard.defuse();
        self.jobs.insert(job_id, descriptor);

        if let Some(job) = self.jobs.get(&job_id) {
            let event_reporter = &self.event_reporter;
            let session_id = &self.options.session_id;
            event_reporter.report(SystemEvent::JobCreated {
                session_id: session_id.clone(),
                job_id: u64::from(job_id),
                status: job.state.status().to_string(),
                created_at: Utc::now(),
            });
            for (s, (stage, descriptor)) in job.graph.stages().iter().zip(&job.stages).enumerate() {
                event_reporter.report(SystemEvent::StageCreated {
                    session_id: session_id.clone(),
                    job_id: u64::from(job_id),
                    stage: s as u64,
                    partitions: stage.plan.output_partitioning().partition_count() as u64,
                    inputs: stage.inputs.iter().map(Into::into).collect(),
                    group: stage.group.clone(),
                    mode: stage.mode.to_string(),
                    distribution: stage.distribution.to_string(),
                    placement: stage.placement.to_string(),
                    status: descriptor.state.status().to_string(),
                    created_at: Utc::now(),
                });
            }
        }

        Ok((job_id, stream))
    }

    fn is_persisted_commit_input(
        graph: &JobGraph,
        stage_idx: usize,
        input: &Arc<dyn ExecutionPlan>,
    ) -> bool {
        let Some(stage) = graph.stages().get(stage_idx) else {
            return false;
        };
        let mut persisted = false;
        let _ = input.apply(|node| {
            if let Some(placeholder) = node.downcast_ref::<StageInputExec<usize>>()
                && let Some(input) = stage.inputs.get(*placeholder.input())
                && let Some(producer) = graph.stages().get(input.stage)
                && (!matches!(producer.mode, OutputMode::Pipelined)
                    || graph.reads_after_phase_cut(input.stage, stage_idx))
            {
                persisted = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        persisted
    }

    fn register_abort_cleanups(
        graph: &JobGraph,
        context: &Arc<TaskContext>,
    ) -> ExecutionResult<(Arc<TaskContext>, Vec<JobAbortCleanup>)> {
        let mut writes = Vec::new();
        let mut staged_writes = Vec::new();
        let mut writer_stages: HashMap<Uuid, Vec<usize>> = HashMap::new();
        let mut staged_writer_stages: HashMap<object_store::path::Path, Vec<usize>> =
            HashMap::new();
        for (s, stage) in graph.stages().iter().enumerate() {
            stage.plan.apply(|node| {
                if let Some(write) = node.downcast_ref::<FileWriteCommitExec>() {
                    writes.push((
                        write,
                        Self::is_persisted_commit_input(graph, s, write.input()),
                    ));
                } else if let Some(write) = node.downcast_ref::<StagedFileWriteCommitExec>() {
                    staged_writes.push((
                        write,
                        Self::is_persisted_commit_input(graph, s, write.input()),
                    ));
                } else if let Some(writer) = node.downcast_ref::<ParquetWriteExec>() {
                    let stages = writer_stages.entry(*writer.write_id()).or_default();
                    if !stages.contains(&s) {
                        stages.push(s);
                    }
                } else if let Some(writer) = node.downcast_ref::<StagedFileWriteExec>() {
                    let stages = staged_writer_stages
                        .entry(writer.staging_path().clone())
                        .or_default();
                    if !stages.contains(&s) {
                        stages.push(s);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        for (write, _) in &staged_writes {
            let staging_dir = sail_data_source::listing::staged_commit::staging_directory_path(
                write.table_path(),
                write.write_id(),
            );
            if let Some(stages) = staged_writer_stages.get(&staging_dir) {
                writer_stages
                    .entry(*write.write_id())
                    .or_default()
                    .extend(stages.iter().copied());
            }
        }
        let (context, cleanups) =
            AbortedWriteCleanup::from_writes_and_staged(writes, staged_writes, context)?;
        let abort_cleanups = cleanups
            .into_iter()
            .map(|cleanup| {
                let stages = writer_stages
                    .get(cleanup.write_id())
                    .cloned()
                    .unwrap_or_default();
                JobAbortCleanup {
                    cleanup,
                    writer_stages: stages,
                }
            })
            .collect();
        Ok((context, abort_cleanups))
    }

    pub fn task_attempt_mut(&mut self, key: &TaskKey) -> Option<&mut TaskAttemptDescriptor> {
        self.jobs
            .get_mut(&key.job_id)?
            .stages
            .get_mut(key.stage)?
            .tasks
            .get_mut(key.partition)?
            .attempts
            .get_mut(key.attempt)
    }

    pub fn track_writer(&mut self, key: &TaskKey, worker_id: Option<WorkerId>) {
        if let Some(job) = self.jobs.get_mut(&key.job_id)
            && job
                .abort_cleanups
                .iter()
                .any(|entry| entry.tracks_stage(key.stage))
        {
            job.pending_writers.insert(
                key.clone(),
                PendingWriter {
                    worker_id,
                    sequence: None,
                },
            );
        }
    }

    /// An unsequenced dispatch failure cannot prove that a remote worker never
    /// admitted the task. Wait for its terminal report or the worker's close acknowledgement.
    pub fn writer_finished(&mut self, key: &TaskKey, sequence: Option<u64>) {
        if let Some(job) = self.jobs.get_mut(&key.job_id)
            && job
                .pending_writers
                .get(key)
                .is_some_and(|writer| writer.worker_id.is_some() == sequence.is_some())
        {
            job.pending_writers.remove(key);
        }
    }

    pub fn update_task(
        &mut self,
        key: &TaskKey,
        state: TaskState,
        message: Option<String>,
        cause: Option<CommonErrorCause>,
    ) {
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        let Some(attempt) = self.task_attempt_mut(key) else {
            warn!("{} not found", TaskKeyDisplay(key));
            return;
        };
        attempt.state = attempt.state.consolidate(state);
        if attempt.state != TaskState::Created {
            attempt.launch_timer.cancel();
        }
        attempt.messages.extend(message);
        if let Some(cause) = cause {
            attempt.cause = Some(cause);
        }
        event_reporter.report(SystemEvent::TaskUpdated {
            session_id,
            job_id: u64::from(key.job_id),
            stage: key.stage as u64,
            partition: key.partition as u64,
            attempt: key.attempt as u64,
            status: attempt.state.status().to_string(),
            updated_at: Utc::now(),
        });
    }

    // A failed job can still own queued attempts until its output closes.
    pub fn running_job_task_state(&self, key: &TaskKey) -> Option<TaskState> {
        let attempt = self
            .jobs
            .get(&key.job_id)
            .filter(|job| matches!(job.state, JobState::Running { .. }))
            .and_then(|job| job.stages.get(key.stage))
            .and_then(|stage| stage.tasks.get(key.partition))
            .and_then(|task| task.attempts.get(key.attempt));
        attempt.map(|x| x.state)
    }

    /// Determine the actions needed in the driver for the job whose
    /// task states may have changed.
    ///
    /// The method first determines the task regions and then decides
    /// the actions to take.
    ///   1. For each task region, if any task attempt fails, all existing task attempts
    ///      in the region are canceled if not already.
    ///   2. If any task in the final stages is running or has succeeded, all its channels are
    ///      added as job output streams if not already.
    ///   3. If any task fails without allowing a retry or exceeds the maximum allowed
    ///      attempts, the task region and the job are marked as failed.
    ///   4. For each stage, if the task regions of the stage and all the stages that consume
    ///      it have succeeded, remove the output streams of the stage if not already.
    ///   5. If all the task regions have succeeded, the job is marked as succeeded.
    ///   6. For each task region, schedule the tasks of the region if all the dependency
    ///      regions have succeeded.
    pub fn refresh_job(&mut self, job_id: JobId) -> Vec<JobAction> {
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        let Some(job) = self.jobs.get_mut(&job_id) else {
            return vec![];
        };
        if !matches!(job.state, JobState::Running { .. }) {
            return vec![];
        }

        let mut actions = vec![];

        actions.extend(Self::cascade_cancel_task_attempts(
            job_id,
            job,
            &event_reporter,
            &session_id,
        ));
        actions.extend(Self::extend_job_output(job_id, job));

        Self::update_task_regions(job, self.options.task_max_attempts);

        if job
            .regions
            .iter()
            .any(|x| matches!(x.state, TaskRegionState::Failed))
        {
            job.run_access_cleanups();
            let cause = Self::infer_job_failure_cause(job);
            if let JobState::Running { output, .. } = &job.state {
                actions.push(JobAction::FailJobOutput {
                    handle: output.handle(),
                    cause,
                })
            }
            job.state = JobState::Failed;
            event_reporter.report(SystemEvent::JobUpdated {
                session_id,
                job_id: u64::from(job_id),
                status: job.state.status().to_string(),
                updated_at: Utc::now(),
            });
            return actions;
        }

        actions.extend(Self::clean_up_job_by_stage(
            job_id,
            job,
            &event_reporter,
            &session_id,
        ));

        if job
            .regions
            .iter()
            .all(|x| matches!(x.state, TaskRegionState::Succeeded))
        {
            job.run_access_cleanups();
            // This drops `JobOutputManager` in the job state,
            // so that `JobOutputStream` turns to the draining state as well.
            job.state = JobState::Draining;
            event_reporter.report(SystemEvent::JobUpdated {
                session_id,
                job_id: u64::from(job_id),
                status: job.state.status().to_string(),
                updated_at: Utc::now(),
            });
            return actions;
        }

        actions.extend(Self::read_range_split_points(job_id, job));
        actions.extend(Self::schedule_task_regions(
            job_id,
            job,
            &event_reporter,
            &session_id,
        ));

        actions
    }

    /// Reads the split points of each range shuffle once they are picked.
    fn read_range_split_points(job_id: JobId, job: &mut JobDescriptor) -> Vec<JobAction> {
        let mut actions = vec![];
        for (shuffle, range) in job.graph.range_shuffles().iter().enumerate() {
            if job.range_shuffles[shuffle] != RangeShuffleState::Sampling {
                continue;
            }
            let Some(tasks) = job.stages.get(range.split_points).map(|x| &x.tasks) else {
                continue;
            };
            // The split points have one partition.
            let Some((attempt, head)) = tasks.first().and_then(|x| x.attempts.split_last()) else {
                continue;
            };
            if !matches!(attempt.state, TaskState::Succeeded) {
                continue;
            }
            job.range_shuffles[shuffle] = RangeShuffleState::Reading;
            actions.push(JobAction::ReadRangeSplitPoints {
                job_id,
                shuffle,
                key: TaskStreamKey {
                    job_id,
                    stage: range.split_points,
                    partition: 0,
                    attempt: head.len(),
                    channel: 0,
                },
                schema: job.graph.stages()[range.split_points].plan.schema(),
            });
        }
        actions
    }

    /// Gives a range shuffle the number of partitions that the driver has read from its
    /// split points, or fails the job if the split points cannot be read.
    pub fn resolve_range_shuffle(
        &mut self,
        job_id: JobId,
        shuffle: usize,
        partitions: ExecutionResult<usize>,
    ) -> Vec<JobAction> {
        let Some(job) = self.jobs.get_mut(&job_id) else {
            // Range split points can arrive after the output was closed.
            return vec![];
        };
        if !matches!(job.state, JobState::Running { .. })
            || job.range_shuffles.get(shuffle) != Some(&RangeShuffleState::Reading)
        {
            return vec![];
        }
        let error = match partitions
            .and_then(|partitions| job.resolve_range_shuffle(shuffle, partitions))
        {
            Err(error) => error,
            Ok(changed) => {
                for s in changed {
                    let stage = &job.graph.stages()[s];
                    self.event_reporter.report(SystemEvent::StageResized {
                        session_id: self.options.session_id.clone(),
                        job_id: u64::from(job_id),
                        stage: s as u64,
                        partitions: stage.plan.output_partitioning().partition_count() as u64,
                        inputs: stage.inputs.iter().map(Into::into).collect(),
                        distribution: stage.distribution.to_string(),
                    });
                }
                debug!(
                    "job {job_id} job graph after range shuffle {shuffle}\n{}",
                    job.graph
                );
                return vec![];
            }
        };
        let mut actions = vec![];
        job.run_access_cleanups();
        if let JobState::Running { output, .. } = &job.state {
            actions.push(JobAction::FailJobOutput {
                handle: output.handle(),
                cause: CommonErrorCause::new::<PyErrExtractor>(&error),
            });
        }
        job.state = JobState::Failed;
        self.event_reporter.report(SystemEvent::JobUpdated {
            session_id: self.options.session_id.clone(),
            job_id: u64::from(job_id),
            status: job.state.status().to_string(),
            updated_at: Utc::now(),
        });
        actions
    }

    fn update_task_regions(job: &mut JobDescriptor, task_max_attempts: usize) {
        for (r, region) in job.topology.regions.iter().enumerate() {
            let failed = region.tasks.iter().any(|t| {
                let attempts = &job.stages[t.stage].tasks[t.partition].attempts;
                // A terminal cause can arrive after the attempt was canceled or replaced.
                if attempts.iter().any(|attempt| {
                    attempt
                        .cause
                        .as_ref()
                        .is_some_and(|cause| !cause.is_retryable())
                }) {
                    return true;
                }
                if let Some(attempt) = attempts.last()
                    && matches!(attempt.state, TaskState::Failed | TaskState::Canceled)
                    && attempts.len() >= task_max_attempts
                {
                    return true;
                }
                false
            });
            if failed {
                job.regions[r].state = TaskRegionState::Failed;
                continue;
            }
            let succeeded = region.tasks.iter().all(|t| {
                job.stages[t.stage].tasks[t.partition]
                    .attempts
                    .last()
                    .is_some_and(|x| matches!(x.state, TaskState::Succeeded))
            });
            if succeeded {
                job.regions[r].state = TaskRegionState::Succeeded;
            } else {
                job.regions[r].state = TaskRegionState::Running;
            }
        }
    }

    fn cascade_cancel_task_attempts(
        job_id: JobId,
        job: &mut JobDescriptor,
        event_reporter: &SystemEventReporter,
        session_id: &str,
    ) -> Vec<JobAction> {
        let mut actions = vec![];

        for region in &job.topology.regions {
            let failed = region.tasks.iter().any(|t| {
                let attempts = &job.stages[t.stage].tasks[t.partition].attempts;
                attempts.iter().any(|attempt| {
                    attempt
                        .cause
                        .as_ref()
                        .is_some_and(|cause| !cause.is_retryable())
                }) || attempts
                    .last()
                    .is_some_and(|attempt| matches!(attempt.state, TaskState::Failed))
            });

            if failed {
                // cancel all other tasks in this region
                for t in &region.tasks {
                    let task = &mut job.stages[t.stage].tasks[t.partition];
                    for (a, attempt) in task.attempts.iter_mut().enumerate() {
                        if !attempt.state.is_terminal() {
                            attempt.launch_timer.cancel();
                            attempt.state = TaskState::Canceled;
                            event_reporter.report(SystemEvent::TaskUpdated {
                                session_id: session_id.to_string(),
                                job_id: u64::from(job_id),
                                stage: t.stage as u64,
                                partition: t.partition as u64,
                                attempt: a as u64,
                                status: attempt.state.status().to_string(),
                                updated_at: Utc::now(),
                            });
                            actions.push(JobAction::CancelTask {
                                key: TaskKey {
                                    job_id,
                                    stage: t.stage,
                                    partition: t.partition,
                                    attempt: a,
                                },
                            });
                        }
                    }
                }
            }
        }

        actions
    }

    fn clean_up_job_by_stage(
        job_id: JobId,
        job: &mut JobDescriptor,
        event_reporter: &SystemEventReporter,
        session_id: &str,
    ) -> Vec<JobAction> {
        let mut actions = vec![];

        for (s, stage) in job.topology.stages.iter().enumerate() {
            if matches!(job.stages[s].state, StageState::Inactive) {
                continue;
            }
            let stage_regions_succeeded = |stage_idx: usize| {
                !job.waits_for_range_shuffle(stage_idx)
                    && (0..job.stages[stage_idx].tasks.len()).all(|p| {
                        job.topology
                            .task_regions
                            .get(&TaskTopology {
                                stage: stage_idx,
                                partition: p,
                            })
                            .and_then(|&r| job.regions.get(r))
                            .is_some_and(|region| {
                                matches!(region.state, TaskRegionState::Succeeded)
                            })
                    })
            };
            let all_consumers_succeeded = !stage.consumers.is_empty()
                && stage_regions_succeeded(s)
                && stage.consumers.iter().copied().all(stage_regions_succeeded);

            if all_consumers_succeeded {
                job.stages[s].state = StageState::Inactive;
                event_reporter.report(SystemEvent::StageUpdated {
                    session_id: session_id.to_string(),
                    job_id: u64::from(job_id),
                    stage: s as u64,
                    status: job.stages[s].state.status().to_string(),
                    updated_at: Utc::now(),
                });
                actions.push(JobAction::CleanUpJob {
                    job_id,
                    stage: Some(s),
                    context: job.context.clone(),
                    abort_cleanups: vec![],
                });
            }
        }

        actions
    }

    fn schedule_task_regions(
        job_id: JobId,
        job: &mut JobDescriptor,
        event_reporter: &SystemEventReporter,
        session_id: &str,
    ) -> Vec<JobAction> {
        let mut actions = vec![];

        for (r, region) in job.topology.regions.iter().enumerate() {
            if matches!(job.regions[r].state, TaskRegionState::Succeeded) {
                continue;
            }

            if !region
                .dependencies
                .iter()
                .all(|d| matches!(job.regions[*d].state, TaskRegionState::Succeeded))
            {
                // The region has dependencies that are not yet succeeded.
                continue;
            }

            if region
                .tasks
                .iter()
                .any(|t| job.waits_for_range_shuffle(t.stage))
            {
                // The partitions of the region come from split points that are not known yet.
                continue;
            }

            if region.tasks.iter().any(|t| {
                job.stages[t.stage].tasks[t.partition]
                    .attempts
                    .last()
                    .is_some_and(|x| !x.state.is_terminal())
            }) {
                // The latest task attempt is still active, so the region must have been
                // scheduled already.
                continue;
            }

            for t in &region.tasks {
                let attempts = &mut job.stages[t.stage].tasks[t.partition].attempts;
                attempts.push(TaskAttemptDescriptor {
                    state: TaskState::Created,
                    messages: vec![],
                    cause: None,
                    job_output_fetched: false,
                    sequence: None,
                    launch_timer: Default::default(),
                });
                event_reporter.report(SystemEvent::TaskCreated {
                    session_id: session_id.to_string(),
                    job_id: u64::from(job_id),
                    stage: t.stage as u64,
                    partition: t.partition as u64,
                    attempt: (attempts.len() - 1) as u64,
                    status: TaskState::Created.status().to_string(),
                    created_at: Utc::now(),
                });
            }

            actions.push(JobAction::ScheduleTaskRegion {
                region: Self::build_task_region(job_id, job, region),
            });
        }

        actions
    }

    fn build_task_region(
        job_id: JobId,
        job: &JobDescriptor,
        region: &TaskRegionTopology,
    ) -> TaskRegion {
        let stages = region
            .tasks
            .iter()
            .map(|t| t.stage)
            .collect::<IndexSet<_>>();
        let mut stage_partitions: IndexMap<StageGroupKey, IndexMap<usize, usize>> = IndexMap::new();
        for s in stages {
            let stage = &job.graph.stages()[s];
            let key = StageGroupKey {
                placement: stage.placement,
                group: stage.group.clone(),
            };
            let p = stage.plan.output_partitioning().partition_count();
            stage_partitions.entry(key).or_default().insert(s, p);
        }
        let mut stage_groups = stage_partitions
            .into_iter()
            .map(|(key, partitions)| (key, StageGroup::new(partitions)))
            .collect::<IndexMap<_, _>>();

        for t in &region.tasks {
            if let Some(attempt) = Self::get_latest_task_attempt(job, t.stage, t.partition) {
                let stage = &job.graph.stages()[t.stage];
                let output = match stage.mode {
                    OutputMode::Pipelined => TaskOutputKind::Local,
                    OutputMode::Blocking => match job.graph.shuffle_backend() {
                        ShuffleBackendKind::Storage { .. } => TaskOutputKind::Storage,
                        ShuffleBackendKind::Celeborn { .. } => TaskOutputKind::External,
                        ShuffleBackendKind::Flight { .. } => unreachable!(),
                    },
                };
                let key = StageGroupKey {
                    placement: stage.placement,
                    group: stage.group.clone(),
                };
                if let Some(group) = stage_groups.get_mut(&key) {
                    group.add_task(TaskSetEntry {
                        key: TaskKey {
                            job_id,
                            stage: t.stage,
                            partition: t.partition,
                            attempt,
                        },
                        output,
                    });
                }
            }
        }

        let mut tasks: Vec<(TaskPlacement, TaskSet)> = vec![];
        for (key, value) in stage_groups {
            // A region may contain only some stage partitions. Empty buckets need no task slots.
            for entries in value
                .buckets
                .into_iter()
                .filter(|entries| !entries.is_empty())
            {
                tasks.push((key.placement, TaskSet { entries }));
            }
        }

        TaskRegion { tasks }
    }

    fn extend_job_output(job_id: JobId, job: &mut JobDescriptor) -> Vec<JobAction> {
        if !matches!(job.state, JobState::Running { .. }) {
            return vec![];
        }
        let mut keys = vec![];
        for (s, stage) in job.graph.stages().iter().enumerate() {
            if !job.topology.stages[s].consumers.is_empty() {
                // The stage is not a final stage.
                continue;
            }
            let partitions = stage.plan.output_partitioning().partition_count();
            let channels = stage.distribution.channels();
            for (p, task) in job.stages[s].tasks[..partitions].iter_mut().enumerate() {
                let Some((attempt, head)) = task.attempts.split_last_mut() else {
                    continue;
                };
                if !matches!(attempt.state, TaskState::Running | TaskState::Succeeded)
                    || attempt.job_output_fetched
                {
                    continue;
                }
                attempt.job_output_fetched = true;
                for c in 0..channels {
                    keys.push(TaskStreamKey {
                        job_id,
                        stage: s,
                        partition: p,
                        attempt: head.len(),
                        channel: c,
                    });
                }
            }
        }

        // The output of a new attempt cannot replace the output that an earlier attempt
        // has already produced for the job. The job fails in this case, with the cause
        // of its task failures so far, as it is inferred for a job that fails.
        let retry_cause = if keys.iter().any(|key| key.attempt > 0) {
            Self::find_job_failure_cause(job)
        } else {
            None
        };
        let JobState::Running { output, .. } = &job.state else {
            return vec![];
        };
        let schema = job.graph.schema().clone();
        keys.into_iter()
            .map(|key| JobAction::ExtendJobOutput {
                handle: output.handle(),
                retry_cause: retry_cause.clone().filter(|_| key.attempt > 0),
                key,
                schema: schema.clone(),
            })
            .collect()
    }

    fn infer_job_failure_cause(job: &JobDescriptor) -> CommonErrorCause {
        Self::find_job_failure_cause(job).unwrap_or_else(|| {
            CommonErrorCause::new::<PyErrExtractor>(&ExecutionError::InternalError(
                "job failed for unknown reason".to_string(),
            ))
        })
    }

    /// Returns the cause of the task failures of the job, if any task attempt has
    /// failed with a known cause.
    fn find_job_failure_cause(job: &JobDescriptor) -> Option<CommonErrorCause> {
        let mut failed_causes: HashMap<(usize, usize), Vec<&CommonErrorCause>> = HashMap::new();
        let mut canceled_causes: HashMap<(usize, usize), Vec<&CommonErrorCause>> = HashMap::new();
        let mut aborted_causes: HashMap<(usize, usize), Vec<&CommonErrorCause>> = HashMap::new();
        let mut bare_aborted: HashMap<(usize, usize), Vec<&CommonErrorCause>> = HashMap::new();
        let mut primary_terminal = None;
        let mut aborted_terminal = None;
        for (s, stage) in job.stages.iter().enumerate() {
            for (t, task) in stage.tasks.iter().enumerate() {
                for attempt in task.attempts.iter() {
                    let Some(cause) = &attempt.cause else {
                        continue;
                    };
                    match cause {
                        CommonErrorCause::CommitStateUnknown(_) => {
                            return Some(cause.clone());
                        }
                        CommonErrorCause::StreamAborted(Some(inner))
                            if matches!(
                                inner.as_ref(),
                                CommonErrorCause::CommitStateUnknown(_)
                            ) =>
                        {
                            return Some((**inner).clone());
                        }
                        _ => {}
                    }
                    if !cause.is_retryable() {
                        if matches!(cause, CommonErrorCause::StreamAborted(_)) {
                            aborted_terminal.get_or_insert(cause);
                        } else {
                            primary_terminal.get_or_insert(cause);
                        }
                    }
                    match (attempt.state, cause) {
                        (
                            TaskState::Failed | TaskState::Canceled,
                            CommonErrorCause::StreamAborted(Some(_)),
                        ) => {
                            aborted_causes.entry((s, t)).or_default().push(cause);
                        }
                        (
                            TaskState::Failed | TaskState::Canceled,
                            CommonErrorCause::StreamAborted(None),
                        ) => {
                            bare_aborted.entry((s, t)).or_default().push(cause);
                        }
                        (TaskState::Failed, _) => {
                            failed_causes.entry((s, t)).or_default().push(cause);
                        }
                        (TaskState::Canceled, _) => {
                            canceled_causes.entry((s, t)).or_default().push(cause);
                        }
                        _ => {}
                    }
                }
            }
        }
        let unwrap_aborted = |cause: CommonErrorCause| match cause {
            CommonErrorCause::StreamAborted(Some(inner)) => *inner,
            other => other,
        };
        if let Some(cause) = primary_terminal.or(aborted_terminal) {
            return Some(unwrap_aborted(cause.clone()));
        }
        let most_frequent = |causes: &HashMap<(usize, usize), Vec<&CommonErrorCause>>| {
            causes
                .iter()
                .map(|(k, v)| (k, v.as_slice()))
                .min_by(|((s1, p1), v1), ((s2, p2), v2)| {
                    // Find the task that fails the most number of times,
                    // and if there is a tie, choose the one with the smallest
                    // stage and partition.
                    v2.len().cmp(&v1.len()).then(s1.cmp(s2)).then(p1.cmp(p2))
                })
                .and_then(|(_, causes)| causes.last().map(|cause| (*cause).clone()))
        };
        // Prefer direct `Failed` task causes first, then direct causes recorded on
        // cascade-canceled attempts, and finally secondary `StreamAborted` causes
        // (preferring aborts carrying a producer cause over bare aborts).
        most_frequent(&failed_causes)
            .or_else(|| most_frequent(&canceled_causes))
            .or_else(|| {
                most_frequent(&aborted_causes)
                    .or_else(|| most_frequent(&bare_aborted))
                    .map(unwrap_aborted)
            })
    }

    /// Determine the actions needed in the driver to clean up the job.
    /// The method cancels all the task attempts that are not in terminal states
    /// and removes all the job output streams.
    pub fn clean_up_job(&mut self, job_id: JobId, outcome: JobOutputOutcome) -> Vec<JobAction> {
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        // Output closure is the final owner of the job graph, even when an
        // error or cancellation precedes the last worker status update.
        let Some(mut job) = self.jobs.swap_remove(&job_id) else {
            return vec![];
        };
        job.run_access_cleanups();
        job.abort_cleanups
            .retain(|entry| outcome != JobOutputOutcome::Completed && entry.cleanup.mark_aborted());
        let mut actions = vec![];
        for (s, stage) in job.stages.iter().enumerate() {
            for (t, task) in stage.tasks.iter().enumerate() {
                for (a, attempt) in task.attempts.iter().enumerate() {
                    let key = TaskKey {
                        job_id,
                        stage: s,
                        partition: t,
                        attempt: a,
                    };
                    if !job.pending_writers.is_empty()
                        && let Some(writer) = job.pending_writers.get_mut(&key)
                    {
                        writer.sequence = attempt.sequence;
                    }
                    if !attempt.state.is_terminal() {
                        event_reporter.report(SystemEvent::TaskUpdated {
                            session_id: session_id.clone(),
                            job_id: u64::from(job_id),
                            stage: s as u64,
                            partition: t as u64,
                            attempt: a as u64,
                            status: TaskState::Canceled.status().to_string(),
                            updated_at: Utc::now(),
                        });
                        actions.push(JobAction::CancelTask { key });
                    }
                }
            }
        }
        for (s, stage) in job.stages.iter_mut().enumerate() {
            match stage.state {
                StageState::Active => {
                    stage.state = StageState::Inactive;
                    event_reporter.report(SystemEvent::StageUpdated {
                        session_id: session_id.clone(),
                        job_id: u64::from(job_id),
                        stage: s as u64,
                        status: stage.state.status().to_string(),
                        updated_at: Utc::now(),
                    });
                }
                StageState::Inactive => {}
            }
        }
        let abort_cleanups = job
            .abort_cleanups
            .iter()
            .map(|entry| entry.cleanup.clone())
            .collect();
        job.pending_writers.retain(|key, _| {
            job.abort_cleanups
                .iter()
                .any(|entry| entry.tracks_stage(key.stage))
        });
        if !job.pending_writers.is_empty() {
            let mut workers = HashMap::<WorkerId, WorkerWriteDrain>::new();
            for worker in job.pending_writers.values().filter_map(|w| w.worker_id) {
                workers.entry(worker).or_default().remaining += 1;
            }
            self.aborted_writes.insert(
                job_id,
                AbortedJobWrites {
                    workers,
                    cleanups: job.abort_cleanups,
                    pending: job.pending_writers,
                },
            );
        }
        actions.push(JobAction::CleanUpJob {
            job_id,
            stage: None,
            context: job.context.clone(),
            abort_cleanups,
        });
        job.state.finish_output(outcome);
        event_reporter.report(SystemEvent::JobUpdated {
            session_id,
            job_id: u64::from(job_id),
            status: job.state.status().to_string(),
            updated_at: Utc::now(),
        });
        actions
    }

    pub fn pending_writer_workers(&self, job_id: JobId) -> IndexSet<WorkerId> {
        self.aborted_writes
            .get(&job_id)
            .into_iter()
            .flat_map(|writes| writes.workers.keys().copied())
            .collect()
    }

    pub fn has_pending_writes(&self, worker_id: WorkerId) -> bool {
        self.aborted_writes
            .values()
            .any(|writes| writes.workers.contains_key(&worker_id))
    }

    pub fn worker_write_expiry(
        &mut self,
        job_id: JobId,
        worker_id: WorkerId,
    ) -> Option<&mut ActorTimer> {
        let writes = self.aborted_writes.get_mut(&job_id)?;
        Some(&mut writes.workers.get_mut(&worker_id)?.expiry)
    }

    /// Each attempt reports one terminal status after its execution has exited.
    /// Consuming it also suppresses retries, even before the initial sweep starts.
    /// Return the worker when its last writer for this job has exited.
    pub fn late_abort_cleanups(
        &mut self,
        key: &TaskKey,
        sequence: Option<u64>,
    ) -> (Option<WorkerId>, Vec<AbortedWriteCleanup>) {
        let Some(writes) = self.aborted_writes.get_mut(&key.job_id) else {
            return (None, vec![]);
        };
        let Some(writer) = writes.pending.get(key) else {
            return (None, vec![]);
        };
        if writer.worker_id.is_some() != sequence.is_some()
            || sequence
                .zip(writer.sequence)
                .is_some_and(|(seq, last)| seq <= last)
        {
            return (None, vec![]);
        }
        let mut finished = None;
        if let Some(id) = writer.worker_id
            && let Some(worker) = writes.workers.get_mut(&id)
        {
            worker.remaining -= 1;
            if worker.remaining == 0 {
                writes.workers.remove(&id);
                finished = Some(id);
            }
        }
        writes.pending.remove(key);
        (
            finished,
            self.writer_stage_cleanups(key.job_id, &[key.stage]),
        )
    }

    pub fn worker_write_cleanups(
        &mut self,
        job_id: JobId,
        worker_id: WorkerId,
        retire: bool,
    ) -> Vec<AbortedWriteCleanup> {
        let Some(writes) = self.aborted_writes.get_mut(&job_id) else {
            return vec![];
        };
        if retire {
            writes.workers.remove(&worker_id);
        }
        let mut stages = Vec::new();
        writes.pending.retain(|key, writer| {
            if writer.worker_id == Some(worker_id) {
                stages.push(key.stage);
                !retire
            } else {
                true
            }
        });
        self.writer_stage_cleanups(job_id, &stages)
    }

    fn writer_stage_cleanups(
        &mut self,
        job_id: JobId,
        stages: &[usize],
    ) -> Vec<AbortedWriteCleanup> {
        let Some(writes) = self.aborted_writes.get(&job_id) else {
            return vec![];
        };
        let cleanups = writes
            .cleanups
            .iter()
            .filter(|entry| {
                stages.iter().any(|&stage| entry.tracks_stage(stage))
                    && entry.cleanup.needs_late_sweep()
            })
            .map(|entry| entry.cleanup.clone())
            .collect();
        // The initial or final sweep now owns the handles for the rest of its lifetime.
        if writes.pending.is_empty() {
            self.aborted_writes.remove(&job_id);
        }
        cleanups
    }

    /// Returns the retry region containing a task partition.
    pub fn task_region(&self, key: &TaskKey) -> Option<usize> {
        let job = self.jobs.get(&key.job_id)?;
        job.topology
            .task_regions
            .get(&super::topology::TaskTopology {
                stage: key.stage,
                partition: key.partition,
            })
            .copied()
    }

    /// Builds the stage definition against the current assignment snapshot.
    pub fn get_task_definition(
        &self,
        key: &TaskKey,
        assignments: &dyn TaskAssignmentGetter,
    ) -> ExecutionResult<(TaskDefinition, Arc<TaskContext>, Arc<JobSession>)> {
        let Some(job) = self.jobs.get(&key.job_id) else {
            return Err(ExecutionError::InvalidArgument(format!(
                "job {} not found",
                key.job_id
            )));
        };
        let Some(stage) = job.graph.stages().get(key.stage) else {
            return Err(ExecutionError::InvalidArgument(format!(
                "stage {} not found in job {}",
                key.stage, key.job_id
            )));
        };

        let plan = encode_remote_physical_plan(self.codec.as_ref(), stage.plan.clone())?;
        let inputs = stage
            .inputs
            .iter()
            .map(|input| TaskInputBuilder::try_new(job, key, input, assignments)?.build())
            .collect::<ExecutionResult<Vec<_>>>()?;
        let output = TaskOutputBuilder::new(
            job,
            key,
            stage,
            self.codec.as_ref(),
            self.options.task_max_attempts,
        )
        .build()?;
        let definition = TaskDefinition {
            plan: Arc::from(plan),
            inputs,
            output,
        };
        Ok((definition, job.context.clone(), job.session.clone()))
    }

    pub fn stop(&mut self) {
        // Run table access cleanups before signaling shutdown so paused consumers
        // observe cleanups completed before receiving cancellation.
        for job in self.jobs.values_mut() {
            job.run_access_cleanups();
        }
        // Release remote task streams even when their consumer has stopped reading.
        self.shutdown.cancel();
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        for (job_id, job) in self.jobs.iter_mut() {
            let job_id = u64::from(*job_id);
            if matches!(job.state, JobState::Running { .. } | JobState::Draining) {
                for entry in &job.abort_cleanups {
                    if entry.cleanup.mark_aborted() {
                        entry.cleanup.schedule();
                    }
                }
                job.state = JobState::Canceled;
                event_reporter.report(SystemEvent::JobUpdated {
                    session_id: session_id.to_string(),
                    job_id,
                    status: job.state.status().to_string(),
                    updated_at: Utc::now(),
                });
            }
            for (s, stage) in job.stages.iter_mut().enumerate() {
                if matches!(stage.state, StageState::Active) {
                    stage.state = StageState::Inactive;
                    event_reporter.report(SystemEvent::StageUpdated {
                        session_id: session_id.to_string(),
                        job_id,
                        stage: s as u64,
                        status: stage.state.status().to_string(),
                        updated_at: Utc::now(),
                    });
                }
                for (partition, task) in stage.tasks.iter_mut().enumerate() {
                    for (a, attempt) in task.attempts.iter_mut().enumerate() {
                        if !attempt.state.is_terminal() {
                            attempt.launch_timer.cancel();
                            attempt.state = TaskState::Canceled;
                            event_reporter.report(SystemEvent::TaskUpdated {
                                session_id: session_id.to_string(),
                                job_id,
                                stage: s as u64,
                                partition: partition as u64,
                                attempt: a as u64,
                                status: attempt.state.status().to_string(),
                                updated_at: Utc::now(),
                            });
                        }
                    }
                }
            }
        }
    }

    fn get_latest_task_attempt(
        job: &JobDescriptor,
        stage: usize,
        partition: usize,
    ) -> Option<usize> {
        job.stages
            .get(stage)
            .and_then(|stage| stage.tasks.get(partition))
            .and_then(|task| task.attempts.split_last().map(|(_, head)| head.len()))
    }
}

struct TaskInputBuilder<'a> {
    job: &'a JobDescriptor,
    key: &'a TaskKey,
    input: &'a StageInput,
    producer: &'a Stage,
    consumer: &'a Stage,
    assignments: &'a dyn TaskAssignmentGetter,
}

impl<'a> TaskInputBuilder<'a> {
    fn try_new(
        job: &'a JobDescriptor,
        key: &'a TaskKey,
        input: &'a StageInput,
        assignments: &'a dyn TaskAssignmentGetter,
    ) -> ExecutionResult<Self> {
        let producer = job.graph.stages().get(input.stage).ok_or_else(|| {
            ExecutionError::InvalidArgument(format!(
                "job {} input stage {} not found",
                key.job_id, input.stage
            ))
        })?;
        let consumer = job.graph.stages().get(key.stage).ok_or_else(|| {
            ExecutionError::InvalidArgument(format!(
                "stage {} not found in job {}",
                key.stage, key.job_id
            ))
        })?;
        Ok(Self {
            job,
            key,
            input,
            producer,
            consumer,
            assignments,
        })
    }

    fn build(&self) -> ExecutionResult<TaskInput> {
        let locator = match self.producer.mode {
            OutputMode::Pipelined => match self.producer.placement {
                TaskPlacement::Driver => self.build_driver_locator()?,
                TaskPlacement::Worker => self.build_worker_locator()?,
            },
            OutputMode::Blocking => match self.job.graph.shuffle_backend() {
                ShuffleBackendKind::Storage { .. } => self.build_storage_locator()?,
                ShuffleBackendKind::Celeborn { .. } => self.build_shuffle_service_locator()?,
                ShuffleBackendKind::Flight { .. } => self.build_storage_locator()?,
            },
        };
        Ok(TaskInput {
            stage: self.input.stage,
            locator: Arc::new(locator),
            replicated: matches!(self.input.mode, InputMode::Merge | InputMode::Broadcast),
        })
    }

    fn build_driver_locator(&self) -> ExecutionResult<TaskInputLocator> {
        let keys = self.build_task_input_keys()?;
        keys.iter()
            .flatten()
            .try_for_each(|key| match self.assignment(key) {
                Some(TaskAssignment::Driver) => Ok(()),
                _ => Err(ExecutionError::InternalError(format!(
                    "job {} input stage {} partition {} attempt {} is not assigned to driver",
                    self.key.job_id, self.input.stage, key.partition, key.attempt
                ))),
            })?;
        Ok(TaskInputLocator::Driver { keys })
    }

    fn build_worker_locator(&self) -> ExecutionResult<TaskInputLocator> {
        let keys = self
            .build_task_input_keys()?
            .into_iter()
            .map(|keys| {
                keys.into_iter()
                    .map(|key| {
                        let Some(TaskAssignment::Worker { worker_id, slot: _ }) =
                            self.assignment(&key)
                        else {
                            return Err(ExecutionError::InternalError(format!(
                                "job {} input stage {} partition {} attempt {} is not assigned to worker",
                                self.key.job_id,
                                self.input.stage,
                                key.partition,
                                key.attempt
                            )));
                        };
                        Ok((*worker_id, key))
                    })
                    .collect::<ExecutionResult<Vec<_>>>()
            })
            .collect::<ExecutionResult<Vec<Vec<_>>>>()?;
        Ok(TaskInputLocator::Worker { keys })
    }

    fn build_storage_locator(&self) -> ExecutionResult<TaskInputLocator> {
        Ok(TaskInputLocator::Storage {
            keys: self.build_task_input_keys()?,
        })
    }

    fn build_shuffle_service_locator(&self) -> ExecutionResult<TaskInputLocator> {
        let input_channels = self.producer.distribution.channels();
        let output_partitions = self.consumer.plan.output_partitioning().partition_count();
        let channels = match self.input.mode {
            InputMode::Shuffle => (0..output_partitions)
                .map(|partition| vec![partition])
                .collect(),
            InputMode::Broadcast => {
                let channels = (0..input_channels).collect::<Vec<_>>();
                vec![channels; output_partitions]
            }
            mode => {
                return Err(ExecutionError::InvalidArgument(format!(
                    "Celeborn shuffle service does not support {mode} input"
                )));
            }
        };
        Ok(TaskInputLocator::ShuffleService { channels })
    }

    fn assignment(&self, key: &TaskInputKey) -> Option<&TaskAssignment> {
        self.assignments.get(&TaskKey {
            job_id: self.key.job_id,
            stage: self.input.stage,
            partition: key.partition,
            attempt: key.attempt,
        })
    }

    fn build_task_input_keys(&self) -> ExecutionResult<Vec<Vec<TaskInputKey>>> {
        let input_partitions = self.producer.plan.output_partitioning().partition_count();
        let input_channels = self.producer.distribution.channels();

        match self.input.mode {
            InputMode::Forward | InputMode::Merge => {
                let mut groups = Vec::with_capacity(input_partitions);
                for partition in 0..input_partitions {
                    // Forward regions are assigned independently. Preserve input-local indices,
                    // but do not resolve producers for consumer partitions outside this snapshot.
                    if matches!(self.input.mode, InputMode::Forward)
                        && input_partitions
                            == self.consumer.plan.output_partitioning().partition_count()
                        && !JobScheduler::get_latest_task_attempt(
                            self.job,
                            self.key.stage,
                            partition,
                        )
                        .is_some_and(|attempt| {
                            self.assignments
                                .get(&TaskKey {
                                    job_id: self.key.job_id,
                                    stage: self.key.stage,
                                    partition,
                                    attempt,
                                })
                                .is_some()
                        })
                    {
                        groups.push(vec![]);
                        continue;
                    }
                    let attempt = self.latest_attempt(partition)?;
                    let mut group = Vec::with_capacity(input_channels);
                    for channel in 0..input_channels {
                        group.push(TaskInputKey {
                            partition,
                            attempt,
                            channel,
                        });
                    }
                    groups.push(group);
                }
                Ok(groups)
            }
            // Enumerate channels in the outer loop and partitions in the inner loop.
            // This is the whole point of shuffle!
            InputMode::Shuffle => {
                let mut groups = Vec::with_capacity(input_channels);
                for channel in 0..input_channels {
                    let mut group = Vec::with_capacity(input_partitions);
                    for partition in 0..input_partitions {
                        group.push(TaskInputKey {
                            partition,
                            attempt: self.latest_attempt(partition)?,
                            channel,
                        });
                    }
                    groups.push(group);
                }
                Ok(groups)
            }
            InputMode::Broadcast => {
                let mut keys = Vec::with_capacity(input_partitions * input_channels);
                for partition in 0..input_partitions {
                    let attempt = self.latest_attempt(partition)?;
                    for channel in 0..input_channels {
                        keys.push(TaskInputKey {
                            partition,
                            attempt,
                            channel,
                        });
                    }
                }
                Ok(vec![keys])
            }
            InputMode::Rescale {
                partitions: output_partitions,
            } => {
                // Keep rescale input expansion aligned with CoalesceExec's contiguous partition
                // grouping. A parent such as UnionExec can change the containing stage's
                // partition count, so use the target count recorded on this input edge.
                let mut groups = Vec::with_capacity(output_partitions);
                for output_partition in 0..output_partitions {
                    let start = output_partition * input_partitions / output_partitions;
                    let end = (output_partition + 1) * input_partitions / output_partitions;
                    let mut group =
                        Vec::with_capacity((end.saturating_sub(start)) * input_channels);
                    for partition in start..end {
                        let attempt = self.latest_attempt(partition)?;
                        for channel in 0..input_channels {
                            group.push(TaskInputKey {
                                partition,
                                attempt,
                                channel,
                            });
                        }
                    }
                    groups.push(group);
                }
                Ok(groups)
            }
        }
    }

    fn latest_attempt(&self, partition: usize) -> ExecutionResult<usize> {
        if let Some(attempt) =
            JobScheduler::get_latest_task_attempt(self.job, self.input.stage, partition)
        {
            Ok(attempt)
        } else {
            Err(ExecutionError::InvalidArgument(format!(
                "no latest task attempt found for job {} stage {} partition {}",
                self.key.job_id, self.input.stage, partition
            )))
        }
    }
}

struct TaskOutputBuilder<'a> {
    job: &'a JobDescriptor,
    key: &'a TaskKey,
    stage: &'a Stage,
    codec: &'a dyn PhysicalExtensionCodec,
    task_max_attempts: usize,
}

impl<'a> TaskOutputBuilder<'a> {
    fn new(
        job: &'a JobDescriptor,
        key: &'a TaskKey,
        stage: &'a Stage,
        codec: &'a dyn PhysicalExtensionCodec,
        task_max_attempts: usize,
    ) -> Self {
        Self {
            job,
            key,
            stage,
            codec,
            task_max_attempts,
        }
    }

    fn build(&self) -> ExecutionResult<TaskOutput> {
        let distribution = match &self.stage.distribution {
            OutputDistribution::Hash { keys, channels } => {
                let keys = keys
                    .iter()
                    .map(|expr| {
                        let expr = encode_remote_physical_expr(self.codec, expr)?;
                        Ok(Arc::from(expr))
                    })
                    .collect::<ExecutionResult<Vec<Arc<[u8]>>>>()?;
                TaskOutputDistribution::Hash {
                    keys,
                    channels: *channels,
                }
            }
            OutputDistribution::Range {
                partitioning,
                channels,
            } => {
                let channels = *channels;
                let partitioning = encode_remote_partitioning(
                    self.codec,
                    &Partitioning::Range(partitioning.clone()),
                )?;
                TaskOutputDistribution::Range {
                    partitioning: Arc::from(partitioning),
                    channels,
                }
            }
            OutputDistribution::RoundRobinBatch { channels } => {
                TaskOutputDistribution::RoundRobinBatch {
                    channels: *channels,
                }
            }
            OutputDistribution::RoundRobinRow { channels } => {
                TaskOutputDistribution::RoundRobinRow {
                    channels: *channels,
                }
            }
            OutputDistribution::Channel { channels } => TaskOutputDistribution::Channel {
                channels: *channels,
            },
        };
        let locator = match self.stage.mode {
            OutputMode::Pipelined => TaskOutputLocator::Pipelined {
                replicas: self
                    .job
                    .graph
                    .replicas_with_max_attempts(self.key.stage, self.task_max_attempts)?,
                bounded: self.job.graph.bounded_output(self.key.stage),
            },
            OutputMode::Blocking => TaskOutputLocator::Blocking,
        };
        Ok(TaskOutput {
            distribution,
            locator,
        })
    }
}

#[derive(PartialEq, Eq, Hash)]
struct StageGroupKey {
    placement: TaskPlacement,
    group: String,
}

struct StageGroup {
    partition_offsets: HashMap<usize, usize>,
    buckets: Vec<Vec<TaskSetEntry>>,
}

impl StageGroup {
    fn new(stage_partitions: IndexMap<usize, usize>) -> Self {
        let count = stage_partitions.values().copied().max().unwrap_or(0);
        let mut partition_offsets = HashMap::new();
        let mut offset = 0;
        for (stage, partitions) in stage_partitions {
            if partitions > 0 {
                partition_offsets.insert(stage, offset);
                offset = (offset + partitions) % count;
            }
        }
        Self {
            partition_offsets,
            buckets: vec![vec![]; count],
        }
    }

    fn add_task(&mut self, entry: TaskSetEntry) {
        // Place each stage consecutively, continuing from the preceding stage's offset.
        // Full regions have bucket sizes differing by at most one, with no two partitions
        // of a stage sharing a bucket. For partition-sliced forward regions, all stages
        // have the same partition count, so offsets are zero and matching partitions
        // continue to share a bucket.
        let bucket =
            (self.partition_offsets[&entry.key.stage] + entry.key.partition) % self.buckets.len();
        self.buckets[bucket].push(entry);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::HashSet;

    use super::StageGroup;
    use crate::id::{JobId, TaskKey};
    use crate::task::scheduling::{TaskOutputKind, TaskSetEntry};

    /// Returns the event reporter for a scheduler. Telemetry can only be initialized
    /// once in a process, so the tests that need a scheduler share the initialization.
    pub(crate) fn event_reporter(
        config: &sail_common::config::AppConfig,
    ) -> Result<sail_telemetry::events::SystemEventReporter, Box<dyn std::error::Error>> {
        use std::sync::OnceLock;

        use sail_telemetry::telemetry::{global_system_event_reporter, init_telemetry};
        use sail_telemetry::{ResourceKind, ResourceOptions};

        static INITIALIZED: OnceLock<Result<(), String>> = OnceLock::new();
        INITIALIZED
            .get_or_init(|| {
                init_telemetry(
                    &config.telemetry,
                    &config.catalog.system,
                    ResourceOptions {
                        kind: ResourceKind::Server,
                    },
                )
                .map_err(|error| error.to_string())
            })
            .clone()?;
        Ok(global_system_event_reporter().ok_or("missing event reporter")?)
    }

    pub(crate) type TestDriverArgs = (
        crate::driver::DriverOptions,
        crate::driver::DriverComponents,
        std::sync::Arc<std::sync::OnceLock<std::sync::Arc<sail_object_store::VendedObjectStores>>>,
    );

    pub(crate) fn test_driver_args(
        session_id: &str,
    ) -> Result<TestDriverArgs, Box<dyn std::error::Error>> {
        test_driver_args_with_config(session_id, |_| {})
    }

    pub(crate) fn test_driver_args_with_config(
        session_id: &str,
        configure: impl FnOnce(&mut sail_common::config::AppConfig),
    ) -> Result<TestDriverArgs, Box<dyn std::error::Error>> {
        use datafusion::prelude::SessionContext;
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;

        use crate::driver::{DriverComponents, DriverOptions};
        use crate::id::DriverId;
        use crate::worker_manager::LocalWorkerManager;

        let mut config = AppConfig::load()?;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.disable();
        configure(&mut config);
        let reporter = event_reporter(&config)?;
        let runtime = RuntimeHandle::current();
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            session_id.into(),
            DriverId::from(1),
            0,
        )?;
        let components = DriverComponents {
            worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
            event_reporter: reporter,
        };
        Ok((
            options,
            components,
            std::sync::Arc::new(std::sync::OnceLock::new()),
        ))
    }

    #[tokio::test]
    async fn output_cleanup_releases_job_state_once() -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use sail_common::actor::{ActorContext, ActorSystem};

        use super::JobScheduler;
        use crate::driver::DriverActor;
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::output::JobOutputOutcome;

        let args = test_driver_args("job-release")?;
        let mut scheduler = JobScheduler::new(
            JobSchedulerOptions::from(&args.0),
            args.1.event_reporter.clone(),
        );
        let mut system = ActorSystem::new();
        let mut ctx = ActorContext::new(&system.spawn::<DriverActor>(args));
        for outcome in [
            JobOutputOutcome::Completed,
            JobOutputOutcome::Canceled,
            JobOutputOutcome::Failed,
        ] {
            let plan =
                MemorySourceConfig::try_new_exec(&[vec![]], Arc::new(Schema::empty()), None)?;
            let (id, _output) =
                scheduler.accept_job(&mut ctx, plan, Arc::new(TaskContext::default()), vec![])?;
            let job = &scheduler.jobs[&id];
            let plan = Arc::downgrade(&job.graph.stages()[0].plan);
            let context = Arc::downgrade(&job.context);
            scheduler.refresh_job(id);
            drop(scheduler.clean_up_job(id, outcome));
            assert!(scheduler.jobs.is_empty());
            assert!(scheduler.aborted_writes.is_empty());
            assert!(plan.upgrade().is_none());
            assert!(context.upgrade().is_none());
            assert!(scheduler.clean_up_job(id, outcome).is_empty());
            assert!(scheduler.refresh_job(id).is_empty());
            assert!(
                scheduler
                    .running_job_task_state(&TaskKey {
                        job_id: id,
                        stage: 0,
                        partition: 0,
                        attempt: 0
                    })
                    .is_none()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn late_unknown_commit_cancels_queued_retry() -> Result<(), Box<dyn std::error::Error>> {
        late_terminal_commit_cancels_queued_retry(
            sail_common_datafusion::error::CommonErrorCause::CommitStateUnknown(
                "response lost".into(),
            ),
        )
        .await
    }

    #[tokio::test]
    async fn late_replanning_commit_cancels_queued_retry() -> Result<(), Box<dyn std::error::Error>>
    {
        late_terminal_commit_cancels_queued_retry(
            sail_common_datafusion::error::CommonErrorCause::CommitRequiresReplanning(
                "stale output".into(),
            ),
        )
        .await
    }

    async fn late_terminal_commit_cancels_queued_retry(
        cause: sail_common_datafusion::error::CommonErrorCause,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::prelude::SessionContext;
        use sail_common::actor::{ActorContext, ActorSystem};
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::error::CommonErrorCause;
        use sail_iceberg::SnapshotUpdateKind;
        use sail_iceberg::physical_plan::IcebergCommitExec;
        use url::Url;

        use super::{JobAction, JobScheduler, JobState, TaskState};
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::task_assigner::{TaskAssigner, TaskAssignerOptions};
        use crate::driver::{DriverActor, DriverComponents, DriverOptions};
        use crate::id::{DriverId, WorkerId};
        use crate::worker_manager::LocalWorkerManager;

        let mut config = AppConfig::load()?;
        assert!(config.cluster.task_max_attempts > 1);
        config.cluster.worker_task_slots = 1;
        config.cluster.worker_max_count = 1;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.disable();
        let reporter = event_reporter(&config)?;
        let runtime = RuntimeHandle::current();
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "late-unknown-commit".into(),
            DriverId::from(1),
            0,
        )?;
        let mut scheduler =
            JobScheduler::new(JobSchedulerOptions::from(&options), reporter.clone());
        let mut assigner = TaskAssigner::new(TaskAssignerOptions::from(&options));
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((
            options,
            DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
                event_reporter: reporter,
            },
            std::sync::Arc::new(std::sync::OnceLock::new()),
        ));
        let mut ctx = ActorContext::new(&driver);
        let input = Arc::new(CoalescePartitionsExec::new(
            MemorySourceConfig::try_new_exec(&[vec![]], Arc::new(Schema::empty()), None)?,
        ));
        let plan = Arc::new(IcebergCommitExec::new(
            input,
            Url::parse("memory://bucket/late-unknown-commit")?,
            None,
            SnapshotUpdateKind::FastAppend,
        ));
        let (job_id, _output) =
            scheduler.accept_job(&mut ctx, plan, Arc::new(TaskContext::default()), Vec::new())?;
        scheduler.refresh_job(job_id);
        let original = TaskKey {
            job_id,
            stage: 1,
            partition: 0,
            attempt: 0,
        };
        scheduler.update_task(&original, TaskState::Running, None, None);
        // Losing the upstream writer worker cancels the driver commit in the same region.
        let writer_task = TaskKey {
            stage: 0,
            ..original.clone()
        };
        assert_eq!(
            scheduler.task_region(&original),
            scheduler.task_region(&writer_task)
        );
        scheduler.update_task(
            &writer_task,
            TaskState::Failed,
            None,
            Some(CommonErrorCause::Execution(
                "worker heartbeat timeout".into(),
            )),
        );
        for action in scheduler.refresh_job(job_id) {
            if let JobAction::ScheduleTaskRegion { region } = action {
                assigner.enqueue_tasks(&region)?;
            }
        }
        assert!(matches!(
            scheduler.running_job_task_state(&original),
            Some(TaskState::Canceled)
        ));
        assert!(assigner.assign_tasks().is_empty());
        let replacement = TaskKey {
            attempt: 1,
            ..original.clone()
        };
        assert!(matches!(
            scheduler.running_job_task_state(&replacement),
            Some(TaskState::Created)
        ));

        scheduler.update_task(&original, TaskState::Failed, None, Some(cause.clone()));
        let actions = scheduler.refresh_job(job_id);
        assert!(matches!(scheduler.jobs[&job_id].state, JobState::Failed));
        assert!(actions.iter().any(|action| matches!(
            action,
            JobAction::FailJobOutput {
                cause: reported,
                ..
            } if std::mem::discriminant(reported) == std::mem::discriminant(&cause)
        )));
        for action in &actions {
            if let JobAction::CancelTask { key } = action {
                assigner.exclude_task(key);
            }
        }
        // A worker can register before the driver processes asynchronous output cleanup.
        assigner.activate_worker(WorkerId::from(1));
        let assignments = assigner.assign_tasks();
        assert!(
            actions.iter().any(
                |action| matches!(action, JobAction::CancelTask { key } if key == &replacement)
            ) && assignments.is_empty(),
            "late terminal commit must cancel its queued retry; actions: {actions:?}; assignments: {assignments:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn job_output_of_retried_task_carries_failure_cause()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::prelude::SessionContext;
        use sail_common::actor::{ActorContext, ActorSystem};
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_common_datafusion::error::CommonErrorCause;

        use super::{JobAction, JobScheduler, TaskState};
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::{DriverActor, DriverComponents, DriverOptions};
        use crate::id::DriverId;
        use crate::worker_manager::LocalWorkerManager;

        let mut config = AppConfig::load()?;
        config.cluster.task_max_attempts = 4;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.disable();
        let reporter = event_reporter(&config)?;
        let runtime = RuntimeHandle::current();
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "job-output-retry-cause".into(),
            DriverId::from(1),
            0,
        )?;
        let mut scheduler =
            JobScheduler::new(JobSchedulerOptions::from(&options), reporter.clone());
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((
            options,
            DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
                event_reporter: reporter,
            },
            std::sync::Arc::new(std::sync::OnceLock::new()),
        ));
        let mut ctx = ActorContext::new(&driver);

        // Stage 0 is read by stage 1 through a shuffle, so all tasks are in one region.
        // Stage 1 produces the job output.
        let input =
            MemorySourceConfig::try_new_exec(&vec![vec![]; 2], Arc::new(Schema::empty()), None)?;
        let plan = Arc::new(RepartitionExec::try_new(
            input,
            Partitioning::RoundRobinBatch(2),
        )?);
        let (job_id, _output) =
            scheduler.accept_job(&mut ctx, plan, Arc::new(TaskContext::default()), Vec::new())?;
        scheduler.refresh_job(job_id);
        let key = |stage, partition, attempt| TaskKey {
            job_id,
            stage,
            partition,
            attempt,
        };
        // The attempt and the retry cause of each stream that is added to the job output.
        let job_output = |actions: Vec<JobAction>| {
            actions
                .into_iter()
                .filter_map(|action| match action {
                    JobAction::ExtendJobOutput {
                        key, retry_cause, ..
                    } => Some((key.stage, key.attempt, retry_cause)),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };

        // The first attempts are not retries.
        for stage in 0..2 {
            for partition in 0..2 {
                scheduler.update_task(&key(stage, partition, 0), TaskState::Running, None, None);
            }
        }
        let output = job_output(scheduler.refresh_job(job_id));
        assert_eq!(output.len(), 2);
        assert!(
            output
                .iter()
                .all(|(stage, attempt, cause)| *stage == 1 && *attempt == 0 && cause.is_none())
        );

        // A task that does not produce job output fails, and all tasks of the region get
        // new attempts. The output of the new attempts carries the cause of the failure.
        scheduler.update_task(
            &key(0, 1, 0),
            TaskState::Failed,
            None,
            Some(CommonErrorCause::Execution("forced task failure".into())),
        );
        assert!(job_output(scheduler.refresh_job(job_id)).is_empty());
        for stage in 0..2 {
            for partition in 0..2 {
                scheduler.update_task(&key(stage, partition, 1), TaskState::Running, None, None);
            }
        }
        let output = job_output(scheduler.refresh_job(job_id));
        assert_eq!(output.len(), 2);
        assert!(output.iter().all(|(stage, attempt, cause)| {
            *stage == 1
                && *attempt == 1
                && matches!(
                    cause,
                    Some(CommonErrorCause::Execution(message)) if message == "forced task failure"
                )
        }));
        Ok(())
    }

    #[tokio::test]
    async fn stages_after_range_split_points_run_with_their_partitions()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::compute::SortOptions;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::PhysicalSortExpr;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::prelude::SessionContext;
        use sail_common::actor::{ActorContext, ActorSystem};
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_physical_plan::range_repartition::{RangeRepartitionExec, RangeSample};
        use sail_physical_plan::range_sample::RangePartitionSampleExec;

        use super::{JobAction, JobScheduler, JobState, TaskState};
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::{DriverActor, DriverComponents, DriverOptions};
        use crate::id::DriverId;
        use crate::worker_manager::LocalWorkerManager;

        let mut config = AppConfig::load()?;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.disable();
        let reporter = event_reporter(&config)?;
        let runtime = RuntimeHandle::current();
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "range-shuffle-partitions".into(),
            DriverId::from(1),
            0,
        )?;
        let mut scheduler =
            JobScheduler::new(JobSchedulerOptions::from(&options), reporter.clone());
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((
            options,
            DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
                event_reporter: reporter,
            },
            std::sync::Arc::new(std::sync::OnceLock::new()),
        ));
        let mut ctx = ActorContext::new(&driver);

        // A range repartitioning into 8 partitions of an input with 2 partitions.
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let input = || {
            MemorySourceConfig::try_new_exec(&vec![vec![]; 2], Arc::clone(&schema), None)
                .map(|x| x as Arc<dyn ExecutionPlan>)
        };
        let sample = Arc::new(RangeSample::try_new(
            Arc::new(RangePartitionSampleExec::try_new(input()?, 10)?),
            80.0,
            vec![SortOptions::default()],
            8,
        )?);
        let ordering = [PhysicalSortExpr::new_default(col("k", &schema)?)].into();
        let plan = Arc::new(RangeRepartitionExec::try_new(input()?, sample, ordering)?);
        let (job_id, _output) =
            scheduler.accept_job(&mut ctx, plan, Arc::new(TaskContext::default()), Vec::new())?;
        let (split_points, writer) = {
            let graph = &scheduler.jobs[&job_id].graph;
            (
                graph.range_shuffles()[0].split_points,
                graph.range_shuffles()[0].writer,
            )
        };
        let last = scheduler.jobs[&job_id].graph.stages().len() - 1;

        let scheduled = |actions: &[JobAction]| {
            actions
                .iter()
                .flat_map(|action| match action {
                    JobAction::ScheduleTaskRegion { region } => region
                        .tasks
                        .iter()
                        .flat_map(|(_, set)| set.tasks().cloned())
                        .collect(),
                    _ => vec![],
                })
                .collect::<Vec<_>>()
        };
        // Only the stages before the split points run, until the driver has read them.
        let mut actions = scheduler.refresh_job(job_id);
        let mut read = None;
        for _ in 0..10 {
            let tasks = scheduled(&actions);
            assert!(tasks.iter().all(|t| t.stage != writer && t.stage != last));
            for task in tasks {
                scheduler.update_task(&task, TaskState::Succeeded, None, None);
            }
            actions = scheduler.refresh_job(job_id);
            read = actions.iter().find_map(|action| match action {
                JobAction::ReadRangeSplitPoints { shuffle, key, .. } => Some((*shuffle, key.stage)),
                _ => None,
            });
            if read.is_some() {
                break;
            }
        }
        assert_eq!(read, Some((0, split_points)));
        assert!(scheduled(&actions).is_empty());
        assert!(scheduled(&scheduler.refresh_job(job_id)).is_empty());

        // The split points give 2 partitions, so the stages after them have 2 tasks.
        assert!(scheduler.resolve_range_shuffle(job_id, 0, Ok(2)).is_empty());
        let tasks = scheduled(&scheduler.refresh_job(job_id));
        let mut last_partitions = tasks
            .iter()
            .filter(|t| t.stage == last)
            .map(|t| t.partition)
            .collect::<Vec<_>>();
        last_partitions.sort();
        assert_eq!(last_partitions, vec![0, 1]);
        assert!(tasks.iter().any(|t| t.stage == writer));

        // A range repartitioning of a range repartitioning, whose sample reads a copy of
        // the inner one, runs to the end: every stage runs once its split points are read.
        let range = |input: Arc<dyn ExecutionPlan>| -> Result<_, Box<dyn std::error::Error>> {
            let sample = Arc::new(RangeSample::try_new(
                Arc::new(RangePartitionSampleExec::try_new(Arc::clone(&input), 10)?),
                80.0,
                vec![SortOptions::default()],
                8,
            )?);
            let ordering = [PhysicalSortExpr::new_default(col("k", &schema)?)].into();
            Ok(
                Arc::new(RangeRepartitionExec::try_new(input, sample, ordering)?)
                    as Arc<dyn ExecutionPlan>,
            )
        };
        let plan = range(range(input()?)?)?;
        let (job_id, _output) =
            scheduler.accept_job(&mut ctx, plan, Arc::new(TaskContext::default()), Vec::new())?;
        let shuffles = scheduler.jobs[&job_id].graph.range_shuffles().len();
        let mut resolved = 0;
        for _ in 0..100 {
            let actions = scheduler.refresh_job(job_id);
            if !matches!(scheduler.jobs[&job_id].state, JobState::Running { .. }) {
                break;
            }
            for task in scheduled(&actions) {
                scheduler.update_task(&task, TaskState::Succeeded, None, None);
            }
            for action in &actions {
                if let JobAction::ReadRangeSplitPoints { shuffle, .. } = action {
                    assert!(
                        scheduler
                            .resolve_range_shuffle(job_id, *shuffle, Ok(2))
                            .is_empty()
                    );
                    resolved += 1;
                }
            }
        }
        assert_eq!(resolved, shuffles);
        assert!(
            matches!(scheduler.jobs[&job_id].state, JobState::Draining),
            "job graph\n{}",
            scheduler.jobs[&job_id].graph
        );
        Ok(())
    }

    #[test]
    fn unknown_commit_stops_retries_and_takes_precedence_over_other_failures()
    -> crate::error::ExecutionResult<()> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use sail_common_datafusion::error::CommonErrorCause;

        use super::{
            JobDescriptor, JobScheduler, JobState, TaskAttemptDescriptor, TaskRegionState,
            TaskState,
        };
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};

        let graph = JobGraph::try_new(
            MemorySourceConfig::try_new_exec(&[vec![], vec![]], Arc::new(Schema::empty()), None)?,
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Flight {
                    compression: ShuffleCompression::None,
                    connection_count: std::num::NonZeroUsize::MIN,
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
            },
        )?;
        let mut job =
            JobDescriptor::try_new(graph, JobState::Draining, Arc::new(TaskContext::default()))?;
        let attempt = |state, cause| TaskAttemptDescriptor {
            state,
            messages: vec![],
            cause,
            job_output_fetched: false,
            sequence: None,
            launch_timer: Default::default(),
        };
        for _ in 0..2 {
            job.stages[0].tasks[0].attempts.push(attempt(
                TaskState::Failed,
                Some(CommonErrorCause::Io("transient failure".into())),
            ));
        }
        JobScheduler::update_task_regions(&mut job, 4);
        assert!(
            job.regions
                .iter()
                .all(|r| matches!(r.state, TaskRegionState::Running))
        );

        job.stages[0].tasks[0].attempts.push(attempt(
            TaskState::Failed,
            Some(CommonErrorCause::CommitRequiresReplanning(
                "stale output".into(),
            )),
        ));
        // An unknown outcome dominates even a definite rejection in another task.
        // A late error from a canceled attempt must still stop a replacement attempt.
        job.stages[0].tasks[1].attempts.push(attempt(
            TaskState::Canceled,
            Some(CommonErrorCause::CommitStateUnknown(
                "ambiguous commit".into(),
            )),
        ));
        job.stages[0].tasks[1]
            .attempts
            .push(attempt(TaskState::Scheduled, None));
        JobScheduler::update_task_regions(&mut job, 4);
        assert!(
            job.regions
                .iter()
                .any(|r| matches!(r.state, TaskRegionState::Failed))
        );
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&job),
            CommonErrorCause::CommitStateUnknown(message) if message == "ambiguous commit"
        ));
        Ok(())
    }

    #[test]
    fn only_stages_with_a_reading_stage_have_bounded_output() -> crate::error::ExecutionResult<()> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::repartition::RepartitionExec;

        use super::{JobDescriptor, JobState, TaskOutputBuilder};
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::proto::RemoteExecutionCodec;
        use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};
        use crate::task::definition::TaskOutputLocator;

        let input =
            MemorySourceConfig::try_new_exec(&vec![vec![]; 2], Arc::new(Schema::empty()), None)?;
        let graph = JobGraph::try_new(
            Arc::new(RepartitionExec::try_new(
                input,
                Partitioning::RoundRobinBatch(2),
            )?),
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Flight {
                    compression: ShuffleCompression::None,
                    connection_count: std::num::NonZeroUsize::MIN,
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
            },
        )?;
        let job =
            JobDescriptor::try_new(graph, JobState::Draining, Arc::new(TaskContext::default()))?;
        let stages = job.graph.stages();
        assert_eq!(stages.len(), 2);
        for (s, stage) in stages.iter().enumerate() {
            let key = TaskKey {
                job_id: JobId::from(1),
                stage: s,
                partition: 0,
                attempt: 0,
            };
            let output =
                TaskOutputBuilder::new(&job, &key, stage, &RemoteExecutionCodec, 1).build()?;
            // The first stage is read by the second stage, which is read by the driver.
            // The tasks that produce the result of the job never wait for the client.
            assert!(matches!(
                output.locator,
                TaskOutputLocator::Pipelined { bounded, .. } if bounded == (s == 0)
            ));
        }
        Ok(())
    }

    #[test]
    fn forward_routing_uses_only_assigned_consumers_and_refreshes_producer_attempts()
    -> crate::error::ExecutionResult<()> {
        use std::collections::HashMap;
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::repartition::RepartitionExec;

        use super::{JobDescriptor, JobState, TaskAttemptDescriptor, TaskInputBuilder, TaskState};
        use crate::id::WorkerId;
        use crate::job_graph::{InputMode, JobGraph, JobGraphOptions, StageInput};
        use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};
        use crate::task::definition::TaskInputLocator;
        use crate::task::scheduling::{TaskAssignment, TaskAssignmentGetter};

        struct Assignments(HashMap<TaskKey, TaskAssignment>);
        impl TaskAssignmentGetter for Assignments {
            fn get(&self, key: &TaskKey) -> Option<&TaskAssignment> {
                self.0.get(key)
            }
        }
        let input =
            MemorySourceConfig::try_new_exec(&vec![vec![]; 4], Arc::new(Schema::empty()), None)?;
        let graph = JobGraph::try_new(
            Arc::new(RepartitionExec::try_new(
                input,
                Partitioning::RoundRobinBatch(4),
            )?),
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Flight {
                    compression: ShuffleCompression::None,
                    connection_count: std::num::NonZeroUsize::MIN,
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
            },
        )?;
        let mut job =
            JobDescriptor::try_new(graph, JobState::Draining, Arc::new(TaskContext::default()))?;
        let attempt = || TaskAttemptDescriptor {
            state: TaskState::Created,
            messages: vec![],
            cause: None,
            job_output_fetched: false,
            sequence: None,
            launch_timer: Default::default(),
        };
        for stage in &mut job.stages {
            for task in &mut stage.tasks {
                task.attempts.push(attempt());
            }
        }
        let key = |stage, partition, attempt| TaskKey {
            job_id: JobId::from(1),
            stage,
            partition,
            attempt,
        };
        let worker = |id| TaskAssignment::Worker {
            worker_id: WorkerId::from(id),
            slot: 0,
        };
        let mut assignments = Assignments(HashMap::new());
        for stage in 0..2 {
            for partition in 0..2 {
                assignments.0.insert(key(stage, partition, 0), worker(1));
            }
        }
        // Exercise the routing builder with a forward edge of the same partition shape.
        // Partitions 2 and 3 have attempts, but their regions have no assignments yet.
        let edge = StageInput {
            stage: 0,
            mode: InputMode::Forward,
        };
        let consumer = key(1, 0, 0);
        let original = TaskInputBuilder::try_new(&job, &consumer, &edge, &assignments)?.build()?;
        let TaskInputLocator::Worker { keys } = original.locator.as_ref() else {
            return Err(crate::error::ExecutionError::InternalError(
                "expected worker routing".into(),
            ));
        };
        assert_eq!(keys.len(), 4);
        assert!(!keys[0].is_empty());
        assert!(!keys[1].is_empty());
        assert!(keys[2].is_empty());
        assert!(keys[3].is_empty());

        job.stages[0].tasks[0].attempts.push(attempt());
        assignments.0.insert(key(0, 0, 1), worker(2));
        let retried = TaskInputBuilder::try_new(&job, &consumer, &edge, &assignments)?.build()?;
        let TaskInputLocator::Worker { keys: updated } = retried.locator.as_ref() else {
            return Err(crate::error::ExecutionError::InternalError(
                "expected worker routing".into(),
            ));
        };
        assert!(
            updated[0]
                .iter()
                .all(|(worker, key)| *worker == WorkerId::from(2) && key.attempt == 1)
        );
        assert!(
            keys[0]
                .iter()
                .all(|(worker, key)| *worker == WorkerId::from(1) && key.attempt == 0)
        );

        // Missing routing for an assigned consumer is still an error, not an empty input.
        assignments.0.remove(&key(0, 0, 1));
        assert!(
            TaskInputBuilder::try_new(&job, &consumer, &edge, &assignments)?
                .build()
                .is_err()
        );
        Ok(())
    }

    fn task(stage: usize, partition: usize) -> TaskSetEntry {
        TaskSetEntry {
            key: TaskKey {
                job_id: JobId::from(1),
                stage,
                partition,
                attempt: 0,
            },
            output: TaskOutputKind::Local,
        }
    }

    #[test]
    fn stage_group_balances_buckets_without_sharing_stage_partitions() {
        for partitions in [
            vec![4, 4, 8],
            vec![256, 256, 256, 768],
            vec![5, 3, 7],
            vec![8, 4, 4],
            vec![4, 8, 4],
        ] {
            let mut group = StageGroup::new(partitions.iter().copied().enumerate().collect());
            // Task insertion order must not affect the bucket offsets.
            for (stage, count) in partitions.iter().copied().enumerate().rev() {
                for partition in (0..count).rev() {
                    group.add_task(task(stage, partition));
                }
            }

            let count = partitions.iter().copied().max().unwrap_or(0);
            let total = partitions.iter().sum::<usize>();
            assert_eq!(group.buckets.len(), count);
            let mut tasks = HashSet::new();
            for bucket in &group.buckets {
                assert!((total / count..=total.div_ceil(count)).contains(&bucket.len()));
                let stages = bucket
                    .iter()
                    .map(|entry| entry.key.stage)
                    .collect::<HashSet<_>>();
                assert_eq!(stages.len(), bucket.len());
                for entry in bucket {
                    assert!(tasks.insert((entry.key.stage, entry.key.partition)));
                }
            }
            assert_eq!(tasks.len(), total);
        }
    }

    #[test]
    fn stage_group_preserves_partition_sliced_forward_regions() {
        for partition in 0..4 {
            let mut group = StageGroup::new([(0, 4), (1, 4), (2, 4)].into());
            for stage in 0..3 {
                group.add_task(task(stage, partition));
            }
            assert_eq!(group.buckets[partition].len(), 3);
            assert_eq!(
                group
                    .buckets
                    .iter()
                    .filter(|bucket| !bucket.is_empty())
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn input_that_is_read_in_order_has_one_task_per_partition()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::sorts::sort::SortExec;
        use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
        use datafusion::prelude::SessionContext;
        use sail_common::actor::{ActorContext, ActorSystem};
        use sail_common::config::{AppConfig, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;

        use super::JobScheduler;
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::{DriverActor, DriverComponents, DriverOptions};
        use crate::id::{DriverId, WorkerId};
        use crate::task::definition::TaskInputLocator;
        use crate::task::scheduling::{TaskAssignment, TaskAssignmentGetter};
        use crate::worker_manager::LocalWorkerManager;

        /// Assigns the tasks to workers by their partition.
        struct Workers(Vec<TaskAssignment>);

        impl TaskAssignmentGetter for Workers {
            fn get(&self, key: &TaskKey) -> Option<&TaskAssignment> {
                self.0.get(key.partition % self.0.len())
            }
        }

        let mut config = AppConfig::load()?;
        config.catalog.system.store = SystemCatalogStore::Memory;
        config.telemetry.disable();
        let reporter = event_reporter(&config)?;
        let runtime = RuntimeHandle::current();
        let options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "ordered-input".into(),
            DriverId::from(1),
            0,
        )?;
        let mut scheduler =
            JobScheduler::new(JobSchedulerOptions::from(&options), reporter.clone());
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((
            options,
            DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
                event_reporter: reporter,
            },
            std::sync::Arc::new(std::sync::OnceLock::new()),
        ));
        let mut ctx = ActorContext::new(&driver);

        // Stage 1 merges the sorted partitions of stage 0 in order.
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let input = MemorySourceConfig::try_new_exec(&vec![vec![]; 4], schema.clone(), None)?;
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(col("x", &schema)?)])
            .ok_or("missing ordering")?;
        let sort = SortExec::new(ordering.clone(), input).with_preserve_partitioning(true);
        let plan = Arc::new(SortPreservingMergeExec::new(ordering, Arc::new(sort)));
        let (job_id, _output) =
            scheduler.accept_job(&mut ctx, plan, Arc::new(TaskContext::default()), Vec::new())?;
        scheduler.refresh_job(job_id);
        let key = TaskKey {
            job_id,
            stage: 1,
            partition: 0,
            attempt: 0,
        };
        let workers = Workers(
            (1..=2)
                .map(|worker_id| TaskAssignment::Worker {
                    worker_id: WorkerId::from(worker_id),
                    slot: 0,
                })
                .collect(),
        );
        let (definition, _, _) = scheduler.get_task_definition(&key, &workers)?;
        let [input] = definition.inputs.as_slice() else {
            return Err("the task must have one input".into());
        };
        let TaskInputLocator::Worker { keys } = input.locator.as_ref() else {
            return Err("the input must be read from workers".into());
        };

        // The reader opens each partition of the input on its own and reads the
        // partitions in the order of their data. So the streams of two tasks are never
        // in the same partition of the input, where they would be fetched together and
        // read in arbitrary order, although the tasks are on the same worker.
        assert_eq!(keys.len(), 4);
        for (partition, keys) in keys.iter().enumerate() {
            assert!(!keys.is_empty());
            assert!(keys.iter().all(|(_, key)| key.partition == partition));
        }
        Ok(())
    }

    #[test]
    fn stream_aborted_causes_defer_to_primary_task_failure_causes()
    -> crate::error::ExecutionResult<()> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use sail_common_datafusion::error::CommonErrorCause;

        use super::{JobDescriptor, JobScheduler, JobState, TaskAttemptDescriptor, TaskState};
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};

        let make_job = || -> crate::error::ExecutionResult<JobDescriptor> {
            let input = MemorySourceConfig::try_new_exec(
                &[vec![], vec![]],
                Arc::new(Schema::empty()),
                None,
            )?;
            let graph = JobGraph::try_new(
                Arc::new(RepartitionExec::try_new(
                    input,
                    Partitioning::RoundRobinBatch(1),
                )?),
                JobGraphOptions {
                    shuffle_backend: ShuffleBackendKind::Flight {
                        compression: ShuffleCompression::None,
                        connection_count: std::num::NonZeroUsize::MIN,
                        initial_stream_window_size: None,
                        initial_connection_window_size: None,
                    },
                },
            )?;
            JobDescriptor::try_new(graph, JobState::Draining, Arc::new(TaskContext::default()))
        };
        let attempt = |state, cause| TaskAttemptDescriptor {
            state,
            messages: vec![],
            cause,
            job_output_fetched: false,
            sequence: None,
            launch_timer: Default::default(),
        };

        // Stage 0 partitions (0, 0) and (0, 1) each fail twice while consumer Stage 1 (1, 0)
        // observes 4 secondary `TaskStreamError::Aborted` failures wrapped in `DataFusionError`.
        // Primary Stage 0 cause must win.
        let consumer_abort = |remote| {
            let err = datafusion::common::DataFusionError::External(Box::new(
                crate::stream::error::TaskStreamError::aborted(remote),
            ));
            CommonErrorCause::new::<sail_python_udf::error::PyErrExtractor>(&err)
        };
        let mut job = make_job()?;
        for _ in 0..2 {
            job.stages[0].tasks[0].attempts.push(attempt(
                TaskState::Failed,
                Some(CommonErrorCause::Io("primary disk 0".into())),
            ));
            job.stages[0].tasks[1].attempts.push(attempt(
                TaskState::Failed,
                Some(CommonErrorCause::Io("primary disk 1".into())),
            ));
        }
        for _ in 0..4 {
            job.stages[1].tasks[0]
                .attempts
                .push(attempt(TaskState::Failed, Some(consumer_abort(None))));
        }
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&job),
            CommonErrorCause::Io(message) if message == "primary disk 0"
        ));

        // Even when consumers observe `TaskStreamError::Aborted(Some(RemoteError))` from an
        // earlier retryable failure, a later primary task cause still wins over those secondary
        // stream-abort causes.
        let mut retry_then_permanent = make_job()?;
        for _ in 0..3 {
            retry_then_permanent.stages[1].tasks[0]
                .attempts
                .push(attempt(
                    TaskState::Failed,
                    Some(consumer_abort(Some(
                        sail_common_datafusion::error::RemoteError {
                            cause: CommonErrorCause::Io("transient stage 0".into()),
                        },
                    ))),
                ));
        }
        retry_then_permanent.stages[0].tasks[0]
            .attempts
            .push(attempt(
                TaskState::Failed,
                Some(CommonErrorCause::Execution("permanent stage 0".into())),
            ));
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&retry_then_permanent),
            CommonErrorCause::Execution(message) if message == "permanent stage 0"
        ));

        // When only `StreamAborted` causes have arrived so far, a producer cause beats `None`
        // and unwraps its inner `CommonErrorCause`, and `CommitStateUnknown` still wins first.
        let mut aborted_only = make_job()?;
        aborted_only.stages[1].tasks[0]
            .attempts
            .push(attempt(TaskState::Failed, Some(consumer_abort(None))));
        aborted_only.stages[1].tasks[0].attempts.push(attempt(
            TaskState::Failed,
            Some(consumer_abort(Some(
                sail_common_datafusion::error::RemoteError {
                    cause: CommonErrorCause::Io("upstream io".into()),
                },
            ))),
        ));
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&aborted_only),
            CommonErrorCause::Io(message) if message == "upstream io"
        ));

        aborted_only.stages[1].tasks[0].attempts.push(attempt(
            TaskState::Canceled,
            Some(CommonErrorCause::StreamAborted(Some(Box::new(
                CommonErrorCause::NonRetryable(Box::new(CommonErrorCause::Execution(
                    "publish failed".into(),
                ))),
            )))),
        ));
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&aborted_only),
            CommonErrorCause::NonRetryable(inner)
                if matches!(inner.as_ref(), CommonErrorCause::Execution(msg) if msg == "publish failed")
        ));

        aborted_only.stages[1].tasks[0].attempts.push(attempt(
            TaskState::Canceled,
            Some(CommonErrorCause::StreamAborted(Some(Box::new(
                CommonErrorCause::CommitStateUnknown("ambiguous".into()),
            )))),
        ));
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&aborted_only),
            CommonErrorCause::CommitStateUnknown(message) if message == "ambiguous"
        ));

        // When a consumer fails with `StreamAborted(None)` first and cascade-cancels the
        // producer attempt before the producer's `Failed` status arrives, `update_task` retains
        // `TaskState::Canceled` alongside the producer's primary `cause`. The primary cause
        // must still win over the consumer's `StreamAborted(None)`.
        let mut cascade_canceled_primary = make_job()?;
        cascade_canceled_primary.stages[0].tasks[0]
            .attempts
            .push(attempt(
                TaskState::Canceled,
                Some(CommonErrorCause::Execution(
                    "upstream primary failure".into(),
                )),
            ));
        cascade_canceled_primary.stages[1].tasks[0]
            .attempts
            .push(attempt(TaskState::Failed, Some(consumer_abort(None))));
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&cascade_canceled_primary),
            CommonErrorCause::Execution(message) if message == "upstream primary failure"
        ));

        // A direct `TaskState::Failed` cause on a higher partition `(0, 1)` must strictly beat
        // cancellation-induced non-`StreamAborted` causes recorded on a lower `TaskState::Canceled`
        // sibling `(0, 0)` even if the canceled sibling failed more times.
        let mut failed_beats_canceled = make_job()?;
        for _ in 0..2 {
            failed_beats_canceled.stages[0].tasks[0]
                .attempts
                .push(attempt(
                    TaskState::Canceled,
                    Some(CommonErrorCause::Unknown(
                        "invalid argument: task or job has been canceled".into(),
                    )),
                ));
        }
        failed_beats_canceled.stages[0].tasks[1]
            .attempts
            .push(attempt(
                TaskState::Failed,
                Some(CommonErrorCause::ArrowDivideByZero(
                    "division by zero".into(),
                )),
            ));
        assert!(matches!(
            JobScheduler::infer_job_failure_cause(&failed_beats_canceled),
            CommonErrorCause::ArrowDivideByZero(message) if message == "division by zero"
        ));
        Ok(())
    }

    #[tokio::test]
    async fn aborted_write_cleanup_sweeps_staged_objects_only_on_uncommitted_end_or_stop()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::datasource::object_store::ObjectStoreUrl;
        use datafusion::prelude::SessionContext;
        use futures::TryStreamExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
        use sail_common::actor::{ActorContext, ActorSystem};
        use sail_data_source::listing::commit::FileWriteCommitExec;
        use url::Url;
        use uuid::Uuid;

        use super::{JobAction, JobScheduler};
        use crate::driver::DriverActor;
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::output::JobOutputOutcome;

        let (options, components, vended_object_stores) =
            test_driver_args("aborted-write-cleanup")?;
        let mut scheduler = JobScheduler::new(
            JobSchedulerOptions::from(&options),
            components.event_reporter.clone(),
        );
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((options, components, vended_object_stores));
        let mut ctx = ActorContext::new(&driver);

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory://test/")?, Arc::clone(&store));
        let store_url = ObjectStoreUrl::parse("memory://test/")?;
        let table_path = ObjectPath::from("tbl");

        let accept_write = |scheduler: &mut JobScheduler, ctx: &mut ActorContext<DriverActor>| {
            let write_id = Uuid::new_v4();
            let input =
                MemorySourceConfig::try_new_exec(&[vec![]], Arc::new(Schema::empty()), None)?;
            let plan = Arc::new(FileWriteCommitExec::new(
                input,
                store_url.clone(),
                table_path.clone(),
                write_id,
            ));
            let (job_id, _output) =
                scheduler.accept_job(ctx, plan, session.task_ctx(), Vec::new())?;
            Ok::<_, Box<dyn std::error::Error>>((job_id, write_id))
        };
        let stage_object = |write_id: Uuid| {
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
        let list_paths = || {
            let store = Arc::clone(&store);
            let prefix = table_path.clone();
            async move {
                let mut paths: Vec<String> = store
                    .list(Some(&prefix))
                    .map_ok(|meta| meta.location.to_string())
                    .try_collect()
                    .await?;
                paths.sort();
                Ok::<_, Box<dyn std::error::Error>>(paths)
            }
        };

        let keep = ObjectPath::from("tbl/existing.parquet");
        store.put(&keep, PutPayload::from_static(b"keep")).await?;

        // 1. Completed job neither marks aborted nor sweeps staged objects.
        let (completed_job, completed_id) = accept_write(&mut scheduler, &mut ctx)?;
        let completed_staged = stage_object(completed_id).await?;
        let actions = scheduler.clean_up_job(completed_job, JobOutputOutcome::Completed);
        assert!(actions.iter().all(|a| matches!(
            a,
            JobAction::CleanUpJob { abort_cleanups, .. } if abort_cleanups.is_empty()
        ) || matches!(a, JobAction::CancelTask { .. })));
        let key = TaskKey {
            job_id: completed_job,
            stage: 0,
            partition: 0,
            attempt: 0,
        };
        assert!(scheduler.late_abort_cleanups(&key, None).1.is_empty());
        assert!(list_paths().await?.contains(&completed_staged.to_string()));
        store.delete(&completed_staged).await?;

        // Never dispatched or already finished writers only need the initial sweep.
        let worker = crate::id::WorkerId::from(1);
        for dispatched in [false, true] {
            let (job_id, _) = accept_write(&mut scheduler, &mut ctx)?;
            let writer = TaskKey {
                job_id,
                ..key.clone()
            };
            if dispatched {
                scheduler.track_writer(&writer, Some(worker));
                scheduler.writer_finished(&writer, Some(1));
            }
            for action in scheduler.clean_up_job(job_id, JobOutputOutcome::Canceled) {
                if let JobAction::CleanUpJob { abort_cleanups, .. } = action {
                    assert_eq!(abort_cleanups.len(), 1);
                    abort_cleanups[0].run().await;
                }
            }
            assert!(scheduler.aborted_writes.is_empty());
        }

        // 2. Failed job returns `abort_cleanups` and `late_abort_cleanups`, sweeping only its write_id.
        let (failed_job, failed_id) = accept_write(&mut scheduler, &mut ctx)?;
        let other_id = Uuid::new_v4();
        let _failed_staged = stage_object(failed_id).await?;
        let other_staged = stage_object(other_id).await?;
        let mut expected_remaining = vec![keep.to_string(), other_staged.to_string()];
        expected_remaining.sort();
        let key = TaskKey {
            job_id: failed_job,
            ..key
        };
        scheduler.refresh_job(failed_job);
        scheduler
            .task_attempt_mut(&key)
            .ok_or("missing writer attempt")?
            .sequence = Some(1);
        let retry = TaskKey {
            attempt: 1,
            ..key.clone()
        };
        let lost = crate::id::WorkerId::from(2);
        let lost_writer = TaskKey {
            attempt: 2,
            ..key.clone()
        };
        scheduler.track_writer(&key, Some(worker));
        scheduler.track_writer(&retry, Some(worker));
        scheduler.track_writer(&lost_writer, Some(lost));
        // A failed dispatch RPC may have lost its acknowledgement after admission.
        scheduler.writer_finished(&lost_writer, None);
        let actions = scheduler.clean_up_job(failed_job, JobOutputOutcome::Failed);
        assert!(scheduler.task_attempt_mut(&key).is_none());
        assert_eq!(scheduler.pending_writer_workers(failed_job).len(), 2);
        assert!(scheduler.late_abort_cleanups(&retry, Some(0)).1.is_empty());
        for action in actions {
            if let JobAction::CleanUpJob { abort_cleanups, .. } = action {
                assert_eq!(abort_cleanups.len(), 1);
                for cleanup in abort_cleanups {
                    cleanup.run().await;
                }
            }
        }
        assert_eq!(list_paths().await?, expected_remaining);

        assert!(
            scheduler
                .late_abort_cleanups(&lost_writer, None)
                .1
                .is_empty()
        );
        let _after_worker_loss = stage_object(failed_id).await?;
        let final_sweep = scheduler.worker_write_cleanups(failed_job, lost, true);
        assert_eq!(final_sweep.len(), 1);
        final_sweep[0].run().await;
        assert_eq!(list_paths().await?, expected_remaining);
        assert!(
            scheduler
                .worker_write_cleanups(failed_job, lost, true)
                .is_empty()
        );
        assert_eq!(scheduler.pending_writer_workers(failed_job).len(), 1);

        let _late_staged = stage_object(failed_id).await?;
        // Reports already seen before close or before the first sweep are stale.
        assert!(scheduler.late_abort_cleanups(&key, Some(1)).1.is_empty());
        assert!(scheduler.late_abort_cleanups(&retry, Some(0)).1.is_empty());
        assert!(scheduler.late_abort_cleanups(&retry, Some(1)).1.is_empty());
        let (finished, late) = scheduler.late_abort_cleanups(&key, Some(2));
        assert_eq!(finished, Some(worker));
        assert_eq!(late.len(), 1);
        for cleanup in late {
            cleanup.run().await;
        }
        assert_eq!(list_paths().await?, expected_remaining);

        assert!(scheduler.aborted_writes.is_empty());
        assert!(scheduler.late_abort_cleanups(&key, Some(2)).1.is_empty());

        // 3. `stop()` sweeps staged objects of still-running write jobs.
        let (_running_job, running_id) = accept_write(&mut scheduler, &mut ctx)?;
        let _running_staged = stage_object(running_id).await?;
        scheduler.stop();
        for _ in 0..50 {
            if list_paths().await? == expected_remaining {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(list_paths().await?, expected_remaining);
        Ok(())
    }

    #[tokio::test]
    async fn late_abort_cleanups_filters_to_writer_stages_across_flight_and_storage_shuffles()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::config::TableParquetOptions;
        use datafusion::common::tree_node::TreeNode;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::prelude::SessionContext;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use sail_common::actor::{ActorContext, ActorSystem};
        use sail_common::config::{
            AppConfig, FlightShuffleBackend, ShuffleBackend, ShuffleCompression,
            StorageShuffleBackend, SystemCatalogStore,
        };
        use sail_common::runtime::RuntimeHandle;
        use sail_data_source::formats::parquet::writer::exec::ParquetWriteExec;
        use sail_data_source::listing::commit::FileWriteCommitExec;
        use url::Url;
        use uuid::Uuid;

        use super::{JobAction, JobScheduler};
        use crate::driver::job_scheduler::JobSchedulerOptions;
        use crate::driver::output::JobOutputOutcome;
        use crate::driver::{DriverActor, DriverComponents, DriverOptions};
        use crate::id::DriverId;
        use crate::worker_manager::LocalWorkerManager;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory://test/")?, Arc::clone(&store));
        let store_url = ObjectStoreUrl::parse("memory://test/")?;
        let table_path = ObjectPath::from("tbl");
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));

        let backends = [
            (
                "flight",
                ShuffleBackend::Flight(FlightShuffleBackend {
                    compression: ShuffleCompression::None,
                    connection_count: NonZeroUsize::MIN,
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                }),
            ),
            (
                "storage",
                ShuffleBackend::Storage(StorageShuffleBackend {
                    path: None,
                    max_file_size: 1024 * 1024,
                    compression: ShuffleCompression::None,
                }),
            ),
        ];

        for (label, shuffle_backend) in backends {
            let mut config = AppConfig::load()?;
            config.catalog.system.store = SystemCatalogStore::Memory;
            config.telemetry.disable();
            config.cluster.shuffle_backend = shuffle_backend;
            let reporter = event_reporter(&config)?;
            let runtime = RuntimeHandle::current();
            let options = DriverOptions::try_new(
                &config,
                runtime.clone(),
                format!("writer-stages-{label}"),
                DriverId::from(1),
                0,
            )?;
            let components = DriverComponents {
                worker_manager: Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
                event_reporter: reporter,
            };
            let mut scheduler = JobScheduler::new(
                JobSchedulerOptions::from(&options),
                components.event_reporter.clone(),
            );
            let mut system = ActorSystem::new();
            let driver = system.spawn::<DriverActor>((
                options,
                components,
                std::sync::Arc::new(std::sync::OnceLock::new()),
            ));
            let mut ctx = ActorContext::new(&driver);

            let write_id = Uuid::new_v4();
            let source =
                MemorySourceConfig::try_new_exec(&[vec![], vec![]], Arc::clone(&schema), None)?;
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
                store_url.clone(),
                table_path.clone(),
                write_id,
            ));

            let (job_id, _output) =
                scheduler.accept_job(&mut ctx, plan, session.task_ctx(), Vec::new())?;
            let job = scheduler
                .jobs
                .get(&job_id)
                .ok_or("missing accepted job descriptor")?;
            let num_stages = job.graph.stages().len();
            let min_stages = if label == "storage" { 4 } else { 3 };
            assert!(
                num_stages >= min_stages,
                "{label}: expected at least {min_stages} stages, got {num_stages}"
            );
            let writer_stages: Vec<usize> = job
                .graph
                .stages()
                .iter()
                .enumerate()
                .filter(|(_, stage)| {
                    stage
                        .plan
                        .exists(|node| Ok(node.is::<ParquetWriteExec>()))
                        .unwrap_or(false)
                })
                .map(|(s, _)| s)
                .collect();
            assert_eq!(writer_stages.len(), 1, "{label}");
            let writer_stage = writer_stages[0];

            for stage in 0..num_stages {
                scheduler.track_writer(
                    &TaskKey {
                        job_id,
                        stage,
                        partition: 0,
                        attempt: 0,
                    },
                    None,
                );
            }
            for action in scheduler.clean_up_job(job_id, JobOutputOutcome::Failed) {
                if let JobAction::CleanUpJob { abort_cleanups, .. } = action {
                    assert_eq!(abort_cleanups.len(), 1, "{label}");
                    for cleanup in abort_cleanups {
                        cleanup.run().await;
                    }
                }
            }

            for s in 0..num_stages {
                let key = TaskKey {
                    job_id,
                    stage: s,
                    partition: 0,
                    attempt: 0,
                };
                let (_, late) = scheduler.late_abort_cleanups(&key, None);
                if s == writer_stage {
                    assert_eq!(
                        late.len(),
                        1,
                        "{label}: expected writer stage {s} to trigger late sweep"
                    );
                } else {
                    assert!(
                        late.is_empty(),
                        "{label}: expected non-writer stage {s} to be filtered out"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_is_persisted_commit_input_by_shuffle_backend() -> Result<(), Box<dyn std::error::Error>>
    {
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use object_store::path::Path as ObjectPath;
        use sail_celeborn::common::{CompressionCodec, PartitionSplitMode};
        use sail_data_source::listing::commit::FileWriteCommitExec;
        use uuid::Uuid;

        use super::JobScheduler;
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};

        let store_url = ObjectStoreUrl::parse("memory://test/")?;
        let table_path = ObjectPath::from("tbl");
        let backends = [
            (
                "flight",
                ShuffleBackendKind::Flight {
                    compression: ShuffleCompression::None,
                    connection_count: NonZeroUsize::MIN,
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
                false,
            ),
            (
                "storage",
                ShuffleBackendKind::Storage {
                    path: None,
                    max_file_size: 1024 * 1024,
                    compression: ShuffleCompression::None,
                },
                true,
            ),
            (
                "celeborn",
                ShuffleBackendKind::Celeborn {
                    master_endpoints: vec![],
                    compression: CompressionCodec::None,
                    heartbeat_interval_secs: 10,
                    endpoint_overrides: vec![],
                    partition_split_threshold: 0,
                    partition_split_mode: PartitionSplitMode::Soft,
                },
                true,
            ),
        ];

        for (label, shuffle_backend, expected) in backends {
            let source = MemorySourceConfig::try_new_exec(
                &[vec![], vec![]],
                Arc::new(Schema::empty()),
                None,
            )?;
            let plan: Arc<dyn ExecutionPlan> = Arc::new(FileWriteCommitExec::new(
                Arc::new(CoalescePartitionsExec::new(source)),
                store_url.clone(),
                table_path.clone(),
                Uuid::new_v4(),
            ));
            let graph = JobGraph::try_new(plan, JobGraphOptions { shuffle_backend })?;
            let mut found = Vec::new();
            for (s, stage) in graph.stages().iter().enumerate() {
                stage.plan.apply(|node| {
                    if let Some(write) = node.downcast_ref::<FileWriteCommitExec>() {
                        found.push(JobScheduler::is_persisted_commit_input(
                            &graph,
                            s,
                            write.input(),
                        ));
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            assert_eq!(found, vec![expected], "{label}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_register_abort_cleanups_tracks_staged_writer_stages()
    -> crate::error::ExecutionResult<()> {
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use sail_data_source::listing::commit::FileWriteOverwriteMode;
        use sail_data_source::listing::staged_commit::{
            StagedFileWriteCommitExec, StagedFileWriteExec, staging_directory_path,
        };
        use uuid::Uuid;

        use super::JobScheduler;
        use crate::job_graph::{JobGraph, JobGraphOptions};
        use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};

        let store_url = ObjectStoreUrl::parse("memory://staged-test/")?;
        let table_path = ObjectPath::from("tbl");
        let write_id = Uuid::new_v4();
        let staging_path = staging_directory_path(&table_path, &write_id);

        let source =
            MemorySourceConfig::try_new_exec(&[vec![], vec![]], Arc::new(Schema::empty()), None)?;
        let writer = Arc::new(StagedFileWriteExec::new(
            source,
            store_url.clone(),
            staging_path,
        ));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(StagedFileWriteCommitExec::new(
            Arc::new(CoalescePartitionsExec::new(writer)),
            store_url.clone(),
            table_path,
            write_id,
            FileWriteOverwriteMode::Full,
            None,
        ));
        let shuffle_backend = ShuffleBackendKind::Flight {
            compression: ShuffleCompression::None,
            connection_count: NonZeroUsize::MIN,
            initial_stream_window_size: None,
            initial_connection_window_size: None,
        };
        let graph = JobGraph::try_new(plan, JobGraphOptions { shuffle_backend })?;
        let context = Arc::new(TaskContext::default());
        context
            .runtime_env()
            .register_object_store(store_url.as_ref(), Arc::new(InMemory::new()));

        let (_ctx, cleanups) = JobScheduler::register_abort_cleanups(&graph, &context)?;
        assert_eq!(cleanups.len(), 1);
        assert_eq!(*cleanups[0].cleanup.write_id(), write_id);
        assert!(
            !cleanups[0].writer_stages.is_empty(),
            "staged writer stage must be registered for late abort cleanup"
        );
        Ok(())
    }
}
