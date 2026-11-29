// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlanProperties;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::extension::{JobCommit, TaskCommitMessage};

use crate::driver::job_scheduler::topology::JobTopology;
use crate::driver::output::{JobOutputManager, JobOutputOutcome};
use crate::error::{ExecutionError, ExecutionResult};
use crate::job_graph::JobGraph;

/// Tracks graph/topology and runtime state for a single job.
pub struct JobDescriptor {
    pub context: Arc<TaskContext>,
    pub graph: JobGraph,
    pub topology: JobTopology,
    pub stages: Vec<StageDescriptor>,
    pub regions: Vec<TaskRegionDescriptor>,
    /// The state of each range shuffle of the job graph.
    pub range_shuffles: Vec<RangeShuffleState>,
    pub state: JobState,
    pub commits: JobCommits,
}

/// The commits of a job, and the commit messages of its task attempts.
#[derive(Default)]
pub struct JobCommits {
    pub commits: Vec<Arc<dyn JobCommit>>,
    /// The commit messages of the task attempts that have ended,
    /// by stage, partition and attempt.
    pub messages: HashMap<(usize, usize, usize), Vec<TaskCommitMessage>>,
    /// Whether the commits are run or aborted. The messages that arrive
    /// after that are aborted.
    pub ended: bool,
}

impl JobCommits {
    /// Returns the payloads of the messages for the commit.
    fn payloads(commit: &Arc<dyn JobCommit>, messages: &[TaskCommitMessage]) -> Vec<Vec<u8>> {
        messages
            .iter()
            .filter(|message| message.commit == commit.id())
            .map(|message| message.payload.clone())
            .collect()
    }

    /// Aborts the messages. The work has started when this returns.
    pub fn abort(
        &self,
        messages: Vec<TaskCommitMessage>,
        ended: bool,
    ) -> impl Future<Output = ()> + Send + 'static + use<> {
        let work: Vec<_> = self
            .commits
            .iter()
            .map(|commit| tokio::spawn(commit.abort(Self::payloads(commit, &messages), ended)))
            .collect();
        async move {
            for work in work {
                let _ = work.await;
            }
        }
    }

    /// Runs the commits with the messages. The first error is returned, and
    /// the commits after it are aborted.
    pub fn commit(
        &self,
        messages: Vec<TaskCommitMessage>,
    ) -> impl Future<Output = datafusion::common::Result<()>> + Send + 'static + use<> {
        let commits: Vec<_> = self
            .commits
            .iter()
            .map(|commit| (Arc::clone(commit), Self::payloads(commit, &messages)))
            .collect();
        async move {
            let mut result = Ok(());
            for (commit, payloads) in commits {
                if result.is_ok() {
                    result = commit.commit(payloads).await;
                } else {
                    commit.abort(payloads, true).await;
                }
            }
            result
        }
    }
}

/// How far the driver is in finding the partitions of a range shuffle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeShuffleState {
    /// The split points are not picked yet.
    Sampling,
    /// The driver reads the split points.
    Reading,
    /// The shuffle and the stages that read it have their partitions.
    Resolved,
}

pub enum JobState {
    Running { output: JobOutputManager },
    Draining,
    Succeeded,
    Failed,
    Canceled,
}

impl JobState {
    pub fn finish_output(&mut self, outcome: JobOutputOutcome) {
        match self {
            JobState::Running { .. } | JobState::Draining => {
                *self = match outcome {
                    JobOutputOutcome::Completed => JobState::Succeeded,
                    JobOutputOutcome::Failed => JobState::Failed,
                    JobOutputOutcome::Canceled => JobState::Canceled,
                };
            }
            JobState::Succeeded | JobState::Failed | JobState::Canceled => {}
        }
    }

    pub fn status(&self) -> &'static str {
        match self {
            JobState::Running { .. } => "RUNNING",
            JobState::Draining => "DRAINING",
            JobState::Succeeded => "SUCCEEDED",
            JobState::Failed => "FAILED",
            JobState::Canceled => "CANCELED",
        }
    }
}

impl JobDescriptor {
    pub fn try_new(
        graph: JobGraph,
        state: JobState,
        context: Arc<TaskContext>,
    ) -> ExecutionResult<Self> {
        let stages = graph
            .stages()
            .iter()
            .map(|stage| StageDescriptor {
                tasks: TaskDescriptor::new_tasks(
                    stage.plan.output_partitioning().partition_count(),
                ),
                state: StageState::Active,
            })
            .collect();
        let topology = JobTopology::try_new(&graph)?;
        let regions = TaskRegionDescriptor::new_regions(&topology);
        let range_shuffles = vec![RangeShuffleState::Sampling; graph.range_shuffles().len()];
        Ok(Self {
            context,
            graph,
            topology,
            stages,
            regions,
            range_shuffles,
            state,
            commits: JobCommits::default(),
        })
    }

    /// Gives the range shuffle its number of partitions, and the stages that read it
    /// theirs, which have no task attempts yet. The task regions are found again for the
    /// new partitions. Their states follow from the task attempts.
    pub fn resolve_range_shuffle(
        &mut self,
        shuffle: usize,
        partitions: usize,
    ) -> ExecutionResult<Vec<usize>> {
        let changed = self.graph.resize_range_shuffle(shuffle, partitions)?;
        for &s in &changed {
            let stage = &mut self.stages[s];
            if stage.tasks.iter().any(|task| !task.attempts.is_empty()) {
                return Err(ExecutionError::InternalError(format!(
                    "stage {s} has run before the partitions of range shuffle {shuffle} are known"
                )));
            }
            let partitions = self.graph.stages()[s]
                .plan
                .output_partitioning()
                .partition_count();
            if stage.tasks.len() != partitions {
                stage.tasks = TaskDescriptor::new_tasks(partitions);
            }
        }
        self.topology = JobTopology::try_new(&self.graph)?;
        self.regions = TaskRegionDescriptor::new_regions(&self.topology);
        self.range_shuffles[shuffle] = RangeShuffleState::Resolved;
        Ok(changed)
    }

    /// Whether the stage waits for the partitions of a range shuffle.
    pub fn waits_for_range_shuffle(&self, stage: usize) -> bool {
        self.range_shuffles
            .iter()
            .enumerate()
            .any(|(shuffle, state)| {
                *state != RangeShuffleState::Resolved
                    && self.graph.waits_for_range_shuffle(stage, shuffle)
            })
    }
}

#[derive(Debug)]
pub struct StageDescriptor {
    /// A list of tasks for each partition of the stage.
    pub tasks: Vec<TaskDescriptor>,
    pub state: StageState,
}

#[derive(Debug, Clone, Copy)]
pub enum StageState {
    /// The tasks in the stage are not yet completed,
    /// or the task streams are still being consumed.
    Active,
    /// The tasks in the stage will not be scheduled anymore,
    /// and the task streams are no longer being consumed.
    Inactive,
}

impl StageState {
    pub fn status(&self) -> &'static str {
        match self {
            StageState::Active => "ACTIVE",
            StageState::Inactive => "INACTIVE",
        }
    }
}

#[derive(Debug)]
pub struct TaskRegionDescriptor {
    pub state: TaskRegionState,
}

impl TaskRegionDescriptor {
    fn new_regions(topology: &JobTopology) -> Vec<Self> {
        (0..topology.regions.len())
            .map(|_| Self {
                state: TaskRegionState::Running,
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy)]
pub enum TaskRegionState {
    Running,
    Failed,
    Succeeded,
}

#[derive(Debug)]
pub struct TaskDescriptor {
    pub attempts: Vec<TaskAttemptDescriptor>,
}

impl TaskDescriptor {
    fn new_tasks(partitions: usize) -> Vec<Self> {
        (0..partitions).map(|_| Self { attempts: vec![] }).collect()
    }
}

#[derive(Debug)]
pub struct TaskAttemptDescriptor {
    pub state: TaskState,
    pub messages: Vec<String>,
    pub cause: Option<CommonErrorCause>,
    /// Whether the task streams are fetched for the job output.
    /// This will always be false if the task does not belong to
    /// the final stages of the job.
    pub job_output_fetched: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum TaskState {
    /// The task attempt has been created, but is not assigned to any worker.
    /// A task attempt is only created when the task region is eligible for scheduling.
    Created,
    /// The task attempt is scheduled to a worker, but its status is unknown.
    Scheduled,
    /// The task attempt is running on a worker.
    Running,
    /// The task attempt has succeeded.
    Succeeded,
    /// The task attempt has failed.
    Failed,
    /// The task attempt has been canceled.
    Canceled,
}

impl TaskState {
    pub fn status(&self) -> &'static str {
        match self {
            TaskState::Created => "CREATED",
            TaskState::Scheduled => "SCHEDULED",
            TaskState::Running => "RUNNING",
            TaskState::Succeeded => "SUCCEEDED",
            TaskState::Failed => "FAILED",
            TaskState::Canceled => "CANCELED",
        }
    }

    pub fn consolidate(&self, next: Self) -> Self {
        match (self, next) {
            (TaskState::Created, x) => x,
            (TaskState::Scheduled, TaskState::Created) => *self,
            (TaskState::Scheduled, x) => x,
            (TaskState::Running, TaskState::Created | TaskState::Scheduled) => *self,
            (TaskState::Running, x) => x,
            (TaskState::Succeeded | TaskState::Failed | TaskState::Canceled, _) => *self,
        }
    }

    pub fn is_terminal(&self) -> bool {
        match self {
            TaskState::Succeeded | TaskState::Failed | TaskState::Canceled => true,
            TaskState::Created | TaskState::Scheduled | TaskState::Running => false,
        }
    }
}
