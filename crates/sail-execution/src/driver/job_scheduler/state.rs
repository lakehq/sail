// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_proto::protobuf::PhysicalPlanNode;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::extension::JobCommit;
use sail_data_source::listing::commit::job_commit;

use crate::driver::job_scheduler::topology::JobTopology;
use crate::driver::output::{JobOutputManager, JobOutputOutcome};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::JobId;
use crate::job_graph::{JobGraph, JobGraphOptions, OutputDistribution, Stage, TaskPlacement};
use crate::job_runner::constrain_job_context;
use crate::proto::{
    RemoteExecutionCodec, encode_remote_partitioning, encode_remote_physical_expr,
    encode_remote_physical_plan, remote_physical_plan_to_proto,
};
use crate::task::definition::TaskOutputDistribution;
use crate::worker::r#gen::JobSession;

/// The encoded plan of a stage, stored in the representation consumed by its placement.
#[derive(Debug, Clone)]
pub enum EncodedStagePlan {
    Driver(Arc<PhysicalPlanNode>),
    Worker(Arc<[u8]>),
}

/// The parts of a task definition that are independent of task assignments.
#[derive(Debug)]
pub struct EncodedStage {
    pub plan: EncodedStagePlan,
    pub distribution: TaskOutputDistribution,
}

impl EncodedStage {
    fn try_new(stage: &Stage) -> ExecutionResult<Self> {
        let plan = match stage.placement {
            TaskPlacement::Driver => EncodedStagePlan::Driver(Arc::new(
                remote_physical_plan_to_proto(&RemoteExecutionCodec, stage.plan.clone())?,
            )),
            TaskPlacement::Worker => EncodedStagePlan::Worker(
                encode_remote_physical_plan(&RemoteExecutionCodec, stage.plan.clone())?.into(),
            ),
        };
        let distribution = match &stage.distribution {
            OutputDistribution::Hash { keys, channels } => {
                let keys = keys
                    .iter()
                    .map(|expr| {
                        let expr = encode_remote_physical_expr(&RemoteExecutionCodec, expr)?;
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
                    &RemoteExecutionCodec,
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
        Ok(Self { plan, distribution })
    }
}

/// A graph and its task dependencies, built together on the compute runtime.
#[derive(Debug)]
pub struct PlannedJob {
    pub context: Arc<TaskContext>,
    pub session: Arc<JobSession>,
    pub graph: Arc<JobGraph>,
    pub topology: JobTopology,
    stages: Vec<EncodedStage>,
    commit: Option<Arc<dyn JobCommit>>,
}

impl PlannedJob {
    pub fn try_new(
        plan: Arc<dyn ExecutionPlan>,
        options: JobGraphOptions,
        context: Arc<TaskContext>,
    ) -> ExecutionResult<Self> {
        let context = constrain_job_context(context);
        let session = Arc::new(JobSession::capture(context.session_config().options())?);
        // The commit of the job is known before any of its tasks runs, so
        // that the work of every task can be removed when the job fails.
        let commit = job_commit(&plan, &context)?;
        let graph = JobGraph::try_new(plan, options)?;
        let mut job = Self::from_graph(graph, context, session)?;
        job.commit = commit;
        Ok(job)
    }

    fn from_graph(
        graph: JobGraph,
        context: Arc<TaskContext>,
        session: Arc<JobSession>,
    ) -> ExecutionResult<Self> {
        let topology = JobTopology::try_new(&graph)?;
        let stages = graph
            .stages()
            .iter()
            .map(EncodedStage::try_new)
            .collect::<ExecutionResult<_>>()?;
        Ok(Self {
            context,
            session,
            graph: Arc::new(graph),
            topology,
            stages,
            commit: None,
        })
    }

    #[cfg(test)]
    pub(super) fn try_from_graph(
        graph: JobGraph,
        context: Arc<TaskContext>,
    ) -> ExecutionResult<Self> {
        let context = constrain_job_context(context);
        let session = Arc::new(JobSession::capture(context.session_config().options())?);
        Self::from_graph(graph, context, session)
    }
}

#[derive(Debug)]
pub struct RangeShuffleUpdate {
    graph: Arc<JobGraph>,
    topology: JobTopology,
    changed: Vec<(usize, EncodedStage)>,
}

impl RangeShuffleUpdate {
    pub fn try_new(
        job_id: JobId,
        graph: &JobGraph,
        shuffle: usize,
        partitions: usize,
    ) -> ExecutionResult<Self> {
        let mut graph = graph.clone();
        let changed = graph.resize_range_shuffle(shuffle, partitions)?;
        log::debug!("job {job_id} job graph after range shuffle {shuffle}\n{graph}");
        let topology = JobTopology::try_new(&graph)?;
        let changed = changed
            .into_iter()
            .map(|s| Ok((s, EncodedStage::try_new(&graph.stages()[s])?)))
            .collect::<ExecutionResult<_>>()?;
        Ok(Self {
            graph: Arc::new(graph),
            topology,
            changed,
        })
    }
}

/// Tracks graph/topology and runtime state for a single job.
pub struct JobDescriptor {
    pub context: Arc<TaskContext>,
    /// The settings of the driver session for tasks that run on workers.
    pub session: Arc<JobSession>,
    pub graph: Arc<JobGraph>,
    pub topology: JobTopology,
    pub stages: Vec<StageDescriptor>,
    /// Region retries can relaunch a stage after its output was cleaned up.
    /// Keep the definitions until the whole job is closed.
    pub stage_definitions: Vec<EncodedStage>,
    pub regions: Vec<TaskRegionDescriptor>,
    /// The state of each range shuffle of the job graph.
    pub range_shuffles: Vec<RangeShuffleState>,
    pub state: JobState,
    pub commits: JobCommits,
}

/// The commit of a job, and the commit messages of its task attempts.
#[derive(Default)]
pub struct JobCommits {
    pub commit: Option<Arc<dyn JobCommit>>,
    /// The commit messages of the task attempts that have ended,
    /// by stage, partition and attempt.
    pub messages: HashMap<(usize, usize, usize), Vec<Vec<u8>>>,
    /// Whether the commit is run or aborted. The messages that arrive
    /// after that are aborted.
    pub ended: bool,
}

impl JobCommits {
    /// Aborts the messages. The work has started when this returns.
    pub fn abort(
        &self,
        messages: Vec<Vec<u8>>,
        ended: bool,
    ) -> impl Future<Output = ()> + Send + 'static + use<> {
        let work = self
            .commit
            .as_ref()
            .map(|commit| tokio::spawn(commit.abort(messages, ended)));
        async move {
            if let Some(work) = work {
                let _ = work.await;
            }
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
    pub fn new(plan: PlannedJob, state: JobState) -> Self {
        let PlannedJob {
            context,
            session,
            graph,
            topology,
            stages: stage_definitions,
            commit,
        } = plan;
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
        let regions = TaskRegionDescriptor::new_regions(&topology);
        let range_shuffles = vec![RangeShuffleState::Sampling; graph.range_shuffles().len()];
        Self {
            context,
            session,
            graph,
            topology,
            stages,
            regions,
            stage_definitions,
            range_shuffles,
            state,
            commits: JobCommits {
                commit,
                ..JobCommits::default()
            },
        }
    }

    /// Gives the range shuffle its number of partitions, and the stages that read it
    /// theirs, which have no task attempts yet. The task regions are found again for the
    /// new partitions. Their states follow from the task attempts.
    pub fn resolve_range_shuffle(
        &mut self,
        shuffle: usize,
        update: RangeShuffleUpdate,
    ) -> ExecutionResult<Vec<usize>> {
        let RangeShuffleUpdate {
            graph,
            topology,
            changed,
        } = update;
        let mut updated = Vec::with_capacity(changed.len());
        for (s, definition) in changed {
            let stage = &mut self.stages[s];
            if stage.tasks.iter().any(|task| !task.attempts.is_empty()) {
                return Err(ExecutionError::InternalError(format!(
                    "stage {s} has run before the partitions of range shuffle {shuffle} are known"
                )));
            }
            self.stage_definitions[s] = definition;
            updated.push(s);
            let partitions = graph.stages()[s]
                .plan
                .output_partitioning()
                .partition_count();
            if stage.tasks.len() != partitions {
                stage.tasks = TaskDescriptor::new_tasks(partitions);
            }
        }
        self.graph = graph;
        self.topology = topology;
        self.regions = TaskRegionDescriptor::new_regions(&self.topology);
        self.range_shuffles[shuffle] = RangeShuffleState::Resolved;
        Ok(updated)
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

#[derive(Debug)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::datasource::table_schema::TableSchema;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::TryStreamExt;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use url::Url;

    use super::*;
    use crate::job_graph::JobGraphOptions;
    use crate::shuffle::{ShuffleBackendKind, ShuffleCompression};

    /// Driver-placed stages still decode and execute one partition per task, so `JobDescriptor`
    /// must reapply cluster constraints to `job.context` even if the session ran
    /// `SET datafusion.optimizer.enable_dynamic_filter_pushdown = true`.
    #[tokio::test]
    async fn job_descriptor_constrains_driver_context_against_multi_partition_join_deadlock()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = SessionConfig::new();
        config.options_mut().set(
            "datafusion.optimizer.enable_dynamic_filter_pushdown",
            "true",
        )?;
        let ctx = SessionContext::new_with_config(config);
        let store = Arc::new(InMemory::new());
        let store_url = ObjectStoreUrl::parse("memory://test/")?;
        ctx.register_object_store(&Url::parse("memory://test/")?, store.clone());

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch0 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )?;
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![3, 4]))],
        )?;
        let mut groups = Vec::new();
        for (index, batch) in [&batch0, &batch1].into_iter().enumerate() {
            let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None)?;
            writer.write(batch)?;
            let bytes = writer.into_inner()?;
            let path = format!("p{index}.parquet");
            let size = bytes.len() as u64;
            store
                .put(&ObjectPath::from(path.as_str()), bytes.into())
                .await?;
            groups.push(FileGroup::from(vec![PartitionedFile::new(path, size)]));
        }

        let build = MemorySourceConfig::try_new_exec(
            &[vec![batch0], vec![batch1]],
            Arc::clone(&schema),
            None,
        )?;
        let probe_conf = FileScanConfigBuilder::new(
            store_url,
            Arc::new(ParquetSource::new(TableSchema::from(Arc::clone(&schema)))),
        )
        .with_file_groups(groups)
        .build();
        let probe: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(probe_conf);
        let key = col("id", &schema)?;
        let join: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            build,
            probe,
            vec![(Arc::clone(&key), key)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let state = ctx.state();
        let join =
            FilterPushdown::new_post_optimization().optimize(join, state.config_options())?;

        let graph = JobGraph::try_new(
            Arc::clone(&join),
            JobGraphOptions {
                shuffle_backend: ShuffleBackendKind::Flight {
                    compression: ShuffleCompression::None,
                    connection_count: std::num::NonZeroUsize::MIN,
                    initial_stream_window_size: None,
                    initial_connection_window_size: None,
                },
            },
        )?;
        let descriptor = JobDescriptor::new(
            PlannedJob::try_from_graph(graph, ctx.task_ctx())?,
            JobState::Draining,
        );
        assert!(
            !descriptor
                .context
                .session_config()
                .options()
                .optimizer
                .enable_join_dynamic_filter_pushdown
        );
        assert!(
            !descriptor
                .context
                .session_config()
                .options()
                .execution
                .enable_nlj_coordinated_fallback
        );

        // Polling only partition 0 with `descriptor.context` must complete without waiting on
        // partition 1 (which runs in a separate task with its own plan copy).
        let stream = join.execute(0, Arc::clone(&descriptor.context))?;
        let batches: Vec<RecordBatch> =
            tokio::time::timeout(Duration::from_secs(5), stream.try_collect())
                .await
                .map_err(|e| ExecutionError::InternalError(format!("join deadlocked: {e}")))??;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        Ok(())
    }
}
