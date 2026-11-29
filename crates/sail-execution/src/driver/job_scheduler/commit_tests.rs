// SPDX-License-Identifier: Apache-2.0

//! Tests of the commits of a job: which commit messages of the task attempts
//! are committed, and which are aborted, when the job has ended.

use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::datatypes::Schema;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::repartition::RepartitionExec;
use futures::FutureExt;
use futures::future::BoxFuture;
use sail_common::actor::{ActorContext, ActorSystem};
use sail_common::config::{AppConfig, SystemCatalogStore};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::extension::{JobCommit, TaskCommitMessage};
use sail_telemetry::events::SystemEventReporter;
use tokio::sync::Semaphore;
use uuid::Uuid;

use super::core::tests::event_reporter;
use super::{JobScheduler, JobSchedulerOptions, TaskState};
use crate::driver::output::JobOutputOutcome;
use crate::driver::{DriverActor, DriverComponents, DriverOptions};
use crate::error::ExecutionResult;
use crate::id::{DriverId, JobId, TaskKey, WorkerId};
use crate::worker_manager::{WorkerLaunchOptions, WorkerManager};

pub(crate) type TestError = Box<dyn std::error::Error>;

/// A call of a commit of a job. The payloads are sorted.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CommitCall {
    Commit {
        commit: u128,
        payloads: Vec<String>,
    },
    Abort {
        commit: u128,
        payloads: Vec<String>,
        ended: bool,
    },
}

pub(crate) fn commit(commit: u128, payloads: &[&str]) -> CommitCall {
    CommitCall::Commit {
        commit,
        payloads: sorted(payloads.iter().map(|x| x.to_string())),
    }
}

pub(crate) fn abort(commit: u128, payloads: &[&str], ended: bool) -> CommitCall {
    CommitCall::Abort {
        commit,
        payloads: sorted(payloads.iter().map(|x| x.to_string())),
        ended,
    }
}

fn sorted<T: Ord>(items: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut items: Vec<_> = items.into_iter().collect();
    items.sort();
    items
}

/// The calls of the commits of a job, in the order in which their work has run.
#[derive(Debug, Clone, Default)]
pub(crate) struct CommitCalls(Arc<Mutex<Vec<CommitCall>>>);

impl CommitCalls {
    fn record(&self, call: CommitCall) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
    }

    /// Returns the calls so far and forgets them.
    pub(crate) fn take(&self) -> Vec<CommitCall> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// A commit of a job that records its calls.
#[derive(Debug)]
pub(crate) struct RecordingCommit {
    id: u128,
    /// The error of the commit, if the commit fails.
    error: Option<String>,
    /// The commit ends when it has a permit, if this is set.
    gate: Option<Arc<Semaphore>>,
    calls: CommitCalls,
}

impl RecordingCommit {
    pub(crate) fn new(id: u128, calls: &CommitCalls) -> Self {
        Self {
            id,
            error: None,
            gate: None,
            calls: calls.clone(),
        }
    }

    pub(crate) fn with_error(mut self, error: &str) -> Self {
        self.error = Some(error.to_string());
        self
    }

    pub(crate) fn with_gate(mut self, gate: &Arc<Semaphore>) -> Self {
        self.gate = Some(Arc::clone(gate));
        self
    }

    fn payloads(messages: Vec<Vec<u8>>) -> Vec<String> {
        sorted(
            messages
                .iter()
                .map(|x| String::from_utf8_lossy(x).into_owned()),
        )
    }
}

impl JobCommit for RecordingCommit {
    fn id(&self) -> Uuid {
        Uuid::from_u128(self.id)
    }

    fn commit(&self, messages: Vec<Vec<u8>>) -> BoxFuture<'static, Result<()>> {
        let (commit, calls) = (self.id, self.calls.clone());
        let (error, gate) = (self.error.clone(), self.gate.clone());
        async move {
            calls.record(CommitCall::Commit {
                commit,
                payloads: Self::payloads(messages),
            });
            if let Some(gate) = gate {
                let _permit = gate.acquire().await;
            }
            match error {
                Some(error) => Err(DataFusionError::Execution(error)),
                None => Ok(()),
            }
        }
        .boxed()
    }

    fn abort(&self, messages: Vec<Vec<u8>>, ended: bool) -> BoxFuture<'static, ()> {
        let (commit, calls) = (self.id, self.calls.clone());
        async move {
            calls.record(CommitCall::Abort {
                commit,
                payloads: Self::payloads(messages),
                ended,
            });
        }
        .boxed()
    }
}

pub(crate) fn message(commit: u128, payload: &str) -> TaskCommitMessage {
    TaskCommitMessage {
        commit: Uuid::from_u128(commit),
        payload: payload.as_bytes().to_vec(),
    }
}

/// A worker manager whose workers never start, so that the tests decide
/// what the tasks report.
pub(crate) struct NoWorkers;

#[tonic::async_trait]
impl WorkerManager for NoWorkers {
    fn launch_worker(
        &self,
        _system: &mut ActorSystem,
        _id: WorkerId,
        _options: WorkerLaunchOptions,
    ) -> BoxFuture<'static, ExecutionResult<()>> {
        futures::future::ready(Ok(())).boxed()
    }

    async fn stop(&self) -> ExecutionResult<()> {
        Ok(())
    }
}

pub(crate) fn driver_options(
    name: &str,
    task_max_attempts: usize,
) -> std::result::Result<(DriverOptions, DriverComponents), TestError> {
    let mut config = AppConfig::load()?;
    config.cluster.task_max_attempts = task_max_attempts;
    config.catalog.system.store = SystemCatalogStore::Memory;
    config.telemetry.export_traces = false;
    config.telemetry.export_metrics = false;
    config.telemetry.export_logs = false;
    let reporter: SystemEventReporter = event_reporter(&config)?;
    let handle = tokio::runtime::Handle::current();
    let runtime = RuntimeHandle::new(handle.clone(), handle);
    let options = DriverOptions::try_new(&config, runtime, name.into(), DriverId::from(1), 0)?;
    let components = DriverComponents {
        worker_manager: Box::new(NoWorkers),
        event_reporter: reporter,
    };
    Ok((options, components))
}

/// A plan of two stages with two partitions each, where stage 1 reads stage 0
/// and produces the output of the job. All four tasks are in one region, so
/// all of them get a new attempt when one of them fails.
pub(crate) fn plan() -> std::result::Result<Arc<dyn ExecutionPlan>, TestError> {
    let input =
        MemorySourceConfig::try_new_exec(&vec![vec![]; 2], Arc::new(Schema::empty()), None)?;
    Ok(Arc::new(RepartitionExec::try_new(
        input,
        Partitioning::RoundRobinBatch(2),
    )?))
}

/// The tasks of [`plan`].
pub(crate) const TASKS: [(usize, usize); 4] = [(0, 0), (0, 1), (1, 0), (1, 1)];

/// Accepts a job of [`plan`] with the commits, which a plan gives a job only
/// through the write that it contains.
pub(crate) fn accept_job(
    scheduler: &mut JobScheduler,
    ctx: &mut ActorContext<DriverActor>,
    commits: Vec<RecordingCommit>,
) -> std::result::Result<(JobId, SendableRecordBatchStream), TestError> {
    let (job_id, output) = scheduler.accept_job(ctx, plan()?, Arc::new(TaskContext::default()))?;
    let job = scheduler.jobs.get_mut(&job_id).ok_or("missing job")?;
    job.commits.commits = commits
        .into_iter()
        .map(|x| Arc::new(x) as Arc<dyn JobCommit>)
        .collect();
    Ok((job_id, output))
}

pub(crate) fn job_status(scheduler: &JobScheduler, job_id: JobId) -> &'static str {
    scheduler
        .jobs
        .get(&job_id)
        .map(|job| job.state.status())
        .unwrap_or("MISSING")
}

/// Lets the work that is spawned so far run.
pub(crate) async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// A job of [`plan`] in a scheduler, whose tasks report what the test decides.
struct Job {
    scheduler: JobScheduler,
    job_id: JobId,
    calls: CommitCalls,
    _output: SendableRecordBatchStream,
    _ctx: ActorContext<DriverActor>,
    _system: ActorSystem,
}

impl Job {
    /// Accepts a job with one commit, whose identifier is 1, and creates
    /// the first attempt of each task.
    fn try_new(name: &str, task_max_attempts: usize) -> std::result::Result<Self, TestError> {
        let calls = CommitCalls::default();
        let commits = vec![RecordingCommit::new(1, &calls)];
        Self::with_commits(name, task_max_attempts, calls, commits)
    }

    fn with_commits(
        name: &str,
        task_max_attempts: usize,
        calls: CommitCalls,
        commits: Vec<RecordingCommit>,
    ) -> std::result::Result<Self, TestError> {
        let (options, components) = driver_options(name, task_max_attempts)?;
        let mut scheduler = JobScheduler::new(
            JobSchedulerOptions::from(&options),
            components.event_reporter.clone(),
        );
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((options, components));
        let mut ctx = ActorContext::new(&driver);
        let (job_id, output) = accept_job(&mut scheduler, &mut ctx, commits)?;
        scheduler.refresh_job(job_id);
        let job = Self {
            scheduler,
            job_id,
            calls,
            _output: output,
            _ctx: ctx,
            _system: system,
        };
        for (stage, partition) in TASKS {
            job.assert_state((stage, partition, 0), "CREATED");
        }
        Ok(job)
    }

    fn key(&self, (stage, partition, attempt): (usize, usize, usize)) -> TaskKey {
        TaskKey {
            job_id: self.job_id,
            stage,
            partition,
            attempt,
        }
    }

    /// Handles the status of a task attempt as the driver does, which records
    /// the commit messages before the status. Returns whether the messages
    /// were aborted since the commits of the job have ended.
    async fn report(
        &mut self,
        task: (usize, usize, usize),
        state: TaskState,
        messages: Vec<TaskCommitMessage>,
    ) -> bool {
        let key = self.key(task);
        let late = match self.scheduler.add_commit_messages(&key, messages) {
            Some(abort) => {
                abort.await;
                true
            }
            None => false,
        };
        let cause = matches!(state, TaskState::Failed)
            .then(|| CommonErrorCause::Execution("task failure".into()));
        self.scheduler.update_task(&key, state, None, cause);
        self.scheduler.refresh_job(self.job_id);
        late
    }

    /// Every task attempt succeeds with one message, whose payload names
    /// the task attempt. Returns the payloads.
    async fn succeed_all(&mut self, attempt: usize) -> Vec<String> {
        let mut payloads = vec![];
        for (stage, partition) in TASKS {
            let payload = format!("s{stage}p{partition}a{attempt}");
            let messages = vec![message(1, &payload)];
            let late = self
                .report((stage, partition, attempt), TaskState::Succeeded, messages)
                .await;
            assert!(!late);
            payloads.push(payload);
        }
        payloads
    }

    /// Ends the job as the driver does when the output of the job has ended.
    async fn end(&mut self, outcome: JobOutputOutcome) -> Result<()> {
        let result = self.scheduler.end_job_commits(self.job_id, outcome).await;
        let outcome = match result {
            Ok(()) => outcome,
            Err(_) => JobOutputOutcome::Failed,
        };
        self.scheduler.clean_up_job(self.job_id, outcome);
        result
    }

    fn status(&self) -> &'static str {
        job_status(&self.scheduler, self.job_id)
    }

    fn assert_state(&self, task: (usize, usize, usize), status: &str) {
        let state = self.scheduler.get_task_state(&self.key(task));
        assert_eq!(state.map(|x| x.status()), Some(status), "{task:?}");
    }
}

fn strs(payloads: &[String]) -> Vec<&str> {
    payloads.iter().map(String::as_str).collect()
}

#[tokio::test]
async fn commit_gets_the_messages_of_the_last_attempt_of_each_task_once()
-> std::result::Result<(), TestError> {
    let mut job = Job::try_new("commit-publish", 4)?;
    // A task reports any number of messages.
    let report = [
        ((0, 0, 0), vec!["s0p0"]),
        ((0, 1, 0), vec!["s0p1-x", "s0p1-y"]),
        ((1, 0, 0), vec![]),
        ((1, 1, 0), vec!["s1p1"]),
    ];
    for (task, payloads) in report {
        let messages = payloads.iter().map(|x| message(1, x)).collect();
        assert!(!job.report(task, TaskState::Succeeded, messages).await);
    }
    assert_eq!(job.status(), "DRAINING");
    // Nothing is committed or aborted before the job has ended.
    settle().await;
    assert_eq!(job.calls.take(), vec![]);

    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(job.status(), "SUCCEEDED");
    settle().await;
    assert_eq!(
        job.calls.take(),
        vec![
            // No attempt is superseded.
            abort(1, &[], false),
            commit(1, &["s0p0", "s0p1-x", "s0p1-y", "s1p1"]),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn messages_of_superseded_attempts_are_aborted_and_not_committed()
-> std::result::Result<(), TestError> {
    let mut job = Job::try_new("commit-retry", 4)?;
    // An attempt that has succeeded and an attempt that has failed have both
    // reported files. The failure gives every task of the region a new attempt.
    let late = job
        .report((0, 0, 0), TaskState::Succeeded, vec![message(1, "s0p0a0")])
        .await;
    assert!(!late);
    let late = job
        .report((0, 1, 0), TaskState::Failed, vec![message(1, "s0p1a0")])
        .await;
    assert!(!late);
    for (stage, partition) in TASKS {
        job.assert_state((stage, partition, 1), "CREATED");
    }
    // An attempt that the driver has canceled reports the files it has staged.
    job.assert_state((1, 0, 0), "CANCELED");
    let late = job
        .report((1, 0, 0), TaskState::Canceled, vec![message(1, "s1p0a0")])
        .await;
    assert!(!late);

    let last = job.succeed_all(1).await;
    assert_eq!(job.status(), "DRAINING");
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(1, &["s0p0a0", "s0p1a0", "s1p0a0"], false),
            commit(1, &strs(&last)),
        ]
    );
    Ok(())
}

/// A worker that the driver has declared lost can still report its task.
#[tokio::test]
async fn late_success_of_an_attempt_that_the_driver_has_failed_is_not_committed()
-> std::result::Result<(), TestError> {
    let mut job = Job::try_new("commit-lost-worker", 4)?;
    let lost = job.key((0, 1, 0));
    let cause = CommonErrorCause::Execution("task failed for lost worker".into());
    job.scheduler
        .update_task(&lost, TaskState::Failed, None, Some(cause));
    job.scheduler.refresh_job(job.job_id);
    job.assert_state((0, 1, 1), "CREATED");

    // The attempt of the lost worker and its replacement have both staged files.
    let late = job
        .report((0, 1, 0), TaskState::Succeeded, vec![message(1, "s0p1a0")])
        .await;
    assert!(!late);
    job.assert_state((0, 1, 0), "FAILED");
    let last = job.succeed_all(1).await;
    // The success of an attempt that is superseded arrives after its replacement.
    let late = job
        .report((1, 1, 0), TaskState::Succeeded, vec![message(1, "s1p1a0")])
        .await;
    assert!(!late);

    assert_eq!(job.status(), "DRAINING");
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(1, &["s0p1a0", "s1p1a0"], false),
            commit(1, &strs(&last)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn messages_of_attempts_that_the_job_does_not_have_are_aborted()
-> std::result::Result<(), TestError> {
    let mut job = Job::try_new("commit-unknown-attempt", 4)?;
    let last = job.succeed_all(0).await;
    // An attempt, a partition and a stage that the job does not have.
    for (task, payload) in [
        ((0, 0, 3), "attempt"),
        ((0, 7, 0), "task"),
        ((9, 0, 0), "stage"),
    ] {
        let key = job.key(task);
        assert!(
            job.scheduler
                .add_commit_messages(&key, vec![message(1, payload)])
                .is_none()
        );
    }
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(1, &["attempt", "task", "stage"], false),
            commit(1, &strs(&last)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn failed_job_aborts_every_message_as_ended() -> std::result::Result<(), TestError> {
    // No task is attempted again.
    let mut job = Job::try_new("commit-failed-job", 1)?;
    let late = job
        .report((0, 0, 0), TaskState::Succeeded, vec![message(1, "s0p0")])
        .await;
    assert!(!late);
    let late = job
        .report((0, 1, 0), TaskState::Failed, vec![message(1, "s0p1")])
        .await;
    assert!(!late);
    assert_eq!(job.status(), "FAILED");
    settle().await;
    assert_eq!(job.calls.take(), vec![]);

    job.end(JobOutputOutcome::Failed).await?;
    assert_eq!(job.status(), "FAILED");
    assert_eq!(job.calls.take(), vec![abort(1, &["s0p0", "s0p1"], true)]);
    Ok(())
}

/// The output of a job fails or is dropped by the client while the tasks run
/// and after all tasks have succeeded.
#[tokio::test]
async fn job_whose_output_has_not_completed_aborts_every_message_as_ended()
-> std::result::Result<(), TestError> {
    for (outcome, status) in [
        (JobOutputOutcome::Canceled, "CANCELED"),
        (JobOutputOutcome::Failed, "FAILED"),
    ] {
        for draining in [false, true] {
            let mut job = Job::try_new("commit-output-not-completed", 4)?;
            let payloads = if draining {
                let payloads = job.succeed_all(0).await;
                assert_eq!(job.status(), "DRAINING");
                payloads
            } else {
                let late = job
                    .report((0, 0, 0), TaskState::Succeeded, vec![message(1, "s0p0")])
                    .await;
                assert!(!late);
                assert_eq!(job.status(), "RUNNING");
                vec!["s0p0".to_string()]
            };
            job.end(outcome).await?;
            assert_eq!(job.status(), status);
            assert_eq!(job.calls.take(), vec![abort(1, &strs(&payloads), true)]);
        }
    }
    Ok(())
}

/// The abort of a job that has ended removes what no task has reported,
/// so it runs also when no task has reported anything.
#[tokio::test]
async fn job_without_messages_that_has_not_succeeded_is_aborted_as_ended()
-> std::result::Result<(), TestError> {
    for outcome in [JobOutputOutcome::Canceled, JobOutputOutcome::Failed] {
        let mut job = Job::try_new("commit-no-messages", 4)?;
        job.end(outcome).await?;
        assert_eq!(job.calls.take(), vec![abort(1, &[], true)]);
    }
    Ok(())
}

#[tokio::test]
async fn completed_output_of_a_job_that_has_not_succeeded_is_not_committed()
-> std::result::Result<(), TestError> {
    for failed in [false, true] {
        let mut job = Job::try_new("commit-completed-not-draining", 1)?;
        let late = job
            .report((0, 0, 0), TaskState::Succeeded, vec![message(1, "s0p0")])
            .await;
        assert!(!late);
        let mut payloads = vec!["s0p0"];
        if failed {
            let late = job
                .report((0, 1, 0), TaskState::Failed, vec![message(1, "s0p1")])
                .await;
            assert!(!late);
            payloads.push("s0p1");
            assert_eq!(job.status(), "FAILED");
        } else {
            assert_eq!(job.status(), "RUNNING");
        }
        let result = job.end(JobOutputOutcome::Completed).await;
        assert!(
            matches!(&result, Err(e) if e.to_string().contains("the job is not committed")),
            "{result:?}"
        );
        assert_eq!(job.calls.take(), vec![abort(1, &payloads, true)]);
    }
    Ok(())
}

#[tokio::test]
async fn commits_of_a_job_end_once() -> std::result::Result<(), TestError> {
    let outcomes = [
        JobOutputOutcome::Completed,
        JobOutputOutcome::Failed,
        JobOutputOutcome::Canceled,
    ];
    // A job that has succeeded.
    let mut job = Job::try_new("commit-end-twice", 4)?;
    let last = job.succeed_all(0).await;
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![abort(1, &[], false), commit(1, &strs(&last))]
    );
    for outcome in outcomes {
        job.end(outcome).await?;
        settle().await;
        assert_eq!(job.calls.take(), vec![]);
        assert_eq!(job.status(), "SUCCEEDED");
    }

    // A job that is canceled after all its tasks have succeeded.
    let mut job = Job::try_new("commit-end-twice", 4)?;
    let last = job.succeed_all(0).await;
    job.end(JobOutputOutcome::Canceled).await?;
    assert_eq!(job.calls.take(), vec![abort(1, &strs(&last), true)]);
    for outcome in outcomes {
        job.end(outcome).await?;
        settle().await;
        assert_eq!(job.calls.take(), vec![]);
        assert_eq!(job.status(), "CANCELED");
    }
    Ok(())
}

#[tokio::test]
async fn messages_that_arrive_after_the_job_has_ended_are_aborted()
-> std::result::Result<(), TestError> {
    // A job that has succeeded: an attempt that is superseded and that still
    // runs reports its files after the commit.
    let mut job = Job::try_new("commit-late-message", 4)?;
    let late = job
        .report((0, 1, 0), TaskState::Failed, vec![message(1, "s0p1a0")])
        .await;
    assert!(!late);
    let last = job.succeed_all(1).await;
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![abort(1, &["s0p1a0"], false), commit(1, &strs(&last))]
    );
    let late = job
        .report((1, 0, 0), TaskState::Canceled, vec![message(1, "s1p0a0")])
        .await;
    assert!(late);
    assert_eq!(job.calls.take(), vec![abort(1, &["s1p0a0"], false)]);
    // A message that has no content needs no abort.
    assert!(!job.report((1, 1, 0), TaskState::Canceled, vec![]).await);
    settle().await;
    assert_eq!(job.calls.take(), vec![]);

    // A job that is canceled: its tasks are canceled when the job has ended,
    // and they report their files after that.
    let mut job = Job::try_new("commit-late-message", 4)?;
    job.end(JobOutputOutcome::Canceled).await?;
    assert_eq!(job.calls.take(), vec![abort(1, &[], true)]);
    for (stage, partition) in TASKS {
        let payload = format!("s{stage}p{partition}");
        let late = job
            .report(
                (stage, partition, 0),
                TaskState::Canceled,
                vec![message(1, &payload)],
            )
            .await;
        assert!(late);
        assert_eq!(job.calls.take(), vec![abort(1, &[&payload], false)]);
    }
    Ok(())
}

fn two_commits(name: &str, errors: [Option<&str>; 2]) -> std::result::Result<Job, TestError> {
    let calls = CommitCalls::default();
    let commits = [1, 2]
        .into_iter()
        .zip(errors)
        .map(|(id, error)| {
            let commit = RecordingCommit::new(id, &calls);
            match error {
                Some(error) => commit.with_error(error),
                None => commit,
            }
        })
        .collect();
    Job::with_commits(name, 4, calls, commits)
}

/// Every task succeeds at its second attempt, and every attempt reports
/// a message for each of the two commits.
async fn run_with_two_commits(job: &mut Job) {
    let late = job
        .report(
            (0, 0, 0),
            TaskState::Failed,
            vec![message(1, "one-a0"), message(2, "two-a0")],
        )
        .await;
    assert!(!late);
    for (stage, partition) in TASKS {
        let messages = vec![
            message(2, &format!("two-s{stage}p{partition}")),
            message(1, &format!("one-s{stage}p{partition}")),
        ];
        let late = job
            .report((stage, partition, 1), TaskState::Succeeded, messages)
            .await;
        assert!(!late);
    }
    assert_eq!(job.status(), "DRAINING");
}

const ONE: [&str; 4] = ["one-s0p0", "one-s0p1", "one-s1p0", "one-s1p1"];
const TWO: [&str; 4] = ["two-s0p0", "two-s0p1", "two-s1p0", "two-s1p1"];

#[tokio::test]
async fn messages_are_given_to_the_commit_that_they_name() -> std::result::Result<(), TestError> {
    let mut job = two_commits("commit-routing", [None, None])?;
    run_with_two_commits(&mut job).await;
    // A message that names no commit of the job is given to none.
    let key = job.key((0, 0, 5));
    assert!(
        job.scheduler
            .add_commit_messages(&key, vec![message(3, "three")])
            .is_none()
    );
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(1, &["one-a0"], false),
            abort(2, &["two-a0"], false),
            commit(1, &ONE),
            commit(2, &TWO),
        ]
    );
    // A late message is aborted by its commit.
    let late = job
        .report((0, 1, 0), TaskState::Canceled, vec![message(2, "two-late")])
        .await;
    assert!(late);
    assert_eq!(
        sorted(job.calls.take()),
        sorted([abort(1, &[], false), abort(2, &["two-late"], false)])
    );

    // A job that fails.
    let mut job = two_commits("commit-routing", [None, None])?;
    run_with_two_commits(&mut job).await;
    job.end(JobOutputOutcome::Failed).await?;
    let mut one = ONE.to_vec();
    one.push("one-a0");
    let mut two = TWO.to_vec();
    two.push("two-a0");
    assert_eq!(
        job.calls.take(),
        vec![abort(1, &one, true), abort(2, &two, true)]
    );
    Ok(())
}

#[tokio::test]
async fn commit_that_fails_aborts_the_commits_after_it() -> std::result::Result<(), TestError> {
    // The first commit fails: the second is aborted and never runs.
    let mut job = two_commits("commit-failure", [Some("first commit failure"), None])?;
    run_with_two_commits(&mut job).await;
    let result = job.end(JobOutputOutcome::Completed).await;
    assert!(
        matches!(&result, Err(e) if e.to_string().contains("first commit failure")),
        "{result:?}"
    );
    assert_eq!(
        job.calls.take(),
        vec![
            abort(1, &["one-a0"], false),
            abort(2, &["two-a0"], false),
            commit(1, &ONE),
            abort(2, &TWO, true),
        ]
    );
    // The commits have ended, so nothing runs them again.
    job.end(JobOutputOutcome::Completed).await?;
    settle().await;
    assert_eq!(job.calls.take(), vec![]);

    // Both commits fail: the error of the first is returned.
    let mut job = two_commits(
        "commit-failure",
        [Some("first commit failure"), Some("second commit failure")],
    )?;
    run_with_two_commits(&mut job).await;
    let result = job.end(JobOutputOutcome::Completed).await;
    assert!(
        matches!(&result, Err(e) if e.to_string().contains("first commit failure")),
        "{result:?}"
    );

    // The second commit fails: the first has run, and the error is returned.
    let mut job = two_commits("commit-failure", [None, Some("second commit failure")])?;
    run_with_two_commits(&mut job).await;
    let result = job.end(JobOutputOutcome::Completed).await;
    assert!(
        matches!(&result, Err(e) if e.to_string().contains("second commit failure")),
        "{result:?}"
    );
    assert_eq!(
        job.calls.take(),
        vec![
            abort(1, &["one-a0"], false),
            abort(2, &["two-a0"], false),
            commit(1, &ONE),
            commit(2, &TWO),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn scheduler_that_stops_aborts_the_messages_that_it_holds()
-> std::result::Result<(), TestError> {
    for draining in [false, true] {
        let mut job = Job::try_new("commit-stop", 4)?;
        let payloads = if draining {
            job.succeed_all(0).await
        } else {
            let late = job
                .report((0, 0, 0), TaskState::Succeeded, vec![message(1, "s0p0")])
                .await;
            assert!(!late);
            vec!["s0p0".to_string()]
        };
        job.scheduler.stop();
        assert_eq!(job.status(), "CANCELED");
        settle().await;
        assert_eq!(job.calls.take(), vec![abort(1, &strs(&payloads), true)]);

        // The job has ended for its commits: the output of the job that ends
        // after that commits nothing, and a late message is aborted.
        job.end(JobOutputOutcome::Completed).await?;
        job.scheduler.stop();
        settle().await;
        assert_eq!(job.calls.take(), vec![]);
        let late = job
            .report((1, 1, 0), TaskState::Canceled, vec![message(1, "late")])
            .await;
        assert!(late);
        assert_eq!(job.calls.take(), vec![abort(1, &["late"], false)]);
    }
    Ok(())
}

#[tokio::test]
async fn scheduler_that_stops_does_not_abort_a_job_that_has_ended()
-> std::result::Result<(), TestError> {
    let mut job = Job::try_new("commit-stop-after-end", 4)?;
    let last = job.succeed_all(0).await;
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![abort(1, &[], false), commit(1, &strs(&last))]
    );
    job.scheduler.stop();
    settle().await;
    assert_eq!(job.calls.take(), vec![]);
    assert_eq!(job.status(), "SUCCEEDED");
    Ok(())
}
