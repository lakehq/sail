// SPDX-License-Identifier: Apache-2.0

//! Tests of the commit of a job: which commit messages of the task attempts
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
use sail_common::config::{AppConfig, ShuffleBackend, SystemCatalogStore};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::extension::JobCommit;
use sail_telemetry::events::SystemEventReporter;
use tokio::sync::Semaphore;

use super::core::tests::event_reporter;
use super::{JobScheduler, JobSchedulerOptions, TaskState};
use crate::driver::output::JobOutputOutcome;
use crate::driver::{DriverActor, DriverComponents, DriverOptions};
use crate::error::ExecutionResult;
use crate::id::{DriverId, JobId, TaskKey, WorkerId};
use crate::worker_manager::{WorkerLaunchOptions, WorkerManager};

pub(crate) type TestError = Box<dyn std::error::Error>;

/// A call of a commit of a job. The payloads are sorted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CommitCall {
    Commit { payloads: Vec<String> },
    Abort { payloads: Vec<String>, ended: bool },
}

pub(crate) fn commit(payloads: &[&str]) -> CommitCall {
    CommitCall::Commit {
        payloads: sorted(payloads.iter().map(|x| x.to_string())),
    }
}

pub(crate) fn abort(payloads: &[&str], ended: bool) -> CommitCall {
    CommitCall::Abort {
        payloads: sorted(payloads.iter().map(|x| x.to_string())),
        ended,
    }
}

fn sorted<T: Ord>(items: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut items: Vec<_> = items.into_iter().collect();
    items.sort();
    items
}

/// The calls of the commit of a job, in the order in which their work has run.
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
    /// The error of the commit, if the commit fails.
    error: Option<String>,
    /// The panic message of the commit, if the commit panics.
    panic: Option<String>,
    /// The commit ends when it has a permit, if this is set.
    gate: Option<Arc<Semaphore>>,
    calls: CommitCalls,
}

impl RecordingCommit {
    pub(crate) fn new(calls: &CommitCalls) -> Self {
        Self {
            error: None,
            panic: None,
            gate: None,
            calls: calls.clone(),
        }
    }

    pub(crate) fn with_error(mut self, error: &str) -> Self {
        self.error = Some(error.to_string());
        self
    }

    pub(crate) fn with_panic(mut self, panic: &str) -> Self {
        self.panic = Some(panic.to_string());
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
    fn commit(&self, messages: Vec<Vec<u8>>) -> BoxFuture<'static, Result<()>> {
        let calls = self.calls.clone();
        let (error, panic, gate) = (self.error.clone(), self.panic.clone(), self.gate.clone());
        async move {
            calls.record(CommitCall::Commit {
                payloads: Self::payloads(messages),
            });
            if let Some(gate) = gate {
                let _permit = gate.acquire().await;
            }
            if let Some(panic) = panic {
                std::panic::resume_unwind(Box::new(panic));
            }
            match error {
                Some(error) => Err(DataFusionError::Execution(error)),
                None => Ok(()),
            }
        }
        .boxed()
    }

    fn abort(&self, messages: Vec<Vec<u8>>, ended: bool) -> BoxFuture<'static, ()> {
        let calls = self.calls.clone();
        async move {
            calls.record(CommitCall::Abort {
                payloads: Self::payloads(messages),
                ended,
            });
        }
        .boxed()
    }
}

pub(crate) fn message(payload: &str) -> Vec<u8> {
    payload.as_bytes().to_vec()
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
    driver_options_with_shuffle(name, task_max_attempts, None)
}

fn driver_options_with_shuffle(
    name: &str,
    task_max_attempts: usize,
    shuffle_backend: Option<ShuffleBackend>,
) -> std::result::Result<(DriverOptions, DriverComponents), TestError> {
    let mut config = AppConfig::load()?;
    config.cluster.task_max_attempts = task_max_attempts;
    if let Some(shuffle_backend) = shuffle_backend {
        config.cluster.shuffle_backend = shuffle_backend;
    }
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

/// Accepts a job of [`plan`] with the commit, which a plan gives a job only
/// through the write that it contains.
pub(crate) fn accept_job(
    scheduler: &mut JobScheduler,
    ctx: &mut ActorContext<DriverActor>,
    commit: RecordingCommit,
) -> std::result::Result<(JobId, SendableRecordBatchStream), TestError> {
    let context = Arc::new(TaskContext::default());
    let job = crate::driver::job_scheduler::PlannedJob::try_new(
        plan()?,
        crate::job_graph::JobGraphOptions {
            shuffle_backend: crate::shuffle::ShuffleBackendKind::Flight {
                compression: crate::shuffle::ShuffleCompression::None,
                connection_count: std::num::NonZeroUsize::MIN,
                initial_stream_window_size: None,
                initial_connection_window_size: None,
            },
        },
        &context,
    )?;
    let (job_id, output) = scheduler.accept_job(ctx, job, context)?;
    let job = scheduler.jobs.get_mut(&job_id).ok_or("missing job")?;
    job.commits.commit = Some(Arc::new(commit));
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
    /// Accepts a job with a commit, and creates the first attempt of each task.
    fn try_new(name: &str, task_max_attempts: usize) -> std::result::Result<Self, TestError> {
        let calls = CommitCalls::default();
        let commit = RecordingCommit::new(&calls);
        Self::with_commit(name, task_max_attempts, calls, commit)
    }

    fn with_commit(
        name: &str,
        task_max_attempts: usize,
        calls: CommitCalls,
        commit: RecordingCommit,
    ) -> std::result::Result<Self, TestError> {
        let (options, components) = driver_options(name, task_max_attempts)?;
        let mut scheduler = JobScheduler::new(
            JobSchedulerOptions::from(&options),
            components.event_reporter.clone(),
        );
        let mut system = ActorSystem::new();
        let driver = system.spawn::<DriverActor>((options, components));
        let mut ctx = ActorContext::new(&driver);
        let (job_id, output) = accept_job(&mut scheduler, &mut ctx, commit)?;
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
    /// were aborted since the commit of the job has ended.
    async fn report(
        &mut self,
        task: (usize, usize, usize),
        state: TaskState,
        messages: Vec<Vec<u8>>,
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
            let messages = vec![message(&payload)];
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

pub(crate) fn strs(payloads: &[String]) -> Vec<&str> {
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
        let messages = payloads.iter().map(|x| message(x)).collect();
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
            abort(&[], false),
            commit(&["s0p0", "s0p1-x", "s0p1-y", "s1p1"]),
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
        .report((0, 0, 0), TaskState::Succeeded, vec![message("s0p0a0")])
        .await;
    assert!(!late);
    let late = job
        .report((0, 1, 0), TaskState::Failed, vec![message("s0p1a0")])
        .await;
    assert!(!late);
    for (stage, partition) in TASKS {
        job.assert_state((stage, partition, 1), "CREATED");
    }
    // An attempt that the driver has canceled reports the files it has staged.
    job.assert_state((1, 0, 0), "CANCELED");
    let late = job
        .report((1, 0, 0), TaskState::Canceled, vec![message("s1p0a0")])
        .await;
    assert!(!late);

    let last = job.succeed_all(1).await;
    assert_eq!(job.status(), "DRAINING");
    job.end(JobOutputOutcome::Completed).await?;
    // A job that has attempted a task again can have work of an attempt
    // that has not reported, which is removed after the commit.
    assert_eq!(
        job.calls.take(),
        vec![
            abort(&["s0p0a0", "s0p1a0", "s1p0a0"], false),
            commit(&strs(&last)),
            abort(&[], true),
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
        .report((0, 1, 0), TaskState::Succeeded, vec![message("s0p1a0")])
        .await;
    assert!(!late);
    job.assert_state((0, 1, 0), "FAILED");
    let last = job.succeed_all(1).await;
    // The success of an attempt that is superseded arrives after its replacement.
    let late = job
        .report((1, 1, 0), TaskState::Succeeded, vec![message("s1p1a0")])
        .await;
    assert!(!late);

    assert_eq!(job.status(), "DRAINING");
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(&["s0p1a0", "s1p1a0"], false),
            commit(&strs(&last)),
            abort(&[], true),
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
                .add_commit_messages(&key, vec![message(payload)])
                .is_none()
        );
    }
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(&["attempt", "task", "stage"], false),
            commit(&strs(&last)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn failed_job_aborts_every_message_as_ended() -> std::result::Result<(), TestError> {
    // No task is attempted again.
    let mut job = Job::try_new("commit-failed-job", 1)?;
    let late = job
        .report((0, 0, 0), TaskState::Succeeded, vec![message("s0p0")])
        .await;
    assert!(!late);
    let late = job
        .report((0, 1, 0), TaskState::Failed, vec![message("s0p1")])
        .await;
    assert!(!late);
    assert_eq!(job.status(), "FAILED");
    settle().await;
    assert_eq!(job.calls.take(), vec![]);

    job.end(JobOutputOutcome::Failed).await?;
    assert_eq!(job.status(), "FAILED");
    assert_eq!(job.calls.take(), vec![abort(&["s0p0", "s0p1"], true)]);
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
                    .report((0, 0, 0), TaskState::Succeeded, vec![message("s0p0")])
                    .await;
                assert!(!late);
                assert_eq!(job.status(), "RUNNING");
                vec!["s0p0".to_string()]
            };
            job.end(outcome).await?;
            assert_eq!(job.status(), status);
            assert_eq!(job.calls.take(), vec![abort(&strs(&payloads), true)]);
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
        assert_eq!(job.calls.take(), vec![abort(&[], true)]);
    }
    Ok(())
}

#[tokio::test]
async fn completed_output_of_a_job_that_has_not_succeeded_is_not_committed()
-> std::result::Result<(), TestError> {
    for failed in [false, true] {
        let mut job = Job::try_new("commit-completed-not-draining", 1)?;
        let late = job
            .report((0, 0, 0), TaskState::Succeeded, vec![message("s0p0")])
            .await;
        assert!(!late);
        let mut payloads = vec!["s0p0"];
        if failed {
            let late = job
                .report((0, 1, 0), TaskState::Failed, vec![message("s0p1")])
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
        assert_eq!(job.calls.take(), vec![abort(&payloads, true)]);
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
        vec![abort(&[], false), commit(&strs(&last))]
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
    assert_eq!(job.calls.take(), vec![abort(&strs(&last), true)]);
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
        .report((0, 1, 0), TaskState::Failed, vec![message("s0p1a0")])
        .await;
    assert!(!late);
    let last = job.succeed_all(1).await;
    job.end(JobOutputOutcome::Completed).await?;
    assert_eq!(
        job.calls.take(),
        vec![
            abort(&["s0p1a0"], false),
            commit(&strs(&last)),
            abort(&[], true),
        ]
    );
    let late = job
        .report((1, 0, 0), TaskState::Canceled, vec![message("s1p0a0")])
        .await;
    assert!(late);
    assert_eq!(job.calls.take(), vec![abort(&["s1p0a0"], false)]);
    // A message that has no content needs no abort.
    assert!(!job.report((1, 1, 0), TaskState::Canceled, vec![]).await);
    settle().await;
    assert_eq!(job.calls.take(), vec![]);

    // A job that is canceled: its tasks are canceled when the job has ended,
    // and they report their files after that.
    let mut job = Job::try_new("commit-late-message", 4)?;
    job.end(JobOutputOutcome::Canceled).await?;
    assert_eq!(job.calls.take(), vec![abort(&[], true)]);
    for (stage, partition) in TASKS {
        let payload = format!("s{stage}p{partition}");
        let late = job
            .report(
                (stage, partition, 0),
                TaskState::Canceled,
                vec![message(&payload)],
            )
            .await;
        assert!(late);
        assert_eq!(job.calls.take(), vec![abort(&[&payload], false)]);
    }
    Ok(())
}

#[tokio::test]
async fn commit_that_fails_returns_its_error_and_is_not_run_again()
-> std::result::Result<(), TestError> {
    let calls = CommitCalls::default();
    let failing = RecordingCommit::new(&calls).with_error("commit failure");
    let mut job = Job::with_commit("commit-failure", 4, calls, failing)?;
    let last = job.succeed_all(0).await;
    let result = job.end(JobOutputOutcome::Completed).await;
    assert!(
        matches!(&result, Err(e) if e.to_string().contains("commit failure")),
        "{result:?}"
    );
    assert_eq!(job.status(), "FAILED");
    assert_eq!(
        job.calls.take(),
        vec![abort(&[], false), commit(&strs(&last))]
    );
    // The commit has ended, so nothing runs it again.
    job.end(JobOutputOutcome::Completed).await?;
    settle().await;
    assert_eq!(job.calls.take(), vec![]);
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
                .report((0, 0, 0), TaskState::Succeeded, vec![message("s0p0")])
                .await;
            assert!(!late);
            vec!["s0p0".to_string()]
        };
        job.scheduler.stop();
        assert_eq!(job.status(), "CANCELED");
        settle().await;
        assert_eq!(job.calls.take(), vec![abort(&strs(&payloads), true)]);

        // The job has ended for its commit: the output of the job that ends
        // after that commits nothing, and a late message is aborted.
        job.end(JobOutputOutcome::Completed).await?;
        job.scheduler.stop();
        settle().await;
        assert_eq!(job.calls.take(), vec![]);
        let late = job
            .report((1, 1, 0), TaskState::Canceled, vec![message("late")])
            .await;
        assert!(late);
        assert_eq!(job.calls.take(), vec![abort(&["late"], false)]);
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
        vec![abort(&[], false), commit(&strs(&last))]
    );
    job.scheduler.stop();
    settle().await;
    assert_eq!(job.calls.take(), vec![]);
    assert_eq!(job.status(), "SUCCEEDED");
    Ok(())
}

#[tokio::test]
async fn panicking_commit_reports_commit_state_unknown() -> std::result::Result<(), TestError> {
    let calls = CommitCalls::default();
    let panicking = RecordingCommit::new(&calls).with_panic("commit panic");
    let mut job = Job::with_commit("commit-panic", 4, calls, panicking)?;
    let last = job.succeed_all(0).await;
    let result = job.end(JobOutputOutcome::Completed).await;
    let Err(error) = result else {
        return Err("the panicking commit must fail".into());
    };
    let cause = CommonErrorCause::new::<sail_python_udf::error::PyErrExtractor>(&error);
    assert!(
        matches!(
            &cause,
            CommonErrorCause::CommitStateUnknown(m)
                if m.contains("the commit of the job has not ended")
        ),
        "{cause:?}"
    );
    assert!(!cause.is_retryable());
    assert_eq!(job.status(), "FAILED");
    assert_eq!(
        job.calls.take(),
        vec![abort(&[], false), commit(&strs(&last))]
    );
    Ok(())
}

/// For a job with a commit, output streams are attached and upstream stages are
/// cleaned up only after every task region has succeeded, so neither a
/// final-stage failure nor an upstream-stage failure after premature downstream
/// EOF can lock out retries or delete retry streams prematurely.
#[tokio::test]
async fn commit_job_defers_output_until_all_regions_succeed() -> std::result::Result<(), TestError>
{
    use datafusion::arrow::array::RecordBatch;
    use futures::TryStreamExt;

    use super::JobAction;
    use crate::driver::output::JobOutputItem;

    // Test both final-stage failure ((1, 1, 0) fails after (1, 0, 0) succeeded)
    // and multi-stage upstream failure ((0, 1, 0) fails after both final-stage
    // tasks (1, 0, 0) and (1, 1, 0) already succeeded on clean Flight EOF).
    for failing_task in [(1, 1), (0, 1)] {
        let mut job = Job::try_new("commit-defer-output", 4)?;
        for task in TASKS {
            if task == failing_task {
                continue;
            }
            let key = job.key((task.0, task.1, 0));
            job.scheduler
                .update_task(&key, TaskState::Succeeded, None, None);
            let actions = job.scheduler.refresh_job(job.job_id);
            assert!(
                !actions.iter().any(|a| {
                    matches!(
                        a,
                        JobAction::ExtendJobOutput { .. } | JobAction::CleanUpJob { .. }
                    )
                }),
                "premature ExtendJobOutput or CleanUpJob for {failing_task:?}: {actions:?}"
            );
        }
        assert_eq!(job.status(), "RUNNING");

        // Now the remaining task fails on attempt 0; the region schedules attempt 1.
        let failed = job.key((failing_task.0, failing_task.1, 0));
        let cause = CommonErrorCause::Execution("boom once".into());
        job.scheduler
            .update_task(&failed, TaskState::Failed, None, Some(cause));
        let actions = job.scheduler.refresh_job(job.job_id);
        assert!(
            !actions.iter().any(|a| {
                matches!(
                    a,
                    JobAction::ExtendJobOutput { .. } | JobAction::CleanUpJob { .. }
                )
            }),
            "unexpected ExtendJobOutput or CleanUpJob on failure: {actions:?}"
        );
        for (stage, partition) in TASKS {
            job.assert_state((stage, partition, 1), "CREATED");
        }

        // All tasks succeed on attempt 1; only the last task emits CleanUpJob(0)
        // and ExtendJobOutput.
        let mut extended = vec![];
        for (i, (stage, partition)) in TASKS.into_iter().enumerate() {
            let key = job.key((stage, partition, 1));
            assert!(
                job.scheduler
                    .add_commit_messages(&key, vec![message(&format!("s{stage}p{partition}a1"))])
                    .is_none()
            );
            job.scheduler
                .update_task(&key, TaskState::Succeeded, None, None);
            let actions = job.scheduler.refresh_job(job.job_id);
            let mut cleanups = vec![];
            let mut outputs = vec![];
            for action in actions {
                match action {
                    JobAction::CleanUpJob { stage, .. } => cleanups.push(stage),
                    JobAction::ExtendJobOutput {
                        handle,
                        key,
                        retry_cause,
                        ..
                    } => outputs.push((handle, key, retry_cause)),
                    _ => {}
                }
            }
            if i + 1 < TASKS.len() {
                assert!(cleanups.is_empty(), "{cleanups:?}");
                assert!(outputs.is_empty(), "{outputs:?}");
                assert_eq!(job.status(), "RUNNING");
            } else {
                assert_eq!(cleanups, vec![Some(0)]);
                extended = outputs;
                assert_eq!(job.status(), "DRAINING");
            }
        }
        assert_eq!(extended.len(), 2);
        for (handle, key, retry_cause) in extended {
            assert_eq!((key.stage, key.attempt), (1, 1));
            let batch = RecordBatch::try_new_with_options(
                Arc::new(Schema::empty()),
                vec![],
                &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(1)),
            )?;
            handle
                .send(JobOutputItem::Stream {
                    key,
                    stream: Box::pin(futures::stream::iter([Ok(batch)])),
                    retry_cause,
                })
                .await;
        }
        let batches: Vec<RecordBatch> = (&mut job._output).try_collect().await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }
    Ok(())
}

/// Permanent failure across attempts preserves the real user error even when
/// failures land on different partitions of stage 0 and stage 1 tasks succeed
/// with empty output before cancellation.
#[tokio::test]
async fn permanent_failure_of_a_commit_job_preserves_the_user_error()
-> std::result::Result<(), TestError> {
    use sail_common_datafusion::error::PythonErrorCause;

    use super::JobAction;

    let mut job = Job::try_new("commit-permanent-error", 4)?;
    let user_cause = CommonErrorCause::Python(PythonErrorCause {
        summary: "ValueError: permanent user error".to_string(),
        traceback: None,
    });
    let mut final_cause = None;
    for attempt in 0..4 {
        for partition in [0, 1] {
            let downstream = job.key((1, partition, attempt));
            job.scheduler
                .update_task(&downstream, TaskState::Succeeded, None, None);
            job.scheduler.refresh_job(job.job_id);
        }
        let failing = job.key((0, attempt % 2, attempt));
        job.scheduler.update_task(
            &failing,
            TaskState::Failed,
            Some("ValueError: permanent user error".into()),
            Some(user_cause.clone()),
        );
        for action in job.scheduler.refresh_job(job.job_id) {
            if let JobAction::FailJobOutput { cause, .. } = action {
                final_cause = Some(cause);
            }
        }
    }
    assert_eq!(job.status(), "FAILED");
    assert!(
        matches!(
            &final_cause,
            Some(CommonErrorCause::Python(PythonErrorCause { summary, .. }))
                if summary == "ValueError: permanent user error"
        ),
        "{final_cause:?}"
    );
    Ok(())
}

/// Under storage shuffle, Region 0 pipelines Stage 0 (`ParquetWriteExec`) into
/// blocking Stage 1 (the storage shuffle collector), which feeds pipelined
/// Region 1 consisting of Stage 2 (`FileWriteCommitExec` on the driver) and
/// Stage 3 (worker forward pass-through). If Stage 2 succeeds before Stage 3
/// fails retryably, Stage 1's storage shuffle files must remain intact until
/// Region 1 retries and succeeds in full.
#[tokio::test]
async fn storage_shuffle_commit_job_defers_stage_cleanup_until_consumer_region_succeeds()
-> std::result::Result<(), TestError> {
    use std::num::NonZeroUsize;

    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::config::TableParquetOptions;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use sail_common::config::{ShuffleCompression, StorageShuffleBackend};
    use sail_data_source::formats::parquet::writer::exec::ParquetWriteExec;
    use sail_data_source::listing::commit::FileWriteCommitExec;
    use url::Url;
    use uuid::Uuid;

    use super::JobAction;
    use crate::job_graph::{InputMode, OutputMode, TaskPlacement};

    let (options, components) = driver_options_with_shuffle(
        "storage-commit-stage-cleanup",
        4,
        Some(ShuffleBackend::Storage(StorageShuffleBackend {
            path: None,
            max_file_size: 1,
            compression: ShuffleCompression::None,
        })),
    )?;
    let shuffle_backend = options.shuffle_backend.clone();
    let mut scheduler = JobScheduler::new(
        JobSchedulerOptions::from(&options),
        components.event_reporter.clone(),
    );
    let mut system = ActorSystem::new();
    let driver = system.spawn::<DriverActor>((options, components));
    let mut ctx = ActorContext::new(&driver);

    let session = SessionContext::new();
    session.register_object_store(&Url::parse("memory://test/")?, Arc::new(InMemory::new()));
    let store_url = ObjectStoreUrl::parse("memory://test/")?;
    let write_id = Uuid::from_u128(1);
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let input = Arc::new(EmptyExec::new(schema).with_partitions(2));
    let writer: Arc<dyn ExecutionPlan> = Arc::new(ParquetWriteExec::try_new(
        input,
        store_url.clone(),
        Path::from("table"),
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
        Path::from("table"),
        write_id,
    ));

    let context = session.task_ctx();
    let job = crate::driver::job_scheduler::PlannedJob::try_new(
        plan,
        crate::job_graph::JobGraphOptions { shuffle_backend },
        &context,
    )?;
    let (job_id, _output) = scheduler.accept_job(&mut ctx, job, context)?;
    {
        let graph = &scheduler.jobs[&job_id].graph;
        assert_eq!(graph.stages().len(), 4);
        assert!(matches!(graph.stages()[0].mode, OutputMode::Pipelined));
        assert!(matches!(graph.stages()[1].mode, OutputMode::Blocking));
        assert_eq!(graph.stages()[2].placement, TaskPlacement::Driver);
        assert!(matches!(graph.stages()[2].mode, OutputMode::Pipelined));
        assert_eq!(graph.stages()[3].placement, TaskPlacement::Worker);
        assert!(
            graph.stages()[3]
                .inputs
                .iter()
                .any(|input| input.stage == 2 && matches!(input.mode, InputMode::Forward))
        );
    }

    let key = |stage, partition, attempt| TaskKey {
        job_id,
        stage,
        partition,
        attempt,
    };
    let cleanups = |actions: &[JobAction]| {
        actions
            .iter()
            .filter_map(|action| match action {
                JobAction::CleanUpJob { stage, .. } => Some(*stage),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let has_output = |actions: &[JobAction]| {
        actions
            .iter()
            .any(|action| matches!(action, JobAction::ExtendJobOutput { .. }))
    };

    // Schedule and complete Region 0 ([Stage 0, Stage 1]); Stage 0 is cleaned up once
    // Region 0 succeeds, and downstream pipelined Region 1 ([Stage 2, Stage 3]) starts.
    let actions = scheduler.refresh_job(job_id);
    assert!(cleanups(&actions).is_empty());
    assert_eq!(
        scheduler.get_task_state(&key(0, 0, 0)),
        Some(TaskState::Created)
    );
    assert_eq!(
        scheduler.get_task_state(&key(0, 1, 0)),
        Some(TaskState::Created)
    );
    assert_eq!(
        scheduler.get_task_state(&key(1, 0, 0)),
        Some(TaskState::Created)
    );
    assert_eq!(scheduler.get_task_state(&key(2, 0, 0)), None);

    scheduler.update_task(&key(0, 0, 0), TaskState::Succeeded, None, None);
    scheduler.update_task(&key(0, 1, 0), TaskState::Succeeded, None, None);
    assert!(cleanups(&scheduler.refresh_job(job_id)).is_empty());
    scheduler.update_task(&key(1, 0, 0), TaskState::Succeeded, None, None);
    let actions = scheduler.refresh_job(job_id);
    assert_eq!(cleanups(&actions), vec![Some(0)]);
    assert!(!has_output(&actions));
    assert_eq!(
        scheduler.get_task_state(&key(2, 0, 0)),
        Some(TaskState::Created)
    );
    assert_eq!(
        scheduler.get_task_state(&key(3, 0, 0)),
        Some(TaskState::Created)
    );

    // Stage 2 (`FileWriteCommitExec` on Driver) succeeds before Stage 3 finishes:
    // Stage 1's blocking storage shuffle files must NOT be cleaned up yet.
    scheduler.update_task(&key(2, 0, 0), TaskState::Succeeded, None, None);
    let actions = scheduler.refresh_job(job_id);
    assert!(cleanups(&actions).is_empty(), "{actions:?}");
    assert!(!has_output(&actions), "{actions:?}");

    // Pipelined Stage 3 fails retryably; Region 1 reschedules (2, 0, 1) and (3, 0, 1),
    // and Stage 1's storage shuffle files remain intact for (2, 0, 1) to re-read.
    scheduler.update_task(
        &key(3, 0, 0),
        TaskState::Failed,
        None,
        Some(CommonErrorCause::Execution("worker forward lost".into())),
    );
    let actions = scheduler.refresh_job(job_id);
    assert!(cleanups(&actions).is_empty(), "{actions:?}");
    assert!(!has_output(&actions), "{actions:?}");
    assert_eq!(scheduler.get_task_state(&key(0, 0, 1)), None);
    assert_eq!(scheduler.get_task_state(&key(1, 0, 1)), None);
    assert_eq!(
        scheduler.get_task_state(&key(2, 0, 1)),
        Some(TaskState::Created)
    );
    assert_eq!(
        scheduler.get_task_state(&key(3, 0, 1)),
        Some(TaskState::Created)
    );

    // Attempt 1 of Stage 2 succeeds first; cleanup still waits for Stage 3.
    scheduler.update_task(&key(2, 0, 1), TaskState::Succeeded, None, None);
    let actions = scheduler.refresh_job(job_id);
    assert!(cleanups(&actions).is_empty(), "{actions:?}");
    assert!(!has_output(&actions), "{actions:?}");

    // Attempt 1 of Stage 3 succeeds; now Region 1 reaches Succeeded, cleaning up
    // Stages 1 and 2 and attaching the commit job output.
    scheduler.update_task(&key(3, 0, 1), TaskState::Succeeded, None, None);
    let actions = scheduler.refresh_job(job_id);
    assert_eq!(cleanups(&actions), vec![Some(1), Some(2)]);
    assert!(has_output(&actions));
    assert_eq!(job_status(&scheduler, job_id), "DRAINING");
    Ok(())
}
