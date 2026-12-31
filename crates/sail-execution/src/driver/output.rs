// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::{fmt, mem};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream::SelectAll;
use futures::{Stream, StreamExt};
use indexmap::IndexMap;
use sail_common::actor::ActorContext;
use sail_common_datafusion::catalog::TableAccessCleanup;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::session::job::QueryCancellation;
use sail_physical_plan::barrier::ConditionalCreate;
use tokio::sync::{mpsc, oneshot};

use crate::driver::{DriverActor, DriverMessage};
use crate::id::{JobId, TaskStreamKey, TaskStreamKeyDisplay};
use crate::stream::error::{TaskStreamError, TaskStreamResult};
use crate::stream::reader::TaskStreamSource;

pub struct JobOutputHandle {
    sender: mpsc::Sender<JobOutputItem>,
}

impl fmt::Debug for JobOutputHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JobOutputHandle").finish()
    }
}

impl JobOutputHandle {
    pub async fn send(self, item: JobOutputItem) {
        // We ignore the error here because it indicates that the job output
        // consumer has been dropped.
        let _ = self.sender.send(item).await;
    }
}

pub struct JobOutputManager {
    sender: mpsc::Sender<JobOutputItem>,
}

impl JobOutputManager {
    pub fn handle(&self) -> JobOutputHandle {
        JobOutputHandle {
            sender: self.sender.clone(),
        }
    }
}

pub enum JobOutputItem {
    Stream {
        key: TaskStreamKey,
        stream: TaskStreamSource,
        /// The cause of the task failures of the job so far, if the task attempt is a
        /// retry. It is the cause that the driver infers for a job that fails, which
        /// is not necessarily the failure that led to this attempt.
        retry_cause: Option<CommonErrorCause>,
    },
    Error {
        cause: CommonErrorCause,
    },
}

/// Why the job output stopped being consumed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobOutputOutcome {
    Completed,
    Failed,
    Canceled,
}

impl JobOutputItem {
    const CHANNEL_SIZE: usize = 32;
}

struct JobOutputStream {
    state: JobOutputState,
    /// Keep output history after completed streams have been removed from `SelectAll`.
    emitted: HashSet<OutputPartition>,
    /// The latest task attempt whose stream has been added for each output partition.
    latest_attempts: HashMap<OutputPartition, usize>,
    /// Aborted attempt errors observed while `Active`, cleared if a retry stream replaces
    /// that partition or surfaced when `receiver` closes into `Draining` without replacement.
    aborted: IndexMap<OutputPartition, TaskStreamError>,
}

impl JobOutputStream {
    fn new(receiver: mpsc::Receiver<JobOutputItem>) -> Self {
        Self {
            state: JobOutputState::Active {
                receiver,
                inner: Box::pin(SelectAll::new()),
            },
            emitted: HashSet::new(),
            latest_attempts: HashMap::new(),
            aborted: IndexMap::new(),
        }
    }
}

fn run_access_cleanups(cleanups: &[TableAccessCleanup]) {
    for cleanup in cleanups {
        cleanup.run_now();
    }
}

pub fn build_job_output(
    ctx: &mut ActorContext<DriverActor>,
    job_id: JobId,
    schema: SchemaRef,
    shutdown: Arc<QueryCancellation>,
    access_cleanups: Vec<TableAccessCleanup>,
    create: Option<(ConditionalCreate, Arc<TaskContext>)>,
) -> (JobOutputManager, SendableRecordBatchStream) {
    let (sender, receiver) = mpsc::channel(JobOutputItem::CHANNEL_SIZE);
    let (tx, mut rx) = mpsc::channel(1);
    let handle = ctx.handle().clone();
    // Only the first poll of an admitted job may start the catalog mutation.
    let (mut start, prepare) = match create {
        Some((create, context)) => {
            let (start, ready) = oneshot::channel();
            (Some(start), Some((ready, create, context)))
        }
        None => (None, None),
    };
    let result = futures::stream::poll_fn(move |cx| {
        if let Some(start) = start.take() {
            let _ = start.send(());
        }
        rx.poll_recv(cx)
    });
    // A paused consumer must see the driver cancellation when it resumes.
    let result = shutdown.clone().cancel_stream(result, || {
        datafusion::common::exec_err!("query cancelled because the driver is shutting down")
    });
    ctx.spawn(async move {
        let outcome = tokio::select! {
            biased;
            () = shutdown.cancelled() => {
                run_access_cleanups(&access_cleanups);
                return;
            }
            outcome = async {
                if let Some((ready, create, context)) = prepare {
                    if let Some(outcome) = run_conditional_create(
                        ready, create, context, &tx, &access_cleanups,
                    ).await {
                        return outcome;
                    }
                    let _ = handle.send(DriverMessage::ConditionalTableCreated { job_id }).await;
                }
                forward_job_output(JobOutputStream::new(receiver), &tx, &access_cleanups).await
            } => outcome,
        };
        // Output errors and consumer cancellation can precede terminal task updates.
        // Tell the scheduler why output ended so cleanup records the correct job status.
        // Keep `tx` alive until cleanup has been sent, before signaling EOF to the client.
        let _ = handle
            .send(DriverMessage::CleanUpJob { job_id, outcome })
            .await;
    });
    (
        JobOutputManager { sender },
        Box::pin(RecordBatchStreamAdapter::new(schema, result)),
    )
}

/// A terminal outcome skips every stage of the admitted job.
async fn run_conditional_create(
    ready: oneshot::Receiver<()>,
    create: ConditionalCreate,
    context: Arc<TaskContext>,
    sender: &mpsc::Sender<Result<RecordBatch>>,
    access_cleanups: &[TableAccessCleanup],
) -> Option<JobOutputOutcome> {
    if ready.await.is_err() {
        run_access_cleanups(access_cleanups);
        return Some(JobOutputOutcome::Canceled);
    }
    let created = tokio::select! {
        biased;
        _ = sender.closed() => {
            run_access_cleanups(access_cleanups);
            return Some(JobOutputOutcome::Canceled);
        }
        created = create.execute(context) => created,
    };
    match created {
        Ok(true) => None,
        Ok(false) => {
            run_access_cleanups(access_cleanups);
            Some(JobOutputOutcome::Completed)
        }
        Err(error) => {
            run_access_cleanups(access_cleanups);
            let _ = sender.send(Err(error)).await;
            Some(JobOutputOutcome::Failed)
        }
    }
}

async fn forward_job_output(
    mut stream: JobOutputStream,
    sender: &mpsc::Sender<Result<RecordBatch>>,
    access_cleanups: &[TableAccessCleanup],
) -> JobOutputOutcome {
    loop {
        let next = tokio::select! {
            biased;
            x = stream.next() => x,
            _ = sender.closed() => {
                run_access_cleanups(access_cleanups);
                return JobOutputOutcome::Canceled;
            }
        };
        let Some(batch) = next else {
            run_access_cleanups(access_cleanups);
            return JobOutputOutcome::Completed;
        };
        // Preserve an observed failure even if the consumer disconnects before
        // receiving the error. No more output can be delivered after a failure.
        let failed = batch.is_err();
        if failed {
            run_access_cleanups(access_cleanups);
        }
        let sent = sender.send(batch).await.is_ok();
        if failed {
            return JobOutputOutcome::Failed;
        }
        if !sent {
            run_access_cleanups(access_cleanups);
            return JobOutputOutcome::Canceled;
        }
    }
}

enum JobOutputState {
    Active {
        receiver: mpsc::Receiver<JobOutputItem>,
        inner: Pin<Box<SelectAll<TaskStreamWrapper>>>,
    },
    Draining {
        inner: Pin<Box<SelectAll<TaskStreamWrapper>>>,
    },
    Modifying,
    Completed,
    Failed,
}

// If the task fails, the consumer of the job output will receive an error
// from either the stream ("data plane") or the fail action ("control plane").
// We cannot guarantee which error will be received. Fortunately, the error
// will appear to be the same to the consumer, since they are standardized
// via `CommonErrorCause`.

impl Stream for JobOutputStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let state = mem::replace(&mut self.state, JobOutputState::Modifying);
        match state {
            JobOutputState::Active {
                mut receiver,
                mut inner,
            } => match receiver.poll_recv(cx) {
                Poll::Pending => {
                    self.state = JobOutputState::Active { receiver, inner };
                }
                Poll::Ready(Some(JobOutputItem::Error { cause })) => {
                    self.state = JobOutputState::Failed;
                    return Poll::Ready(Some(Err(DataFusionError::External(Box::new(
                        TaskStreamError::from(cause),
                    )))));
                }
                Poll::Ready(Some(JobOutputItem::Stream {
                    key,
                    stream,
                    retry_cause,
                })) => {
                    let partition = OutputPartition::from(&key);
                    // The driver sends each stream from its own task, so the stream of an
                    // earlier attempt can arrive after the stream of a later attempt, even
                    // after the later attempt has produced output. It is never read.
                    let superseded = self
                        .latest_attempts
                        .get(&partition)
                        .is_some_and(|latest| *latest > key.attempt);
                    if !superseded && self.emitted.contains(&partition) {
                        self.state = JobOutputState::Failed;
                        // The output of the earlier attempt cannot be taken back, so the
                        // job fails with the cause of its task failures so far.
                        let error = match retry_cause {
                            Some(cause) => TaskStreamError::from(cause),
                            None => TaskStreamError::Unknown(format!(
                                "cannot add stream for {}: a different attempt has already produced job output",
                                TaskStreamKeyDisplay(&key)
                            )),
                        };
                        return Poll::Ready(Some(Err(DataFusionError::External(Box::new(error)))));
                    }
                    if !superseded {
                        self.latest_attempts.insert(partition, key.attempt);
                        self.aborted.shift_remove(&partition);
                        inner.iter_mut().for_each(|s| s.mute_if_needed(&key));
                        inner.push(TaskStreamWrapper::new(key, stream));
                    }
                    self.state = JobOutputState::Active { receiver, inner };
                    // Receiving an item does not register the receiver's waker. Even if
                    // the new stream is immediately empty, poll again for queued items
                    // or channel closure before waiting for further notifications.
                    cx.waker().wake_by_ref();
                }
                Poll::Ready(None) => {
                    if let Some(error) = mem::take(&mut self.aborted).into_values().next() {
                        self.state = JobOutputState::Failed;
                        return Poll::Ready(Some(Err(DataFusionError::External(Box::new(error)))));
                    }
                    self.state = JobOutputState::Draining { inner };
                }
            },
            _ => {
                self.state = state;
            }
        }
        let poll = match &mut self.state {
            JobOutputState::Active { inner, receiver: _ } => {
                match inner.as_mut().poll_next(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(None) => {
                        // We return pending even if all the existing streams are done,
                        // because new streams may still be added.
                        Poll::Pending
                    }
                    Poll::Ready(Some((partition, Err(error @ TaskStreamError::Aborted(_))))) => {
                        // A canceled or failed task attempt aborts its stream before the
                        // scheduler sends either the retry stream or `JobOutputItem::Error`.
                        self.aborted.insert(partition, error);
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    Poll::Ready(Some((partition, result))) => {
                        if result.is_err() {
                            self.state = JobOutputState::Failed;
                        }
                        Poll::Ready(Some((partition, result)))
                    }
                }
            }
            JobOutputState::Modifying => Poll::Pending,
            JobOutputState::Draining { inner } => match inner.as_mut().poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => {
                    self.state = JobOutputState::Completed;
                    Poll::Ready(None)
                }
                Poll::Ready(Some((partition, result))) => {
                    if result.is_err() {
                        self.state = JobOutputState::Failed;
                    }
                    Poll::Ready(Some((partition, result)))
                }
            },
            JobOutputState::Completed | JobOutputState::Failed => Poll::Ready(None),
        };
        poll.map(|item| {
            item.map(|(partition, result)| {
                if result.as_ref().is_ok_and(|batch| batch.num_rows() > 0) {
                    self.emitted.insert(partition);
                }
                result.map_err(|e| DataFusionError::External(Box::new(e)))
            })
        })
    }
}

/// Identifies an output channel across task attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct OutputPartition {
    job_id: JobId,
    stage: usize,
    partition: usize,
    channel: usize,
}

impl From<&TaskStreamKey> for OutputPartition {
    fn from(key: &TaskStreamKey) -> Self {
        Self {
            job_id: key.job_id,
            stage: key.stage,
            partition: key.partition,
            channel: key.channel,
        }
    }
}

struct TaskStreamWrapper {
    key: TaskStreamKey,
    inner: Option<TaskStreamSource>,
    /// The waker of the last poll that returned pending.
    waker: Option<Waker>,
}

impl TaskStreamWrapper {
    fn new(key: TaskStreamKey, inner: TaskStreamSource) -> Self {
        Self {
            key,
            inner: Some(inner),
            waker: None,
        }
    }

    fn mute_if_needed(&mut self, key: &TaskStreamKey) {
        if self.key.job_id == key.job_id
            && self.key.stage == key.stage
            && self.key.partition == key.partition
            && self.key.channel == key.channel
            && self.key.attempt < key.attempt
        {
            self.inner = None;
            // `SelectAll` polls the wrapper again only when it is woken, and the waker
            // was registered with the inner stream that has just been dropped.
            // Wake it so that the wrapper ends and is removed from `SelectAll`.
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }
        }
    }
}

impl Stream for TaskStreamWrapper {
    type Item = (OutputPartition, TaskStreamResult<RecordBatch>);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(inner) = &mut self.inner else {
            return Poll::Ready(None);
        };
        let poll = inner.as_mut().poll_next(cx);
        if poll.is_pending() {
            if !self
                .waker
                .as_ref()
                .is_some_and(|waker| waker.will_wake(cx.waker()))
            {
                self.waker = Some(cx.waker().clone());
            }
        } else {
            self.waker = None;
            if matches!(&poll, Poll::Ready(None | Some(Err(_)))) {
                self.inner = None;
            }
        }
        poll.map(|item| item.map(|result| (OutputPartition::from(&self.key), result)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{ArrayRef, Int32Array};
    use futures::task::{ArcWake, waker};

    use super::*;
    use crate::driver::job_scheduler::JobState;

    #[derive(Default)]
    struct WakeCounter(AtomicUsize);

    impl ArcWake for WakeCounter {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn empty_stream_does_not_hide_channel_closure() {
        let (sender, receiver) = mpsc::channel(2);
        assert!(sender.try_send(empty_stream()).is_ok());
        drop(sender);
        let mut output = JobOutputStream::new(receiver);
        let counter = Arc::new(WakeCounter::default());
        let waker = waker(counter.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(counter.0.load(Ordering::Relaxed) > 0);
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn empty_stream_does_not_hide_queued_failure() {
        let (sender, receiver) = mpsc::channel(2);
        assert!(sender.try_send(empty_stream()).is_ok());
        assert!(
            sender
                .try_send(JobOutputItem::Error {
                    cause: CommonErrorCause::Execution("test failure".to_string()),
                })
                .is_ok()
        );
        let mut output = JobOutputStream::new(receiver);
        let counter = Arc::new(WakeCounter::default());
        let waker = waker(counter.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(counter.0.load(Ordering::Relaxed) > 0);
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Err(_)))
        ));
    }

    #[test]
    fn completed_attempt_output_rejects_retry() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(1);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch
        ));

        // Poll through EOF so the first attempt's wrapper is removed before retrying.
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(matches!(
            &output.state,
            JobOutputState::Active { inner, .. } if inner.is_empty()
        ));

        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch)])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Err(error))) if error.to_string().contains(
                "a different attempt has already produced job output"
            )
        ));
        Ok(())
    }

    #[test]
    fn completed_attempt_output_fails_retry_with_its_cause() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(1);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch
        ));
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());

        // The retry cannot replace the output, so the job fails with the task failure
        // that the retry carries.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch)])),
                    retry_cause: Some(CommonErrorCause::Execution(
                        "forced task failure".to_string(),
                    )),
                })
                .is_ok()
        );
        let Poll::Ready(Some(Err(error))) = Pin::new(&mut output).poll_next(&mut cx) else {
            return Err(DataFusionError::Internal(
                "the retry must fail the job output".to_string(),
            ));
        };
        let message = error.to_string();
        assert!(message.contains("forced task failure"), "{message}");
        assert!(!message.contains("a different attempt"), "{message}");
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        Ok(())
    }

    #[test]
    fn retry_replaces_attempt_without_output() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(2);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // The first attempt has not produced any output when the retry arrives, so the
        // retry replaces it whether or not it carries a cause.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::pending()),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: Some(CommonErrorCause::Execution(
                        "forced task failure".to_string(),
                    )),
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch
        ));
        Ok(())
    }

    #[test]
    fn retry_of_pending_attempt_does_not_keep_output_open() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(2);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // The first attempt's stream is pending when the retry replaces it,
        // and it is never woken again.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::pending()),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: None,
                })
                .is_ok()
        );
        drop(sender);
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch
        ));

        // The output ends once the retry has ended and no more streams can be added.
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(&output.state, JobOutputState::Completed));
        Ok(())
    }

    #[test]
    fn late_stream_of_earlier_attempt_does_not_replace_retry() -> Result<()> {
        let batch = |value| {
            RecordBatch::try_from_iter([(
                "value",
                Arc::new(Int32Array::from(vec![value])) as ArrayRef,
            )])
        };
        let (sender, receiver) = mpsc::channel(2);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let (retry, retry_stream) = futures::channel::mpsc::unbounded();

        // The retry's stream arrives first, before the retry has produced output.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(retry_stream),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        // The stream of the earlier attempt arrives late, with output of its own.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Ok(batch(7)?)])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        drop(sender);

        // Only the retry's output is returned.
        assert!(retry.unbounded_send(Ok(batch(42)?)).is_ok());
        drop(retry);
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch(42)?
        ));
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        Ok(())
    }

    #[test]
    fn late_stream_of_earlier_attempt_is_ignored_after_retry_output() -> Result<()> {
        let batch = |value| {
            RecordBatch::try_from_iter([(
                "value",
                Arc::new(Int32Array::from(vec![value])) as ArrayRef,
            )])
        };
        let (sender, receiver) = mpsc::channel(2);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let (retry, retry_stream) = futures::channel::mpsc::unbounded();

        // The retry's stream arrives first and produces output.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(retry_stream),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(retry.unbounded_send(Ok(batch(42)?)).is_ok());
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch(42)?
        ));
        // The stream of the earlier attempt arrives after that output. It is ignored
        // rather than failing the job as a conflicting attempt.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Ok(batch(7)?)])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        drop(sender);

        assert!(retry.unbounded_send(Ok(batch(43)?)).is_ok());
        drop(retry);
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch(43)?
        ));
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(&output.state, JobOutputState::Completed));
        Ok(())
    }

    #[tokio::test]
    async fn output_conflict_fails_running_and_draining_jobs() {
        for disconnected in [false, true] {
            for mut state in active_job_states() {
                let (sender, receiver) = mpsc::channel(1);
                let key = TaskStreamKey {
                    attempt: 1,
                    ..stream_key()
                };
                let mut stream = JobOutputStream::new(receiver);
                // An earlier attempt has already emitted output for this partition.
                stream.emitted.insert(OutputPartition::from(&key));
                assert!(
                    sender
                        .try_send(JobOutputItem::Stream {
                            key,
                            stream: Box::pin(futures::stream::empty()),
                            retry_cause: None,
                        })
                        .is_ok()
                );
                let (tx, mut rx) = mpsc::channel(1);
                if disconnected {
                    rx.close();
                }

                let outcome = forward_job_output(stream, &tx, &[]).await;
                state.finish_output(outcome);

                assert_eq!(outcome, JobOutputOutcome::Failed);
                assert_eq!(state.status(), "FAILED");
                if !disconnected {
                    assert!(matches!(
                        rx.recv().await,
                        Some(Err(error)) if error.to_string().contains(
                            "a different attempt has already produced job output"
                        )
                    ));
                }
            }
        }
    }

    #[tokio::test]
    async fn task_stream_error_fails_running_and_draining_jobs() {
        for mut state in active_job_states() {
            let (sender, receiver) = mpsc::channel(1);
            assert!(
                sender
                    .try_send(JobOutputItem::Stream {
                        key: stream_key(),
                        stream: Box::pin(futures::stream::iter([Err(TaskStreamError::Unknown(
                            "test stream failure".to_string(),
                        ))])),
                        retry_cause: None,
                    })
                    .is_ok()
            );
            let (tx, mut rx) = mpsc::channel(1);

            let outcome = forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await;
            state.finish_output(outcome);

            assert_eq!(state.status(), "FAILED");
            assert!(matches!(
                rx.recv().await,
                Some(Err(error)) if error.to_string().contains("test stream failure")
            ));
        }
    }

    #[tokio::test]
    async fn consumer_disconnection_cancels_running_and_draining_jobs() {
        for mut state in active_job_states() {
            let (_sender, receiver) = mpsc::channel(1);
            let (tx, rx) = mpsc::channel(1);
            drop(rx);

            let outcome = forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await;
            state.finish_output(outcome);

            assert_eq!(outcome, JobOutputOutcome::Canceled);
            assert_eq!(state.status(), "CANCELED");
        }
    }

    #[tokio::test]
    async fn drained_output_completes_job() {
        let (sender, receiver) = mpsc::channel(1);
        drop(sender);
        let (tx, _rx) = mpsc::channel(1);
        let mut state = JobState::Draining;

        let outcome = forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await;
        state.finish_output(outcome);

        assert_eq!(outcome, JobOutputOutcome::Completed);
        assert_eq!(state.status(), "SUCCEEDED");
    }

    #[test]
    fn output_cleanup_preserves_terminal_job_states() {
        for mut state in [JobState::Failed, JobState::Canceled, JobState::Succeeded] {
            let status = state.status();
            for outcome in [
                JobOutputOutcome::Completed,
                JobOutputOutcome::Failed,
                JobOutputOutcome::Canceled,
            ] {
                state.finish_output(outcome);
                assert_eq!(state.status(), status);
            }
        }
    }

    #[tokio::test]
    async fn aborted_stream_is_muted_while_active_and_allows_retry_or_scheduler_error() -> Result<()>
    {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;

        // 1. Attempt 0 aborts while `Active`, followed by succeeding Attempt 1 + channel close.
        let (sender, receiver) = mpsc::channel(4);
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::aborted(None))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        let (tx, mut rx) = mpsc::channel(2);
        let forward = tokio::spawn(async move {
            forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await
        });
        tokio::task::yield_now().await;
        assert!(!forward.is_finished());

        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: Some(CommonErrorCause::Execution("worker restarted".into())),
                })
                .is_ok()
        );
        drop(sender);
        assert_eq!(rx.recv().await.transpose()?, Some(batch));
        assert_eq!(
            forward
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            JobOutputOutcome::Completed
        );

        // 2. Attempt 0 aborts while `Active`, followed by `JobOutputItem::Error` from scheduler.
        let (sender, receiver) = mpsc::channel(4);
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::aborted(None))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(
            sender
                .try_send(JobOutputItem::Error {
                    cause: CommonErrorCause::Execution("permanent producer error".into()),
                })
                .is_ok()
        );
        let (tx, mut rx) = mpsc::channel(2);
        let outcome = forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await;
        assert_eq!(outcome, JobOutputOutcome::Failed);
        assert!(matches!(
            rx.recv().await,
            Some(Err(err)) if err.to_string().contains("permanent producer error")
        ));
        Ok(())
    }

    #[tokio::test]
    async fn aborted_stream_fails_draining_job() {
        let (sender, receiver) = mpsc::channel(2);
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::aborted(None))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        drop(sender);
        let (tx, mut rx) = mpsc::channel(2);
        let outcome = forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await;
        assert_eq!(outcome, JobOutputOutcome::Failed);
        assert!(matches!(
            rx.recv().await,
            Some(Err(err)) if err.to_string().contains("task stream aborted")
        ));
    }

    #[tokio::test]
    async fn late_superseded_attempt_does_not_clear_retry_abort() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![7])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(4);
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::aborted(None))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        let (tx, mut rx) = mpsc::channel(2);
        let forward = tokio::spawn(async move {
            forward_job_output(JobOutputStream::new(receiver), &tx, &[]).await
        });
        tokio::task::yield_now().await;
        assert!(!forward.is_finished());

        // Late Attempt 0 arrives after Attempt 1 aborted. It must be ignored and must not
        // clear the recorded abort for this partition.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Ok(batch)])),
                    retry_cause: None,
                })
                .is_ok()
        );
        drop(sender);

        let outcome = forward
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        assert_eq!(outcome, JobOutputOutcome::Failed);
        assert!(matches!(
            rx.recv().await,
            Some(Err(err)) if err.to_string().contains("task stream aborted")
        ));
        Ok(())
    }

    #[test]
    fn retry_chain_with_pending_and_aborted_attempts_completes() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(4);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Attempt 0 is pending and registers its waker with SelectAll.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::pending()),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());

        // Attempt 1 replaces pending Attempt 0 and immediately aborts.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::aborted(None))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(
            output
                .aborted
                .contains_key(&OutputPartition::from(&stream_key()))
        );

        // Attempt 2 replaces aborted Attempt 1 and produces the batch.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 2,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: None,
                })
                .is_ok()
        );
        drop(sender);

        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch
        ));
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(&output.state, JobOutputState::Completed));
        Ok(())
    }

    #[test]
    fn remote_stream_aborted_from_extend_job_output_buffers_until_retry() -> Result<()> {
        use sail_common_datafusion::error::RemoteError;

        use crate::error::ExecutionError;

        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![7])) as ArrayRef,
        )])?;
        let (sender, receiver) = mpsc::channel(4);
        let mut output = JobOutputStream::new(receiver);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Simulate `ExtendJobOutput` / `WorkerPool::fetch_task_streams` mapping an upfront
        // `ExecutionError::RemoteError(StreamAborted)` via `TaskStreamError::from`.
        let remote_aborted = ExecutionError::RemoteError(RemoteError {
            cause: CommonErrorCause::StreamAborted(Some(Box::new(CommonErrorCause::Execution(
                "upstream aborted".into(),
            )))),
        });
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::from(
                        remote_aborted,
                    ))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        assert!(Pin::new(&mut output).poll_next(&mut cx).is_pending());
        assert!(
            output
                .aborted
                .contains_key(&OutputPartition::from(&stream_key()))
        );

        // Attempt 1 replaces the buffered abort and delivers the batch cleanly.
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: None,
                })
                .is_ok()
        );
        drop(sender);

        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(Some(Ok(actual))) if actual == batch
        ));
        assert!(matches!(
            Pin::new(&mut output).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(&output.state, JobOutputState::Completed));
        Ok(())
    }

    #[tokio::test]
    async fn access_cleanups_wait_through_retry_abort_until_completion() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?;
        let cleanups_run = Arc::new(AtomicUsize::new(0));
        let cleanups_run_clone = Arc::clone(&cleanups_run);
        let cleanups = vec![TableAccessCleanup::new(move || {
            cleanups_run_clone.fetch_add(1, Ordering::SeqCst);
        })];

        let (sender, receiver) = mpsc::channel(4);
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::aborted(None))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        let (tx, mut rx) = mpsc::channel(2);
        let forward = tokio::spawn(async move {
            forward_job_output(JobOutputStream::new(receiver), &tx, &cleanups).await
        });
        tokio::task::yield_now().await;
        assert!(!forward.is_finished());
        // Retryable abort must NOT trigger access cleanup before retry attempt runs.
        assert_eq!(cleanups_run.load(Ordering::SeqCst), 0);

        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: TaskStreamKey {
                        attempt: 1,
                        ..stream_key()
                    },
                    stream: Box::pin(futures::stream::iter([Ok(batch.clone())])),
                    retry_cause: Some(CommonErrorCause::Execution("transient failure".into())),
                })
                .is_ok()
        );
        assert_eq!(rx.recv().await.transpose()?, Some(batch));
        assert_eq!(cleanups_run.load(Ordering::SeqCst), 0);

        drop(sender);
        assert_eq!(
            forward
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            JobOutputOutcome::Completed
        );
        assert_eq!(cleanups_run.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn access_cleanups_run_before_consumer_receives_terminal_error() -> Result<()> {
        let cleanups_run = Arc::new(AtomicUsize::new(0));
        let cleanups_run_clone = Arc::clone(&cleanups_run);
        let cleanups = vec![TableAccessCleanup::new(move || {
            cleanups_run_clone.fetch_add(1, Ordering::SeqCst);
        })];

        let (sender, receiver) = mpsc::channel(2);
        assert!(
            sender
                .try_send(JobOutputItem::Stream {
                    key: stream_key(),
                    stream: Box::pin(futures::stream::iter([Err(TaskStreamError::Unknown(
                        "terminal failure".to_string(),
                    ))])),
                    retry_cause: None,
                })
                .is_ok()
        );
        let (tx, mut rx) = mpsc::channel(1);
        let forward = tokio::spawn(async move {
            forward_job_output(JobOutputStream::new(receiver), &tx, &cleanups).await
        });

        let received = rx.recv().await;
        // Cleanup must have already executed before the error reaches the consumer.
        assert_eq!(cleanups_run.load(Ordering::SeqCst), 1);
        assert!(matches!(
            received,
            Some(Err(err)) if err.to_string().contains("terminal failure")
        ));
        assert_eq!(
            forward
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            JobOutputOutcome::Failed
        );
        Ok(())
    }

    #[tokio::test]
    async fn access_cleanups_run_on_early_consumer_drop() -> Result<()> {
        let cleanups_run = Arc::new(AtomicUsize::new(0));
        let cleanups_run_clone = Arc::clone(&cleanups_run);
        let cleanups = vec![TableAccessCleanup::new(move || {
            cleanups_run_clone.fetch_add(1, Ordering::SeqCst);
        })];

        let (_sender, receiver) = mpsc::channel(1);
        let (tx, rx) = mpsc::channel(1);
        let forward = tokio::spawn(async move {
            forward_job_output(JobOutputStream::new(receiver), &tx, &cleanups).await
        });
        tokio::task::yield_now().await;
        assert_eq!(cleanups_run.load(Ordering::SeqCst), 0);

        drop(rx);
        assert_eq!(
            forward
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
            JobOutputOutcome::Canceled
        );
        assert_eq!(cleanups_run.load(Ordering::SeqCst), 1);
        Ok(())
    }

    fn active_job_states() -> [JobState; 2] {
        let (sender, _receiver) = mpsc::channel(1);
        [
            JobState::Running {
                output: JobOutputManager { sender },
            },
            JobState::Draining,
        ]
    }

    fn empty_stream() -> JobOutputItem {
        JobOutputItem::Stream {
            key: stream_key(),
            stream: Box::pin(futures::stream::empty()),
            retry_cause: None,
        }
    }

    fn stream_key() -> TaskStreamKey {
        TaskStreamKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
            channel: 0,
        }
    }
}
