// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::{fmt, mem};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream::SelectAll;
use futures::{Stream, StreamExt};
use sail_common::actor::ActorContext;
use sail_common_datafusion::error::CommonErrorCause;
use sail_common_datafusion::session::job::QueryCancellation;
use tokio::sync::{mpsc, oneshot};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;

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
        }
    }
}

pub fn build_job_output(
    ctx: &mut ActorContext<DriverActor>,
    job_id: JobId,
    schema: SchemaRef,
    shutdown: Arc<QueryCancellation>,
) -> (JobOutputManager, SendableRecordBatchStream) {
    let (sender, receiver) = mpsc::channel(JobOutputItem::CHANNEL_SIZE);
    let (tx, rx) = mpsc::channel(1);
    let handle = ctx.handle().clone();
    // A paused consumer must see the driver cancellation when it resumes.
    let result = shutdown.clone().cancel_stream(ReceiverStream::new(rx), || {
        datafusion::common::exec_err!("query cancelled because the driver is shutting down")
    });
    ctx.spawn(async move {
        let outcome = tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            outcome = forward_job_output(JobOutputStream::new(receiver), &tx) => outcome,
        };
        // The commit of a job that has completed is run before the job ends,
        // so that the job has failed when it fails.
        let mut failure = None;
        if outcome == JobOutputOutcome::Completed {
            let (sender, result) = oneshot::channel();
            let _ = handle
                .send(DriverMessage::CommitJob {
                    job_id,
                    result: sender,
                })
                .await;
            failure = result
                .await
                .unwrap_or_else(|_| {
                    datafusion::common::exec_err!(
                        "the job is not committed: the driver has stopped before the job has ended"
                    )
                })
                .err();
        }
        let outcome = match failure {
            Some(_) => JobOutputOutcome::Failed,
            None => outcome,
        };
        // Output errors and consumer cancellation can precede terminal task updates.
        // Tell the scheduler why output ended so cleanup records the correct job status.
        // Keep `tx` alive until cleanup has been sent, before signaling EOF to the client.
        let _ = handle
            .send(DriverMessage::CleanUpJob { job_id, outcome })
            .await;
        // The client sees the error of the commit in place of the end of the job.
        if let Some(e) = failure {
            let _ = tx.send(Err(e)).await;
        }
    });
    (
        JobOutputManager { sender },
        Box::pin(RecordBatchStreamAdapter::new(schema, result)),
    )
}

async fn forward_job_output(
    mut stream: JobOutputStream,
    sender: &mpsc::Sender<Result<RecordBatch>>,
) -> JobOutputOutcome {
    loop {
        let next = tokio::select! {
            biased;
            x = stream.next() => x,
            _ = sender.closed() => return JobOutputOutcome::Canceled,
        };
        let Some(batch) = next else {
            return JobOutputOutcome::Completed;
        };
        // Preserve an observed failure even if the consumer disconnects before
        // receiving the error. No more output can be delivered after a failure.
        let failed = batch.is_err();
        let sent = sender.send(batch).await.is_ok();
        if failed {
            return JobOutputOutcome::Failed;
        }
        if !sent {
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
                    Poll::Ready(Some(result)) => Poll::Ready(Some(result)),
                }
            }
            JobOutputState::Modifying => Poll::Pending,
            JobOutputState::Draining { inner } => match inner.as_mut().poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => {
                    self.state = JobOutputState::Completed;
                    Poll::Ready(None)
                }
                Poll::Ready(Some(result)) => Poll::Ready(Some(result)),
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
    use sail_common::actor::ActorSystem;

    use super::*;
    use crate::driver::job_scheduler::JobState;
    use crate::driver::job_scheduler::commit_tests::driver_options;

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

                let outcome = forward_job_output(stream, &tx).await;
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

            let outcome = forward_job_output(JobOutputStream::new(receiver), &tx).await;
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

            let outcome = forward_job_output(JobOutputStream::new(receiver), &tx).await;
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

        let outcome = forward_job_output(JobOutputStream::new(receiver), &tx).await;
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

    type TestError = Box<dyn std::error::Error>;

    fn batch() -> Result<RecordBatch> {
        Ok(RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![42])) as ArrayRef,
        )])?)
    }

    /// The output of a job, as its client sees it.
    struct TestOutput {
        manager: JobOutputManager,
        stream: SendableRecordBatchStream,
        /// The work that forwards the output stops when this is dropped.
        _ctx: ActorContext<DriverActor>,
    }

    /// Returns the output of a job whose driver is running or has stopped.
    /// The driver does not have the job, so a driver that is running confirms
    /// the end of the job without an error.
    async fn job_output(
        system: &mut ActorSystem,
        name: &str,
        running: bool,
    ) -> std::result::Result<TestOutput, TestError> {
        let driver = system.spawn::<DriverActor>(driver_options(name, 4)?);
        if !running {
            let (result, stopped) = oneshot::channel();
            driver
                .send(DriverMessage::Shutdown {
                    result: Some(result),
                })
                .await
                .map_err(|_| "the driver must be running")?;
            stopped.await?;
        }
        let mut ctx = ActorContext::new(&driver);
        let schema = batch()?.schema();
        let shutdown = Arc::new(QueryCancellation::default());
        let (manager, stream) = build_job_output(&mut ctx, stream_key().job_id, schema, shutdown);
        Ok(TestOutput {
            manager,
            stream,
            _ctx: ctx,
        })
    }

    async fn with_timeout(
        test: impl Future<Output = std::result::Result<(), TestError>>,
    ) -> std::result::Result<(), TestError> {
        tokio::time::timeout(std::time::Duration::from_secs(30), test).await?
    }

    #[tokio::test]
    async fn completed_output_ends_without_an_error_when_the_driver_has_ended_the_job()
    -> std::result::Result<(), TestError> {
        with_timeout(async {
            let mut system = ActorSystem::new();
            let TestOutput {
                manager,
                stream: mut output,
                _ctx,
            } = job_output(&mut system, "output-completed", true).await?;
            let stream = JobOutputItem::Stream {
                key: stream_key(),
                stream: Box::pin(futures::stream::iter([Ok(batch()?)])),
                retry_cause: None,
            };
            manager.handle().send(stream).await;
            drop(manager);

            assert_eq!(output.next().await.transpose()?, Some(batch()?));
            assert!(output.next().await.is_none());
            Ok(())
        })
        .await
    }

    /// The client of a job whose output has completed sees the end of the job
    /// only when the driver has run the commit of the job. A driver that has
    /// stopped does not run it, so the job does not end as one that has succeeded.
    #[tokio::test]
    async fn completed_output_fails_when_the_driver_has_not_ended_the_job()
    -> std::result::Result<(), TestError> {
        with_timeout(async {
            let mut system = ActorSystem::new();
            let TestOutput {
                manager,
                stream: mut output,
                _ctx,
            } = job_output(&mut system, "output-stopped", false).await?;
            let stream = JobOutputItem::Stream {
                key: stream_key(),
                stream: Box::pin(futures::stream::iter([Ok(batch()?)])),
                retry_cause: None,
            };
            manager.handle().send(stream).await;
            drop(manager);

            assert_eq!(output.next().await.transpose()?, Some(batch()?));
            let next = output.next().await;
            assert!(
                matches!(&next, Some(Err(e)) if e.to_string().contains(
                    "the job is not committed: the driver has stopped before the job has ended"
                )),
                "{next:?}"
            );
            assert!(output.next().await.is_none());
            Ok(())
        })
        .await
    }

    /// The commit of a job whose output has failed is aborted, and its
    /// result is not a part of the output.
    #[tokio::test]
    async fn failed_output_ends_with_its_error_only() -> std::result::Result<(), TestError> {
        with_timeout(async {
            for running in [false, true] {
                let mut system = ActorSystem::new();
                let TestOutput {
                    manager,
                    stream: mut output,
                    _ctx,
                } = job_output(&mut system, "output-failed", running).await?;
                let error = JobOutputItem::Error {
                    cause: CommonErrorCause::Execution("test failure".to_string()),
                };
                manager.handle().send(error).await;
                drop(manager);

                let next = output.next().await;
                assert!(
                    matches!(&next, Some(Err(e)) if e.to_string().contains("test failure")),
                    "{next:?}"
                );
                assert!(output.next().await.is_none());
            }
            Ok(())
        })
        .await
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
