// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::SendableRecordBatchStream;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::StreamExt;
use sail_common::actor::ActorHandle;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common::telemetry::SpanAttribute;
use sail_common_datafusion::error::{CommonErrorCause, panic_message};
use sail_python_udf::error::PyErrExtractor;
use tokio::sync::oneshot;
use tokio::task::JoinError;

use crate::driver::TaskStatus;
use crate::id::{TaskKey, TaskKeyDisplay};
use crate::stream::error::TaskStreamError;
use crate::task_runner::{TaskRunnerActor, TaskRunnerMessage};

pub struct TaskMonitor {
    handle: ActorHandle<TaskRunnerActor>,
    key: TaskKey,
    stream: SendableRecordBatchStream,
    signal: oneshot::Receiver<()>,
}

impl TaskMonitor {
    pub fn new(
        handle: ActorHandle<TaskRunnerActor>,
        key: TaskKey,
        stream: SendableRecordBatchStream,
        signal: oneshot::Receiver<()>,
    ) -> Self {
        Self {
            handle,
            key,
            stream,
            signal,
        }
    }

    pub async fn supervise(self, runtime: RuntimeHandle) {
        let Self {
            handle,
            key,
            stream,
            signal,
        } = self;
        if handle.send(Self::running(key.clone())).await.is_err() {
            return;
        }
        if let Some(message) = Self::run_execution(key, stream, signal, &runtime).await {
            let _ = handle.send(message).await;
        }
    }

    async fn run_execution(
        key: TaskKey,
        stream: SendableRecordBatchStream,
        mut signal: oneshot::Receiver<()>,
        runtime: &RuntimeHandle,
    ) -> Option<TaskRunnerMessage> {
        if !matches!(signal.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
            drop(stream);
            return Some(Self::canceled(key));
        }
        // Admission now has one span per batch. Preserve task identity on the monitor
        // so preparation and execution spans can still be attributed to each attempt.
        let span = Span::enter_with_local_parent("TaskMonitor::run").with_properties(|| {
            [
                (SpanAttribute::EXECUTION_JOB_ID, key.job_id.to_string()),
                (SpanAttribute::EXECUTION_STAGE, key.stage.to_string()),
                (
                    SpanAttribute::EXECUTION_PARTITION,
                    key.partition.to_string(),
                ),
                (SpanAttribute::EXECUTION_ATTEMPT, key.attempt.to_string()),
            ]
        });
        // Keep stop-signal supervision on primary so cancellation aborts the execution
        // task even when compute is saturated, while waiting for execution to exit
        // before reporting status so late abort cleanup runs after the task drops and
        // in-flight terminal failures or panics are preserved.
        let mut execution = runtime
            .compute()
            .spawn_abortable(Self::execute(key.clone(), stream).in_span(span));
        tokio::select! {
            result = &mut execution => Self::execution_result(key, result),
            _ = signal => {
                execution.abort();
                Self::execution_result(key.clone(), execution.await)
                    .or_else(|| Some(Self::canceled(key)))
            }
        }
    }

    fn execution_result(
        key: TaskKey,
        result: Result<TaskRunnerMessage, JoinError>,
    ) -> Option<TaskRunnerMessage> {
        match result {
            Ok(message) => Some(message),
            Err(error) if error.is_cancelled() => None,
            Err(error) if error.is_panic() => {
                let message = format!(
                    "task panicked: {}",
                    panic_message(error.into_panic().as_ref())
                );
                Some(Self::status(
                    key,
                    TaskStatus::Failed,
                    Some(message.clone()),
                    Some(CommonErrorCause::Internal(message)),
                ))
            }
            Err(error) => {
                let message = format!("task monitor failed: {error}");
                Some(Self::status(
                    key,
                    TaskStatus::Failed,
                    Some(message.clone()),
                    Some(CommonErrorCause::Internal(message)),
                ))
            }
        }
    }

    /// Builds a "task is running" status message.
    fn running(key: TaskKey) -> TaskRunnerMessage {
        Self::status(key, TaskStatus::Running, None, None)
    }

    fn status(
        key: TaskKey,
        status: TaskStatus,
        message: Option<String>,
        cause: Option<CommonErrorCause>,
    ) -> TaskRunnerMessage {
        TaskRunnerMessage::ReportTaskStatus {
            key,
            status,
            message: message.map(TaskStreamError::bound_message),
            cause: cause.map(TaskStreamError::bound_cause),
        }
    }

    /// Builds a canceled status message.
    fn canceled(key: TaskKey) -> TaskRunnerMessage {
        Self::status(
            key.clone(),
            TaskStatus::Canceled,
            Some(format!("{} canceled", TaskKeyDisplay(&key))),
            None,
        )
    }

    async fn execute(key: TaskKey, mut stream: SendableRecordBatchStream) -> TaskRunnerMessage {
        loop {
            let Some(batch) = stream.next().await else {
                break Self::status(key, TaskStatus::Succeeded, None, None);
            };
            if let Err(error) = batch {
                break Self::status(
                    key,
                    TaskStatus::Failed,
                    Some(format!("task error: {error}")),
                    Some(CommonErrorCause::new::<PyErrExtractor>(&error)),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::DataFusionError;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::{Stream, future};
    use sail_common_datafusion::error::RemoteError;
    use tokio::runtime::Builder;

    use super::*;
    use crate::id::JobId;

    #[tokio::test]
    async fn preserves_unknown_commit_cause_through_task_status_and_remote_error()
    -> Result<(), Box<dyn std::error::Error>> {
        use sail_catalog::error::CatalogError;

        let error = DataFusionError::Collection(vec![
            DataFusionError::Execution("another failure".into()),
            DataFusionError::Context(
                "commit failed".into(),
                Box::new(DataFusionError::External(Box::new(
                    CatalogError::CommitStateUnknown("response lost".to_string().into()),
                ))),
            ),
        ]);
        let stream = RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            futures::stream::iter([Err(error)]),
        );
        let message = TaskMonitor::execute(task_key(), Box::pin(stream)).await;
        let TaskRunnerMessage::ReportTaskStatus {
            status: TaskStatus::Failed,
            cause: Some(cause),
            ..
        } = message
        else {
            return Err("expected task failure with cause".into());
        };
        assert!(!cause.is_retryable());
        let cause = serde_json::from_str(&serde_json::to_string(&cause)?)?;
        let error = DataFusionError::External(Box::new(RemoteError { cause }));
        assert!(matches!(
            CommonErrorCause::new::<PyErrExtractor>(&error),
            CommonErrorCause::CommitStateUnknown(message) if message == "commit state unknown: response lost"
        ));
        Ok(())
    }

    #[tokio::test]
    async fn preserves_replanning_cause_through_task_status_and_remote_error()
    -> Result<(), Box<dyn std::error::Error>> {
        use sail_common_datafusion::error::CommitRequiresReplanningError;

        let stream = RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            futures::stream::iter([Err(DataFusionError::Collection(vec![
                DataFusionError::Execution("worker disconnected".into()),
                DataFusionError::External(Box::new(CommitRequiresReplanningError(
                    "stale replacement".into(),
                ))),
            ]))]),
        );
        let TaskRunnerMessage::ReportTaskStatus {
            status: TaskStatus::Failed,
            cause: Some(cause),
            ..
        } = TaskMonitor::execute(task_key(), Box::pin(stream)).await
        else {
            return Err("expected task failure with cause".into());
        };
        assert!(!cause.is_retryable());
        let cause = serde_json::from_str(&serde_json::to_string(&cause)?)?;
        let error = DataFusionError::External(Box::new(RemoteError { cause }));
        assert!(matches!(
            CommonErrorCause::new::<PyErrExtractor>(&error),
            CommonErrorCause::CommitRequiresReplanning(message)
                if message == "commit requires replanning: stale replacement"
        ));
        Ok(())
    }

    fn task_key() -> TaskKey {
        TaskKey {
            job_id: JobId::from(1),
            stage: 2,
            partition: 3,
            attempt: 4,
        }
    }

    #[tokio::test]
    async fn forwards_completed_execution_message() -> Result<(), String> {
        let execution = tokio::spawn(async {
            TaskMonitor::status(task_key(), TaskStatus::Succeeded, None, None)
        });

        let message = TaskMonitor::execution_result(task_key(), execution.await)
            .ok_or_else(|| "expected a task status".to_string())?;

        assert!(matches!(
            message,
            TaskRunnerMessage::ReportTaskStatus {
                key,
                status: TaskStatus::Succeeded,
                message: None,
                cause: None,
            } if key == task_key()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn ignores_cancelled_execution() {
        let execution = tokio::spawn(future::pending());
        execution.abort();

        let message = TaskMonitor::execution_result(task_key(), execution.await);

        assert!(message.is_none());
    }

    #[tokio::test]
    async fn reports_execution_panic_as_task_failure() -> Result<(), String> {
        let execution = tokio::spawn(async {
            std::panic::resume_unwind(Box::new("test monitor panic"));
        });

        let message = TaskMonitor::execution_result(task_key(), execution.await)
            .ok_or_else(|| "expected a failed task status".to_string())?;

        let TaskRunnerMessage::ReportTaskStatus {
            key,
            status: TaskStatus::Failed,
            message: Some(message),
            cause: Some(CommonErrorCause::Internal(cause)),
        } = message
        else {
            return Err("expected a failed task status".to_string());
        };
        assert_eq!(key, task_key());
        assert_eq!(message, "task panicked: test monitor panic");
        assert_eq!(cause, message);
        Ok(())
    }

    type PollCallback =
        Box<dyn FnOnce() -> Poll<Option<datafusion::common::Result<RecordBatch>>> + Send>;

    struct ProbeStream {
        polled: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        on_poll: Option<PollCallback>,
    }

    impl Stream for ProbeStream {
        type Item = datafusion::common::Result<RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.polled.store(true, Ordering::SeqCst);
            if let Some(on_poll) = self.on_poll.take() {
                on_poll()
            } else {
                Poll::Pending
            }
        }
    }

    impl Drop for ProbeStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    fn probe_stream(
        polled: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
        on_poll: Option<PollCallback>,
    ) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            ProbeStream {
                polled,
                dropped,
                on_poll,
            },
        ))
    }

    #[test]
    fn cancel_aborts_execution_on_primary_and_waits_for_exit()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let busy = compute.spawn(async move {
            let _ = started.send(());
            blocked.recv_timeout(Duration::from_secs(10))
        });
        primary.block_on(ready)?;

        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(Arc::clone(&polled), Arc::clone(&dropped), None);
        let (signal_tx, signal_rx) = oneshot::channel();

        primary.block_on(async {
            let mut monitor = tokio::spawn(async move {
                TaskMonitor::run_execution(task_key(), stream, signal_rx, &runtime).await
            });
            // On a current-thread runtime, yielding lets `run_execution` spawn the child
            // execution task onto the saturated compute runtime and enter `select!`.
            tokio::task::yield_now().await;
            let _ = signal_tx.send(());
            tokio::task::yield_now().await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut monitor)
                    .await
                    .is_err()
            );
            assert!(!dropped.load(Ordering::SeqCst));

            release.send(())?;
            busy.await??;

            let message = tokio::time::timeout(Duration::from_secs(5), monitor)
                .await??
                .ok_or("expected canceled task status")?;
            assert!(matches!(
                message,
                TaskRunnerMessage::ReportTaskStatus {
                    status: TaskStatus::Canceled,
                    ..
                }
            ));
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!polled.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[test]
    fn cancel_waits_for_in_flight_poll_before_reporting_canceled()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

        let (poll_started_tx, poll_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(
            Arc::clone(&polled),
            Arc::clone(&dropped),
            Some(Box::new(move || {
                let _ = poll_started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
                Poll::Pending
            })),
        );
        let (signal_tx, signal_rx) = oneshot::channel();

        primary.block_on(async {
            let mut monitor = tokio::spawn(async move {
                TaskMonitor::run_execution(task_key(), stream, signal_rx, &runtime).await
            });
            poll_started_rx.await?;
            let _ = signal_tx.send(());
            tokio::task::yield_now().await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut monitor)
                    .await
                    .is_err()
            );
            assert!(!dropped.load(Ordering::SeqCst));

            release_tx.send(())?;

            let message = tokio::time::timeout(Duration::from_secs(5), monitor)
                .await??
                .ok_or("expected canceled task status")?;
            assert!(matches!(
                message,
                TaskRunnerMessage::ReportTaskStatus {
                    status: TaskStatus::Canceled,
                    ..
                }
            ));
            assert!(polled.load(Ordering::SeqCst));
            assert!(dropped.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[test]
    fn cancel_before_execution_spawn_skips_compute() -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let busy = compute.spawn(async move {
            let _ = started.send(());
            blocked.recv_timeout(Duration::from_secs(10))
        });
        primary.block_on(ready)?;

        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(Arc::clone(&polled), Arc::clone(&dropped), None);
        let (signal_tx, signal_rx) = oneshot::channel();
        let _ = signal_tx.send(());

        primary.block_on(async {
            let message = tokio::time::timeout(
                Duration::from_secs(5),
                TaskMonitor::run_execution(task_key(), stream, signal_rx, &runtime),
            )
            .await?
            .ok_or("expected canceled task status")?;
            assert!(matches!(
                message,
                TaskRunnerMessage::ReportTaskStatus {
                    status: TaskStatus::Canceled,
                    ..
                }
            ));
            assert!(dropped.load(Ordering::SeqCst));
            assert!(!polled.load(Ordering::SeqCst));
            release.send(())?;
            busy.await??;
            Ok(())
        })
    }

    #[test]
    fn cancel_preserves_in_flight_failure_cause() -> Result<(), Box<dyn std::error::Error>> {
        use sail_catalog::error::CatalogError;

        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

        let (poll_started_tx, poll_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(
            Arc::clone(&polled),
            Arc::clone(&dropped),
            Some(Box::new(move || {
                let _ = poll_started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
                Poll::Ready(Some(Err(DataFusionError::External(Box::new(
                    CatalogError::CommitStateUnknown("response lost".to_string().into()),
                )))))
            })),
        );
        let (signal_tx, signal_rx) = oneshot::channel();

        primary.block_on(async {
            let mut monitor = tokio::spawn(async move {
                TaskMonitor::run_execution(task_key(), stream, signal_rx, &runtime).await
            });
            poll_started_rx.await?;
            let _ = signal_tx.send(());
            tokio::task::yield_now().await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut monitor)
                    .await
                    .is_err()
            );

            release_tx.send(())?;

            let message = tokio::time::timeout(Duration::from_secs(5), monitor)
                .await??
                .ok_or("expected failed task status")?;
            assert!(matches!(
                message,
                TaskRunnerMessage::ReportTaskStatus {
                    status: TaskStatus::Failed,
                    cause: Some(CommonErrorCause::CommitStateUnknown(ref text)),
                    ..
                } if text == "commit state unknown: response lost"
            ));
            assert!(dropped.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[test]
    fn cancel_preserves_in_flight_panic() -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_current_thread().enable_all().build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

        let (poll_started_tx, poll_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let polled = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = probe_stream(
            Arc::clone(&polled),
            Arc::clone(&dropped),
            Some(Box::new(move || {
                let _ = poll_started_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(10));
                std::panic::resume_unwind(Box::new("in-flight panic"))
            })),
        );
        let (signal_tx, signal_rx) = oneshot::channel();

        primary.block_on(async {
            let mut monitor = tokio::spawn(async move {
                TaskMonitor::run_execution(task_key(), stream, signal_rx, &runtime).await
            });
            poll_started_rx.await?;
            let _ = signal_tx.send(());
            tokio::task::yield_now().await;
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut monitor)
                    .await
                    .is_err()
            );

            release_tx.send(())?;

            let message = tokio::time::timeout(Duration::from_secs(5), monitor)
                .await??
                .ok_or("expected failed task status")?;
            assert!(matches!(
                message,
                TaskRunnerMessage::ReportTaskStatus {
                    status: TaskStatus::Failed,
                    message: Some(ref text),
                    ..
                } if text == "task panicked: in-flight panic"
            ));
            assert!(dropped.load(Ordering::SeqCst));
            Ok(())
        })
    }

    #[tokio::test]
    async fn bounds_huge_message_and_cause_while_preserving_variant_and_retryability()
    -> Result<(), Box<dyn std::error::Error>> {
        use sail_common_datafusion::error::StreamAbortedError;

        use crate::stream::error::{MAX_STATUS_CAUSE_JSON_BYTES, MAX_STATUS_MESSAGE_BYTES};

        let huge_cause = CommonErrorCause::CommitStateUnknown(format!(
            "HEAD_MON:{}:TAIL_MON",
            "\0".repeat(1024 * 1024)
        ));
        let stream = RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            futures::stream::iter([Err(DataFusionError::External(Box::new(RemoteError {
                cause: huge_cause,
            })))]),
        );
        let TaskRunnerMessage::ReportTaskStatus {
            status: TaskStatus::Failed,
            message: Some(message),
            cause: Some(cause),
            ..
        } = TaskMonitor::execute(task_key(), Box::pin(stream)).await
        else {
            return Err("expected failed task status with message and cause".into());
        };
        assert!(message.len() <= MAX_STATUS_MESSAGE_BYTES);
        assert!(message.starts_with("task error:"));
        assert!(message.contains("\n[truncated]\n"));
        assert!(message.ends_with(":TAIL_MON"));

        assert!(serde_json::to_string(&cause)?.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert!(!cause.is_retryable());
        assert!(matches!(
            cause,
            CommonErrorCause::CommitStateUnknown(text)
                if text.starts_with("HEAD_MON:")
                    && text.contains("\n[truncated]\n")
                    && text.ends_with(":TAIL_MON")
        ));

        // Huge `StreamAborted(Some(NonRetryable(...)))` also bounds while preserving
        // non-retryability and outermost `StreamAborted`.
        let huge_aborted = StreamAbortedError(Some(RemoteError {
            cause: CommonErrorCause::NonRetryable(Box::new(CommonErrorCause::Execution(format!(
                "HEAD_ABT:{}:TAIL_ABT",
                "\0".repeat(1024 * 1024)
            )))),
        }));
        let stream = RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            futures::stream::iter([Err(DataFusionError::External(Box::new(huge_aborted)))]),
        );
        let TaskRunnerMessage::ReportTaskStatus {
            status: TaskStatus::Failed,
            message: Some(message),
            cause: Some(cause),
            ..
        } = TaskMonitor::execute(task_key(), Box::pin(stream)).await
        else {
            return Err("expected failed task status for aborted non-retryable cause".into());
        };
        assert!(message.len() <= MAX_STATUS_MESSAGE_BYTES);
        assert!(serde_json::to_string(&cause)?.len() <= MAX_STATUS_CAUSE_JSON_BYTES);
        assert!(!cause.is_retryable());
        assert!(matches!(
            cause,
            CommonErrorCause::StreamAborted(Some(inner))
                if matches!(
                    inner.as_ref(),
                    CommonErrorCause::NonRetryable(leaf)
                        if matches!(
                            leaf.as_ref(),
                            CommonErrorCause::Execution(text)
                                if text.starts_with("HEAD_ABT:")
                                    && text.contains("\n[truncated]\n")
                                    && text.ends_with(":TAIL_ABT")
                        )
                )
        ));
        Ok(())
    }
}
