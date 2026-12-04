// SPDX-License-Identifier: Apache-2.0

use datafusion::execution::SendableRecordBatchStream;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::StreamExt;
use sail_common::actor::ActorHandle;
use sail_common::telemetry::SpanAttribute;
use sail_common_datafusion::error::{CommonErrorCause, panic_message};
use sail_python_udf::error::PyErrExtractor;
use tokio::sync::oneshot;
use tokio_util::task::AbortOnDropHandle;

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

    pub async fn run(self) {
        let Self {
            handle,
            key,
            stream,
            signal,
        } = self;
        let _ = handle.send(Self::running(key.clone())).await;
        let message = tokio::select! {
            x = Self::execute(key.clone(), stream) => x,
            x = Self::cancel(key.clone(), signal) => x,
        };
        let _ = handle.send(message).await;
    }

    pub async fn supervise(self) {
        let handle = self.handle.clone();
        let key = self.key.clone();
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
        // TODO: Run distributed batch execution on a dedicated query runtime so long operator
        // polls leave both RPC shutdown and object-store I/O responsive. Add a cluster shutdown
        // test with a saturated execution runtime.
        let monitor = AbortOnDropHandle::new(tokio::spawn(self.run().in_span(span)));
        if let Some(message) = Self::monitor_failure(key, monitor).await {
            let _ = handle.send(message).await;
        }
    }

    async fn monitor_failure(
        key: TaskKey,
        monitor: AbortOnDropHandle<()>,
    ) -> Option<TaskRunnerMessage> {
        match monitor.await {
            Ok(()) => None,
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

    /// Waits for a cancellation signal and builds a canceled status message.
    async fn cancel(key: TaskKey, signal: oneshot::Receiver<()>) -> TaskRunnerMessage {
        let _ = signal.await;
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
    use futures::future;

    use super::*;
    use crate::id::JobId;

    #[tokio::test]
    async fn preserves_unknown_commit_cause_through_task_status_and_remote_error()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::common::DataFusionError;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use sail_catalog::error::CatalogError;
        use sail_common_datafusion::error::RemoteError;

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
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::common::DataFusionError;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use sail_common_datafusion::error::{CommitRequiresReplanningError, RemoteError};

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
    async fn ignores_successful_monitor_completion() {
        let monitor = AbortOnDropHandle::new(tokio::spawn(async {}));

        let message = TaskMonitor::monitor_failure(task_key(), monitor).await;

        assert!(message.is_none());
    }

    #[tokio::test]
    async fn ignores_cancelled_monitor() {
        let monitor = AbortOnDropHandle::new(tokio::spawn(future::pending()));
        monitor.abort();

        let message = TaskMonitor::monitor_failure(task_key(), monitor).await;

        assert!(message.is_none());
    }

    #[tokio::test]
    async fn reports_monitor_panic_as_task_failure() -> Result<(), String> {
        let monitor = AbortOnDropHandle::new(tokio::spawn(async {
            std::panic::resume_unwind(Box::new("test monitor panic"));
        }));

        let message = TaskMonitor::monitor_failure(task_key(), monitor)
            .await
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

    #[tokio::test]
    async fn bounds_huge_message_and_cause_while_preserving_variant_and_retryability()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::arrow::datatypes::Schema;
        use datafusion::common::DataFusionError;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use sail_common_datafusion::error::{RemoteError, StreamAbortedError};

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
