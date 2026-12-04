// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SendableRecordBatchStream;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::StreamExt;
use sail_common::actor::ActorHandle;
use sail_common::telemetry::SpanAttribute;
use sail_common_datafusion::error::{CommonErrorCause, panic_message};
use sail_common_datafusion::extension::TaskCommitMessages;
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
    /// The commit messages of the task attempt, which are reported to
    /// the driver with the status that ends the task attempt.
    commit_messages: Arc<TaskCommitMessages>,
}

impl TaskMonitor {
    pub fn new(
        handle: ActorHandle<TaskRunnerActor>,
        key: TaskKey,
        stream: SendableRecordBatchStream,
        signal: oneshot::Receiver<()>,
        commit_messages: Arc<TaskCommitMessages>,
    ) -> Self {
        Self {
            handle,
            key,
            stream,
            signal,
            commit_messages,
        }
    }

    pub async fn run(self) {
        let Self {
            handle,
            key,
            stream,
            signal,
            commit_messages,
        } = self;
        let _ = handle.send(Self::running(key.clone())).await;
        let message = tokio::select! {
            x = Self::execute(key.clone(), stream) => x,
            x = Self::cancel(key.clone(), signal) => x,
        };
        // The task has ended and its stream is dropped, so the plan adds
        // no message after this.
        let message = Self::with_commit_messages(message, &commit_messages);
        let _ = handle.send(message).await;
    }

    pub async fn supervise(self) {
        let handle = self.handle.clone();
        let key = self.key.clone();
        let commit_messages = Arc::clone(&self.commit_messages);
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
            let message = Self::with_commit_messages(message, &commit_messages);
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
            commit_messages: vec![],
        }
    }

    /// Ends the commit messages of the task attempt and adds them to
    /// the status that ends the task attempt.
    fn with_commit_messages(
        mut message: TaskRunnerMessage,
        messages: &TaskCommitMessages,
    ) -> TaskRunnerMessage {
        if let TaskRunnerMessage::ReportTaskStatus {
            commit_messages, ..
        } = &mut message
        {
            *commit_messages = messages.end();
        }
        message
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
    use std::task::Poll;

    use datafusion::arrow::array::RecordBatch;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::DataFusionError;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::{Stream, future};
    use sail_common_datafusion::extension::TaskCommitMessageRefusal;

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
            commit_messages,
        } = message
        else {
            return Err("expected a failed task status".to_string());
        };
        assert_eq!(key, task_key());
        assert_eq!(message, "task panicked: test monitor panic");
        assert_eq!(cause, message);
        assert!(commit_messages.is_empty());
        Ok(())
    }

    fn commit_message(payload: &str) -> Vec<u8> {
        payload.as_bytes().to_vec()
    }

    /// Returns the stream of a task that gives its commit message when it is
    /// polled, and that goes on as told.
    fn stream_with_commit_message(
        messages: &Arc<TaskCommitMessages>,
        then: impl Stream<Item = datafusion::common::Result<RecordBatch>> + Send + 'static,
    ) -> SendableRecordBatchStream {
        let messages = Arc::clone(messages);
        let add = futures::stream::once(async move {
            assert!(messages.add(commit_message("staged")).is_ok());
            None
        })
        .filter_map(future::ready);
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            add.chain(then),
        ))
    }

    /// Returns the status and the commit messages of a task status message.
    fn task_status(message: TaskRunnerMessage) -> Result<(TaskStatus, Vec<Vec<u8>>), String> {
        match message {
            TaskRunnerMessage::ReportTaskStatus {
                key,
                status,
                commit_messages,
                ..
            } if key == task_key() => Ok((status, commit_messages)),
            _ => Err("expected the status of the task".to_string()),
        }
    }

    #[tokio::test]
    async fn status_of_a_task_that_succeeds_has_its_commit_messages() -> Result<(), String> {
        let messages = Arc::new(TaskCommitMessages::default());
        let stream = stream_with_commit_message(&messages, futures::stream::empty());

        let message = TaskMonitor::execute(task_key(), stream).await;
        let message = TaskMonitor::with_commit_messages(message, &messages);

        let (status, commit_messages) = task_status(message)?;
        assert!(matches!(status, TaskStatus::Succeeded));
        assert_eq!(commit_messages, vec![commit_message("staged")]);
        Ok(())
    }

    #[tokio::test]
    async fn status_of_a_task_that_fails_has_its_commit_messages() -> Result<(), String> {
        let messages = Arc::new(TaskCommitMessages::default());
        let failure = futures::stream::iter([Err(DataFusionError::Execution(
            "test task failure".to_string(),
        ))]);
        let stream = stream_with_commit_message(&messages, failure);

        let message = TaskMonitor::execute(task_key(), stream).await;
        let message = TaskMonitor::with_commit_messages(message, &messages);

        let (status, commit_messages) = task_status(message)?;
        assert!(matches!(status, TaskStatus::Failed));
        assert_eq!(commit_messages, vec![commit_message("staged")]);
        Ok(())
    }

    #[tokio::test]
    async fn status_of_a_task_that_is_canceled_has_its_commit_messages() -> Result<(), String> {
        let messages = Arc::new(TaskCommitMessages::default());
        let stream = stream_with_commit_message(&messages, futures::stream::pending());
        // The task runs and has staged its files when it is canceled.
        let mut execute = Box::pin(TaskMonitor::execute(task_key(), stream));
        assert!(futures::poll!(&mut execute).is_pending());
        let (signal, canceled) = oneshot::channel();
        signal
            .send(())
            .map_err(|()| "the task must wait for the signal".to_string())?;

        let message = TaskMonitor::cancel(task_key(), canceled).await;
        drop(execute);
        let message = TaskMonitor::with_commit_messages(message, &messages);

        let (status, commit_messages) = task_status(message)?;
        assert!(matches!(status, TaskStatus::Canceled));
        assert_eq!(commit_messages, vec![commit_message("staged")]);
        Ok(())
    }

    #[tokio::test]
    async fn status_of_a_task_that_panics_has_its_commit_messages() -> Result<(), String> {
        let messages = Arc::new(TaskCommitMessages::default());
        let panic = futures::stream::poll_fn(
            |_| -> Poll<Option<datafusion::common::Result<RecordBatch>>> {
                std::panic::resume_unwind(Box::new("test stream panic"))
            },
        );
        let stream = stream_with_commit_message(&messages, panic);
        let monitor = AbortOnDropHandle::new(tokio::spawn(async move {
            let _ = TaskMonitor::execute(task_key(), stream).await;
        }));

        let message = TaskMonitor::monitor_failure(task_key(), monitor)
            .await
            .ok_or_else(|| "expected a failed task status".to_string())?;
        let message = TaskMonitor::with_commit_messages(message, &messages);

        let (status, commit_messages) = task_status(message)?;
        assert!(matches!(status, TaskStatus::Failed));
        assert_eq!(commit_messages, vec![commit_message("staged")]);
        Ok(())
    }

    #[test]
    fn status_of_a_task_that_runs_has_no_commit_messages() -> Result<(), String> {
        let messages = TaskCommitMessages::default();
        assert!(messages.add(commit_message("staged")).is_ok());

        let (status, commit_messages) = task_status(TaskMonitor::running(task_key()))?;

        assert!(matches!(status, TaskStatus::Running));
        assert!(commit_messages.is_empty());
        // The messages stay with the task until it has ended.
        assert_eq!(messages.end(), vec![commit_message("staged")]);
        Ok(())
    }

    #[test]
    fn commit_message_of_a_task_that_has_ended_is_refused() -> Result<(), String> {
        let messages = TaskCommitMessages::default();
        assert!(messages.add(commit_message("staged")).is_ok());
        let status = || TaskMonitor::status(task_key(), TaskStatus::Succeeded, None, None);
        let (_, commit_messages) =
            task_status(TaskMonitor::with_commit_messages(status(), &messages))?;
        assert_eq!(commit_messages, vec![commit_message("staged")]);

        // The sender keeps the message, which no status reports.
        assert_eq!(
            messages.add(commit_message("late")),
            Err(TaskCommitMessageRefusal::TaskEnded)
        );
        // A second status of the task, as after a panic of the monitor that
        // has sent the first, does not report the messages again.
        let (_, commit_messages) =
            task_status(TaskMonitor::with_commit_messages(status(), &messages))?;
        assert!(commit_messages.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn bounds_huge_message_and_cause_while_preserving_variant_and_retryability()
    -> Result<(), Box<dyn std::error::Error>> {
        use sail_common_datafusion::error::RemoteError;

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
        Ok(())
    }
}
