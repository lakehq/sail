// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::io::Cursor;
use std::mem;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::execution::SendableRecordBatchStream;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::stream::{self, BoxStream, StreamExt};
use sail_common_datafusion::schema::{
    normalize_record_batch, record_batch_has_views, spark_arrow_schema,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::error::{SparkError, SparkResult};
use crate::schema::to_spark_schema;
use crate::spark::connect::execute_plan_response::{ArrowBatch, SqlCommandResult};
use crate::spark::connect::{
    CheckpointCommandResult, DataType, StreamingQueryCommandResult,
    StreamingQueryManagerCommandResult, WriteStreamOperationStartResult,
};

#[derive(Clone, Debug)]
pub enum ExecutorBatch {
    Heartbeat,
    ArrowBatch(ArrowBatch),
    SqlCommandResult(Box<SqlCommandResult>),
    WriteStreamOperationStartResult(Box<WriteStreamOperationStartResult>),
    StreamingQueryCommandResult(Box<StreamingQueryCommandResult>),
    StreamingQueryManagerCommandResult(Box<StreamingQueryManagerCommandResult>),
    CheckpointCommandResult(Box<CheckpointCommandResult>),
    Schema(Box<DataType>),
    Complete,
}

#[derive(Clone, Debug)]
pub struct ExecutorOutput {
    pub(crate) id: String,
    pub(crate) batch: ExecutorBatch,
}

impl ExecutorOutput {
    pub fn new(batch: ExecutorBatch) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            batch,
        }
    }

    pub fn complete() -> Self {
        Self::new(ExecutorBatch::Complete)
    }
}

struct ExecutorBuffer {
    capacity: usize,
    inner: VecDeque<ExecutorOutput>,
}

// TODO: use "spark.connect.execute.reattachable.observerRetryBufferSize"
// TODO: limit the size based on serialized message size instead of element count
const EXECUTOR_BUFFER_CAPACITY: usize = 128;

impl ExecutorBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: VecDeque::with_capacity(capacity),
        }
    }

    fn add(&mut self, output: ExecutorOutput) {
        if self.capacity == 0 {
            return;
        }
        if self.inner.len() >= self.capacity {
            self.inner.pop_front();
        }
        self.inner.push_back(output);
    }

    fn remove_until(&mut self, id: &str) {
        let index = self.inner.iter().position(|x| x.id == id);
        if let Some(index) = index {
            self.inner.drain(0..=index);
        }
    }

    fn iter(&self) -> impl Iterator<Item = &ExecutorOutput> {
        self.inner.iter()
    }
}

pub(crate) struct ExecutorMetadata {
    pub(crate) operation_id: String,
    pub(crate) tags: Vec<String>,
    pub(crate) reattachable: bool,
}

pub(crate) struct Executor {
    pub(crate) metadata: ExecutorMetadata,
    state: Mutex<ExecutorState>,
}

enum ExecutorState {
    Idle,
    Pending {
        context: ExecutorTaskContext,
        span: Span,
    },
    Running {
        task: ExecutorTask,
        span: Span,
    },
    Completed {
        buffer: Arc<Mutex<ExecutorBuffer>>,
    },
    Pausing,
    Failed(SparkError),
}

enum ExecutorSignal {
    Pause,
    Cancel,
}

struct ExecutorTask {
    notifier: oneshot::Sender<ExecutorSignal>,
    handle: JoinHandle<ExecutorTaskResult>,
    buffer: Arc<Mutex<ExecutorBuffer>>,
}

struct ExecutorTaskContext {
    stream: SendableRecordBatchStream,
    heartbeat_interval: Duration,
    state: ExecutorTaskState,
    buffer: Arc<Mutex<ExecutorBuffer>>,
}

pub(crate) enum ExecutorMode {
    Query,
    Command {
        completion: CommandCompletionHandler,
    },
}

impl ExecutorMode {
    pub(crate) fn command() -> Self {
        Self::command_with_completion(|_, _| Ok(None))
    }

    pub(crate) fn command_with_completion(
        completion: impl FnOnce(SchemaRef, Vec<RecordBatch>) -> SparkResult<Option<ExecutorOutput>>
        + Send
        + 'static,
    ) -> Self {
        Self::Command {
            completion: Box::new(completion),
        }
    }
}

pub(crate) enum ExecutorTaskState {
    Query,
    Command {
        batches: Vec<RecordBatch>,
        completion: Option<CommandCompletionHandler>,
    },
    Completed,
}

enum ExecutorTaskItem {
    Batch(Option<RecordBatch>),
    Heartbeat,
}

pub(crate) type CommandCompletionHandler =
    Box<dyn FnOnce(SchemaRef, Vec<RecordBatch>) -> SparkResult<Option<ExecutorOutput>> + Send>;

impl ExecutorTaskContext {
    async fn next(
        stream: &mut SendableRecordBatchStream,
        heartbeat_interval: Duration,
    ) -> SparkResult<ExecutorTaskItem> {
        let span = Span::enter_with_local_parent("ExecutorTaskContext::next");
        tokio::select! {
            batch = stream.next().in_span(span) => Ok(ExecutorTaskItem::Batch(batch.transpose()?)),
            _ = tokio::time::sleep(heartbeat_interval) => {
                // FIXME: non-reattachable clients cannot refresh session activity by releasing heartbeat responses
                Ok(ExecutorTaskItem::Heartbeat)
            }
        }
    }

    async fn send_output(
        buffer: &Arc<Mutex<ExecutorBuffer>>,
        tx: &mpsc::Sender<SparkResult<ExecutorOutput>>,
        output: ExecutorOutput,
    ) -> SparkResult<()> {
        {
            let mut buffer = buffer.lock()?;
            buffer.add(output.clone());
        }
        tx.send(Ok(output)).await?;
        Ok(())
    }
}

enum ExecutorTaskResult {
    Paused(ExecutorTaskContext),
    Failed(SparkError),
    Completed,
}

impl Executor {
    pub(crate) fn new(
        metadata: ExecutorMetadata,
        stream: SendableRecordBatchStream,
        heartbeat_interval: Duration,
        mode: ExecutorMode,
    ) -> Self {
        let state = match mode {
            ExecutorMode::Query => ExecutorTaskState::Query,
            ExecutorMode::Command { completion } => ExecutorTaskState::Command {
                batches: vec![],
                completion: Some(completion),
            },
        };
        let buffer = if metadata.reattachable {
            ExecutorBuffer::new(EXECUTOR_BUFFER_CAPACITY)
        } else {
            ExecutorBuffer::new(0)
        };
        Self {
            metadata,
            state: Mutex::new(ExecutorState::Pending {
                context: ExecutorTaskContext {
                    stream,
                    heartbeat_interval,
                    state,
                    buffer: Arc::new(Mutex::new(buffer)),
                },
                span: Span::enter_with_local_parent("Executor::new"),
            }),
        }
    }

    pub(crate) fn completed(metadata: ExecutorMetadata, outputs: Vec<ExecutorOutput>) -> Self {
        let mut buffer = ExecutorBuffer::new(outputs.len());
        for output in outputs {
            buffer.add(output);
        }
        Self {
            metadata,
            state: Mutex::new(ExecutorState::Completed {
                buffer: Arc::new(Mutex::new(buffer)),
            }),
        }
    }

    async fn run_internal(
        context: &mut ExecutorTaskContext,
        tx: &mpsc::Sender<SparkResult<ExecutorOutput>>,
        reattachable: bool,
        pending_final: &mut VecDeque<ExecutorOutput>,
    ) -> SparkResult<()> {
        let outputs = {
            let buffer = context.buffer.lock()?;
            buffer.iter().cloned().collect::<Vec<_>>()
        };
        if matches!(context.state, ExecutorTaskState::Completed) {
            pending_final.extend(outputs);
            while let Some(output) = pending_final.front().cloned() {
                tx.send(Ok(output)).await?;
                pending_final.pop_front();
            }
            return Ok(());
        }
        for output in outputs {
            tx.send(Ok(output)).await?;
        }
        let final_output = match &mut context.state {
            ExecutorTaskState::Query => {
                let schema = to_spark_schema(context.stream.schema())?;
                ExecutorTaskContext::send_output(
                    &context.buffer,
                    tx,
                    ExecutorOutput::new(ExecutorBatch::Schema(Box::new(schema))),
                )
                .await?;

                let mut empty = true;
                loop {
                    match ExecutorTaskContext::next(&mut context.stream, context.heartbeat_interval)
                        .await?
                    {
                        ExecutorTaskItem::Batch(Some(batch)) => {
                            let batch = to_arrow_batch(&batch)?;
                            ExecutorTaskContext::send_output(
                                &context.buffer,
                                tx,
                                ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)),
                            )
                            .await?;
                            empty = false;
                        }
                        ExecutorTaskItem::Batch(None) => break,
                        ExecutorTaskItem::Heartbeat => {
                            ExecutorTaskContext::send_output(
                                &context.buffer,
                                tx,
                                ExecutorOutput::new(ExecutorBatch::Heartbeat),
                            )
                            .await?;
                        }
                    }
                }
                if empty {
                    let batch = RecordBatch::new_empty(context.stream.schema());
                    let batch = to_arrow_batch(&batch)?;
                    Some(ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)))
                } else {
                    None
                }
            }
            ExecutorTaskState::Command {
                batches,
                completion,
            } => {
                loop {
                    match ExecutorTaskContext::next(&mut context.stream, context.heartbeat_interval)
                        .await?
                    {
                        ExecutorTaskItem::Batch(Some(batch)) => {
                            batches.push(batch);
                        }
                        ExecutorTaskItem::Batch(None) => break,
                        ExecutorTaskItem::Heartbeat => {
                            ExecutorTaskContext::send_output(
                                &context.buffer,
                                tx,
                                ExecutorOutput::new(ExecutorBatch::Heartbeat),
                            )
                            .await?;
                        }
                    }
                }
                let schema = context.stream.schema();
                completion
                    .take()
                    .map(|completion| completion(schema, mem::take(batches)))
                    .transpose()?
                    .flatten()
            }
            ExecutorTaskState::Completed => return Ok(()),
        };
        // Once the stream and completion handler finish, the execution is committed and
        // can no longer be canceled. Record and queue terminal outputs before awaiting `tx`.
        context.state = ExecutorTaskState::Completed;
        {
            let mut buffer = context.buffer.lock()?;
            if let Some(output) = final_output {
                buffer.add(output.clone());
                pending_final.push_back(output);
            }
            if reattachable {
                let complete = ExecutorOutput::complete();
                buffer.add(complete.clone());
                pending_final.push_back(complete);
            }
        }
        while let Some(output) = pending_final.front().cloned() {
            tx.send(Ok(output)).await?;
            pending_final.pop_front();
        }
        Ok(())
    }

    async fn run(
        mut context: ExecutorTaskContext,
        listener: oneshot::Receiver<ExecutorSignal>,
        tx: mpsc::Sender<SparkResult<ExecutorOutput>>,
        reattachable: bool,
    ) -> ExecutorTaskResult {
        let mut pending_final = VecDeque::new();
        let out = tokio::select! {
            x = Executor::run_internal(&mut context, &tx, reattachable, &mut pending_final) => x,
            signal = listener => match signal {
                Ok(ExecutorSignal::Pause) => return ExecutorTaskResult::Paused(context),
                Ok(ExecutorSignal::Cancel) => {
                    if matches!(context.state, ExecutorTaskState::Completed) {
                        drop(context);
                        while let Some(output) = pending_final.pop_front() {
                            match tx.try_send(Ok(output)) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(item)) => {
                                    tokio::spawn(async move {
                                        if tx.send(item).await.is_ok() {
                                            for remaining in pending_final {
                                                if tx.send(Ok(remaining)).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                    });
                                    break;
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => break,
                            }
                        }
                        return ExecutorTaskResult::Completed;
                    }
                    drop(context);
                    if let Err(mpsc::error::TrySendError::Full(err)) =
                        tx.try_send(Err(SparkError::OperationCanceled))
                    {
                        tokio::spawn(async move {
                            let _ = tx.send(err).await;
                        });
                    }
                    return ExecutorTaskResult::Failed(SparkError::OperationCanceled);
                }
                Err(_) => Err(SparkError::internal("query cancelled because its executor was dropped")),
            },
        };
        match out {
            Ok(()) => ExecutorTaskResult::Completed,
            Err(SparkError::SendError(_)) => ExecutorTaskResult::Paused(context),
            Err(e) => {
                let _ = tx.send(Err(e)).await;
                // TODO: track the original error in the task result
                ExecutorTaskResult::Failed(SparkError::internal(
                    "task failed while executing the plan",
                ))
            }
        }
    }

    pub(crate) fn start(&self) -> SparkResult<BoxStream<'static, SparkResult<ExecutorOutput>>> {
        let mut state = self.state.lock()?;
        let (context, span) = match mem::replace(state.deref_mut(), ExecutorState::Idle) {
            ExecutorState::Pending { context, span } => (context, span),
            ExecutorState::Completed { buffer } => {
                let outputs = buffer.lock()?.iter().cloned().collect::<Vec<_>>();
                *state = ExecutorState::Completed { buffer };
                return Ok(Box::pin(stream::iter(outputs.into_iter().map(Ok))));
            }
            ExecutorState::Failed(e) => {
                let next = if matches!(e, SparkError::OperationCanceled) {
                    SparkError::OperationCanceled
                } else {
                    SparkError::internal("task failed due to a previous error")
                };
                *state = ExecutorState::Failed(next);
                return Err(e);
            }
            x @ ExecutorState::Idle => {
                *state = x;
                return Err(SparkError::internal("task context not found for operation"));
            }
            x @ ExecutorState::Running { .. } => {
                *state = x;
                return Err(SparkError::internal("task is already running"));
            }
            x @ ExecutorState::Pausing => {
                *state = x;
                return Err(SparkError::internal("task is being paused"));
            }
        };
        let (tx, rx) = mpsc::channel(1);
        let (notifier, listener) = oneshot::channel();
        let buffer = Arc::clone(&context.buffer);
        let reattachable = self.metadata.reattachable;
        let handle = {
            let span = { Span::enter_with_parent("Executor::run", &span) };
            tokio::spawn(async move {
                Executor::run(context, listener, tx, reattachable)
                    .in_span(span)
                    .await
            })
        };
        *state = ExecutorState::Running {
            task: ExecutorTask {
                notifier,
                handle,
                buffer,
            },
            span,
        };
        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    pub(crate) async fn pause_if_running(&self) -> SparkResult<()> {
        let (task, span) = {
            let mut state = self.state.lock()?;
            match mem::replace(state.deref_mut(), ExecutorState::Idle) {
                ExecutorState::Running { task, span } => {
                    *state = ExecutorState::Pausing;
                    (task, span)
                }
                x => {
                    *state = x;
                    return Ok(());
                }
            }
        };
        let _ = task.notifier.send(ExecutorSignal::Pause);
        let state = match task.handle.await? {
            ExecutorTaskResult::Paused(context) => ExecutorState::Pending { context, span },
            ExecutorTaskResult::Completed => ExecutorState::Completed {
                buffer: task.buffer,
            },
            ExecutorTaskResult::Failed(e) => ExecutorState::Failed(e),
        };
        *(self.state.lock()?) = state;
        Ok(())
    }

    /// Cancels an in-progress or paused execution, returning `true` if the execution was
    /// actively canceled and `false` if it had already completed, failed, or been canceled.
    pub(crate) async fn cancel(&self) -> SparkResult<bool> {
        let task = {
            let mut state = self.state.lock()?;
            match mem::replace(state.deref_mut(), ExecutorState::Idle) {
                ExecutorState::Running { task, span: _ } => {
                    *state = ExecutorState::Pausing;
                    task
                }
                ExecutorState::Pending { context, span: _ } => {
                    if matches!(context.state, ExecutorTaskState::Completed) {
                        *state = ExecutorState::Completed {
                            buffer: context.buffer,
                        };
                        return Ok(false);
                    }
                    drop(context);
                    *state = ExecutorState::Failed(SparkError::OperationCanceled);
                    return Ok(true);
                }
                other => {
                    *state = other;
                    return Ok(false);
                }
            }
        };
        let _ = task.notifier.send(ExecutorSignal::Cancel);
        let (next_state, canceled) = match task.handle.await? {
            ExecutorTaskResult::Paused(context) => {
                if matches!(context.state, ExecutorTaskState::Completed) {
                    (
                        ExecutorState::Completed {
                            buffer: context.buffer,
                        },
                        false,
                    )
                } else {
                    drop(context);
                    (ExecutorState::Failed(SparkError::OperationCanceled), true)
                }
            }
            ExecutorTaskResult::Completed => (
                ExecutorState::Completed {
                    buffer: task.buffer,
                },
                false,
            ),
            ExecutorTaskResult::Failed(e) => {
                let canceled = matches!(e, SparkError::OperationCanceled);
                (ExecutorState::Failed(e), canceled)
            }
        };
        *(self.state.lock()?) = next_state;
        Ok(canceled)
    }

    pub(crate) fn release(&self, response_id: String) -> SparkResult<()> {
        let state = self.state.lock()?;
        let buffer = match state.deref() {
            ExecutorState::Running { task, span: _ } => &task.buffer,
            ExecutorState::Pending { context, span: _ } => &context.buffer,
            ExecutorState::Completed { buffer } => buffer,
            ExecutorState::Idle | ExecutorState::Failed(_) | ExecutorState::Pausing => {
                return Ok(());
            }
        };
        buffer.lock()?.remove_until(&response_id);
        Ok(())
    }
}

pub(crate) fn to_arrow_batch(batch: &RecordBatch) -> SparkResult<ArrowBatch> {
    let mut output = ArrowBatch::default();
    {
        // Fallback incase view types weren't handled in planning/execution.
        let batch = if record_batch_has_views(batch) {
            // TODO: Look into passing the session's `spark.sql.execution.arrow.useLargeVarTypes` value.
            // TODO: Look into making `large_to_utf8_and_binary` configurable for Spark Connect clients that may not support `LargeUtf8` or `LargeBinary`.
            &normalize_record_batch(batch, false, false)?
        } else {
            batch
        };
        let cursor = Cursor::new(&mut output.data);
        let schema = spark_arrow_schema(batch.schema().as_ref());
        let mut writer = StreamWriter::try_new(cursor, &schema)?;
        writer.write(batch)?;
        output.row_count += batch.num_rows() as i64;
        writer.finish()?;
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use datafusion::common::Result as DfResult;
    use datafusion::execution::RecordBatchStream;

    use super::*;

    struct PendingDropStream {
        schema: SchemaRef,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for PendingDropStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl futures::Stream for PendingDropStream {
        type Item = DfResult<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl RecordBatchStream for PendingDropStream {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]))
    }

    #[tokio::test]
    async fn cancel_while_channel_full_drops_stream_and_never_deadlocks() -> SparkResult<()> {
        let dropped = Arc::new(AtomicBool::new(false));
        let stream: SendableRecordBatchStream = Box::pin(PendingDropStream {
            schema: test_schema(),
            dropped: Arc::clone(&dropped),
        });
        let executor = Executor::new(
            ExecutorMetadata {
                operation_id: "op-1".to_string(),
                tags: vec!["t1".to_string()],
                reattachable: true,
            },
            stream,
            Duration::from_secs(60),
            ExecutorMode::Query,
        );
        let mut rx = executor.start()?;
        // Let `Executor::run` enqueue `ExecutorBatch::Schema` into the capacity-1 channel.
        tokio::task::yield_now().await;

        let canceled = tokio::time::timeout(Duration::from_secs(2), executor.cancel())
            .await
            .map_err(|_| SparkError::internal("cancel timed out"))??;
        assert!(canceled);
        assert!(dropped.load(Ordering::SeqCst));
        assert!(!executor.cancel().await?);

        // First item is the buffered Schema, second is OperationCanceled.
        let first = rx.next().await;
        assert!(matches!(
            first,
            Some(Ok(ExecutorOutput {
                batch: ExecutorBatch::Schema(_),
                ..
            }))
        ));
        let second = rx.next().await;
        assert!(matches!(second, Some(Err(SparkError::OperationCanceled))));

        // Reattaching after cancellation still returns `OperationCanceled`.
        for _ in 0..2 {
            assert!(matches!(
                executor.start(),
                Err(SparkError::OperationCanceled)
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancel_on_paused_and_completed_executors() -> SparkResult<()> {
        let dropped = Arc::new(AtomicBool::new(false));
        let paused = Executor::new(
            ExecutorMetadata {
                operation_id: "op-paused".to_string(),
                tags: vec![],
                reattachable: true,
            },
            Box::pin(PendingDropStream {
                schema: test_schema(),
                dropped: Arc::clone(&dropped),
            }),
            Duration::from_secs(60),
            ExecutorMode::Command {
                completion: Box::new(|_, _| Ok(None)),
            },
        );
        assert!(paused.cancel().await?);
        assert!(dropped.load(Ordering::SeqCst));
        assert!(!paused.cancel().await?);
        assert!(matches!(paused.start(), Err(SparkError::OperationCanceled)));

        let completed = Executor::completed(
            ExecutorMetadata {
                operation_id: "op-done".to_string(),
                tags: vec![],
                reattachable: true,
            },
            vec![ExecutorOutput::complete()],
        );
        assert!(!completed.cancel().await?);
        Ok(())
    }

    struct ImmediateEmptyStream {
        schema: SchemaRef,
    }

    impl futures::Stream for ImmediateEmptyStream {
        type Item = DfResult<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(None)
        }
    }

    impl RecordBatchStream for ImmediateEmptyStream {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    #[tokio::test]
    async fn cancel_after_command_completion_while_channel_full_preserves_completion()
    -> SparkResult<()> {
        let executor = Executor::new(
            ExecutorMetadata {
                operation_id: "op-committed".to_string(),
                tags: vec![],
                reattachable: true,
            },
            Box::pin(ImmediateEmptyStream {
                schema: test_schema(),
            }),
            Duration::from_secs(60),
            ExecutorMode::command_with_completion(|_, _| {
                Ok(Some(ExecutorOutput::new(ExecutorBatch::SqlCommandResult(
                    Box::default(),
                ))))
            }),
        );
        let mut rx = executor.start()?;
        // Let the command stream finish, run completion, enqueue `SqlCommandResult` into the
        // capacity-1 channel, and suspend awaiting space for `ExecutorBatch::Complete`.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        let canceled = tokio::time::timeout(Duration::from_secs(2), executor.cancel())
            .await
            .map_err(|_| SparkError::internal("cancel timed out"))??;
        assert!(!canceled);

        let mut received = vec![];
        while let Some(item) = rx.next().await {
            received.push(item?.batch);
        }
        assert!(matches!(
            received.as_slice(),
            [ExecutorBatch::SqlCommandResult(_), ExecutorBatch::Complete]
        ));

        // Reattaching after the late cancel replays the completed outputs without error.
        let mut reattached = executor.start()?;
        let mut replayed = vec![];
        while let Some(item) = reattached.next().await {
            replayed.push(item?.batch);
        }
        assert!(matches!(
            replayed.as_slice(),
            [ExecutorBatch::SqlCommandResult(_), ExecutorBatch::Complete]
        ));
        Ok(())
    }
}
