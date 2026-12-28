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
use prost::Message;
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::schema::{
    normalize_record_batch, record_batch_has_views, spark_arrow_schema,
};
use sail_telemetry::metrics::MetricRegistry;
use sail_telemetry::telemetry::global_metrics;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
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

impl ExecutorBatch {
    fn payload_bytes(&self) -> usize {
        match self {
            Self::Heartbeat | Self::Complete => 0,
            Self::ArrowBatch(batch) => batch.encoded_len(),
            Self::SqlCommandResult(result) => result.encoded_len(),
            Self::WriteStreamOperationStartResult(result) => result.encoded_len(),
            Self::StreamingQueryCommandResult(result) => result.encoded_len(),
            Self::StreamingQueryManagerCommandResult(result) => result.encoded_len(),
            Self::CheckpointCommandResult(result) => result.encoded_len(),
            Self::Schema(schema) => schema.encoded_len(),
        }
    }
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
    metrics: Option<Arc<MetricRegistry>>,
}

// TODO: use "spark.connect.execute.reattachable.observerRetryBufferSize"
// TODO: limit the size based on serialized message size instead of element count
const EXECUTOR_BUFFER_CAPACITY: usize = 128;

impl ExecutorBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: VecDeque::with_capacity(capacity),
            metrics: if capacity > 0 {
                global_metrics().map(|metrics| metrics.registry)
            } else {
                None
            },
        }
    }

    fn add(&mut self, output: ExecutorOutput) {
        if self.capacity == 0 {
            return;
        }
        if self.inner.len() >= self.capacity {
            self.remove_front(1);
        }
        if let Some(metrics) = &self.metrics {
            metrics
                .spark_executor_buffer_bytes
                .adder(output.batch.payload_bytes() as i64)
                .emit();
        }
        self.inner.push_back(output);
    }

    fn remove_until(&mut self, id: &str) {
        let index = self.inner.iter().position(|x| x.id == id);
        if let Some(index) = index {
            self.remove_front(index + 1);
        }
    }

    fn remove_front(&mut self, count: usize) {
        let removed = self.inner.drain(..count);
        if let Some(metrics) = &self.metrics {
            let bytes = removed.map(|x| x.batch.payload_bytes()).sum::<usize>();
            metrics
                .spark_executor_buffer_bytes
                .adder(-(bytes as i64))
                .emit();
        }
    }

    fn iter(&self) -> impl Iterator<Item = &ExecutorOutput> {
        self.inner.iter()
    }
}

impl Drop for ExecutorBuffer {
    fn drop(&mut self) {
        if self.metrics.is_some() && !self.inner.is_empty() {
            self.remove_front(self.inner.len());
        }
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
    Preparing {
        cancel: oneshot::Sender<()>,
    },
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
    Pausing {
        cancelled: bool,
    },
    Cancelled,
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
    initial_schema: Option<SparkResult<Box<DataType>>>,
    output_stream: BoxStream<'static, SparkResult<Option<ExecutorOutput>>>,
    runtime: RuntimeHandle,
    heartbeat_interval: Duration,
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

pub(crate) type CommandCompletionHandler =
    Box<dyn FnOnce(SchemaRef, Vec<RecordBatch>) -> SparkResult<Option<ExecutorOutput>> + Send>;

impl ExecutorTaskContext {
    async fn send_output(
        buffer: &Arc<Mutex<ExecutorBuffer>>,
        tx: &mpsc::Sender<ExecutorOutput>,
        output: ExecutorOutput,
    ) -> SparkResult<()> {
        {
            let mut buffer = buffer.lock()?;
            buffer.add(output.clone());
        }
        tx.send(output).await?;
        Ok(())
    }
}

enum ExecutorTaskResult {
    Paused(ExecutorTaskContext),
    Cancelled,
    Failed(SparkError),
    Completed,
}

/// Drives a single Spark Connect execution across reattachments.
///
/// The underlying DataFusion batch stream and command completion run on `compute`,
/// while `Executor::run` stays on `primary` to keep heartbeats and replay buffering
/// responsive even when `compute` is saturated.
impl Executor {
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn new(
        metadata: ExecutorMetadata,
        stream: SendableRecordBatchStream,
        heartbeat_interval: Duration,
        mode: ExecutorMode,
        runtime: RuntimeHandle,
    ) -> Self {
        let context = Self::build_context(
            metadata.reattachable,
            stream,
            heartbeat_interval,
            mode,
            runtime,
        );
        Self {
            metadata,
            state: Mutex::new(ExecutorState::Pending {
                context,
                span: Span::enter_with_local_parent("Executor::new"),
            }),
        }
    }

    pub(crate) fn preparing(metadata: ExecutorMetadata) -> (Self, oneshot::Receiver<()>) {
        let (cancel, listener) = oneshot::channel();
        let executor = Self {
            metadata,
            state: Mutex::new(ExecutorState::Preparing { cancel }),
        };
        (executor, listener)
    }

    fn build_context(
        reattachable: bool,
        stream: SendableRecordBatchStream,
        heartbeat_interval: Duration,
        mode: ExecutorMode,
        runtime: RuntimeHandle,
    ) -> ExecutorTaskContext {
        let initial_schema = matches!(mode, ExecutorMode::Query)
            .then(|| to_spark_schema(stream.schema()).map(Box::new));
        // Keep the batch stream and command completion on the compute runtime across reattachments.
        let output_stream = runtime.compute().spawn_stream(
            Self::output_stream(stream, mode, reattachable),
            SparkError::from,
        );
        let buffer = if reattachable {
            ExecutorBuffer::new(EXECUTOR_BUFFER_CAPACITY)
        } else {
            ExecutorBuffer::new(0)
        };
        ExecutorTaskContext {
            initial_schema,
            output_stream,
            runtime,
            heartbeat_interval,
            buffer: Arc::new(Mutex::new(buffer)),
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

    fn output_stream(
        mut stream: SendableRecordBatchStream,
        mode: ExecutorMode,
        reattachable: bool,
    ) -> BoxStream<'static, SparkResult<Option<ExecutorOutput>>> {
        async_stream::try_stream! {
            let schema = stream.schema();
            match mode {
                ExecutorMode::Query => {
                    let mut empty = true;
                    while let Some(batch) = stream.next().await {
                        let batch = to_arrow_batch(&batch?)?;
                        yield Some(ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)));
                        empty = false;
                    }
                    if empty {
                        let batch = to_arrow_batch(&RecordBatch::new_empty(schema))?;
                        yield Some(ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)));
                    }
                }
                ExecutorMode::Command { completion } => {
                    let mut batches = vec![];
                    while let Some(batch) = stream.next().await {
                        batches.push(batch?);
                        // Bound read-ahead while the response stream is paused.
                        yield None;
                    }
                    if let Some(output) = completion(schema, batches)? {
                        yield Some(output);
                    }
                }
            }
            if reattachable {
                yield Some(ExecutorOutput::complete());
            }
        }
        .boxed()
    }

    async fn run_internal(
        context: &mut ExecutorTaskContext,
        tx: &mpsc::Sender<ExecutorOutput>,
    ) -> SparkResult<()> {
        let outputs = {
            let buffer = context.buffer.lock()?;
            buffer.iter().cloned().collect::<Vec<_>>()
        };
        for output in outputs {
            tx.send(output).await?;
        }
        // Spark clients expect the query schema before any heartbeat, even when
        // compute cannot poll the first batch yet.
        if let Some(schema) = context.initial_schema.take() {
            let output = ExecutorOutput::new(ExecutorBatch::Schema(schema?));
            ExecutorTaskContext::send_output(&context.buffer, tx, output).await?;
        }
        let heartbeat = tokio::time::sleep(context.heartbeat_interval);
        tokio::pin!(heartbeat);
        loop {
            let output = tokio::select! {
                item = context.output_stream.next() => match item.transpose()? {
                    Some(Some(output)) => output,
                    Some(None) => continue,
                    None => return Ok(()),
                },
                _ = &mut heartbeat => {
                    // FIXME: non-reattachable clients cannot refresh session activity by releasing heartbeat responses
                    ExecutorOutput::new(ExecutorBatch::Heartbeat)
                }
            };
            let complete = matches!(output.batch, ExecutorBatch::Complete);
            if complete {
                // Drop the compute stream before `send_output` so a pause here replays
                // `Complete` from the buffer without keeping the producer alive.
                context.output_stream = stream::empty().boxed();
            }
            ExecutorTaskContext::send_output(&context.buffer, tx, output).await?;
            if complete {
                return Ok(());
            }
            heartbeat
                .as_mut()
                .reset(tokio::time::Instant::now() + context.heartbeat_interval);
        }
    }

    async fn run(
        mut context: ExecutorTaskContext,
        listener: oneshot::Receiver<ExecutorSignal>,
        tx: mpsc::Sender<ExecutorOutput>,
        err_tx: oneshot::Sender<SparkError>,
    ) -> ExecutorTaskResult {
        let out = tokio::select! {
            x = Executor::run_internal(&mut context, &tx) => x,
            signal = listener => match signal {
                Ok(ExecutorSignal::Pause) => return ExecutorTaskResult::Paused(context),
                Ok(ExecutorSignal::Cancel) => {
                    drop(context);
                    let _ = err_tx.send(SparkError::internal("operation interrupted"));
                    return ExecutorTaskResult::Cancelled;
                }
                Err(_) => Err(SparkError::internal("query cancelled because its executor was dropped")),
            },
        };
        match out {
            Ok(()) => ExecutorTaskResult::Completed,
            Err(SparkError::SendError(_)) => ExecutorTaskResult::Paused(context),
            Err(e) => {
                let _ = err_tx.send(e);
                // TODO: track the original error in the task result
                ExecutorTaskResult::Failed(SparkError::internal(
                    "task failed while executing the plan",
                ))
            }
        }
    }

    pub(crate) fn attach_and_start(
        &self,
        stream: SendableRecordBatchStream,
        heartbeat_interval: Duration,
        mode: ExecutorMode,
        runtime: RuntimeHandle,
    ) -> SparkResult<BoxStream<'static, SparkResult<ExecutorOutput>>> {
        let mut state = self.state.lock()?;
        match mem::replace(state.deref_mut(), ExecutorState::Idle) {
            ExecutorState::Preparing { cancel: _ } => {
                let context = Self::build_context(
                    self.metadata.reattachable,
                    stream,
                    heartbeat_interval,
                    mode,
                    runtime,
                );
                let span = Span::enter_with_local_parent("Executor::new");
                *state = ExecutorState::Pending { context, span };
                Self::start_locked(&mut state)
            }
            ExecutorState::Cancelled => {
                *state = ExecutorState::Cancelled;
                Err(SparkError::internal("operation interrupted"))
            }
            x => {
                *state = x;
                Err(SparkError::internal("task is not in preparing state"))
            }
        }
    }

    pub(crate) fn start(&self) -> SparkResult<BoxStream<'static, SparkResult<ExecutorOutput>>> {
        let mut state = self.state.lock()?;
        Self::start_locked(&mut state)
    }

    fn start_locked(
        state: &mut ExecutorState,
    ) -> SparkResult<BoxStream<'static, SparkResult<ExecutorOutput>>> {
        let (context, span) = match mem::replace(state, ExecutorState::Idle) {
            ExecutorState::Pending { context, span } => (context, span),
            ExecutorState::Completed { buffer } => {
                let outputs = buffer.lock()?.iter().cloned().collect::<Vec<_>>();
                *state = ExecutorState::Completed { buffer };
                return Ok(Box::pin(stream::iter(outputs.into_iter().map(Ok))));
            }
            ExecutorState::Failed(e) => {
                *state = ExecutorState::Failed(SparkError::internal(
                    "task failed due to a previous error",
                ));
                return Err(e);
            }
            x @ ExecutorState::Idle => {
                *state = x;
                return Err(SparkError::internal("task context not found for operation"));
            }
            x @ ExecutorState::Preparing { .. } => {
                *state = x;
                return Err(SparkError::internal("task is still preparing"));
            }
            x @ ExecutorState::Running { .. } => {
                *state = x;
                return Err(SparkError::internal("task is already running"));
            }
            x @ ExecutorState::Pausing { .. } => {
                *state = x;
                return Err(SparkError::internal("task is being paused"));
            }
            ExecutorState::Cancelled => {
                *state = ExecutorState::Cancelled;
                return Err(SparkError::internal("operation interrupted"));
            }
        };
        let (tx, mut rx) = mpsc::channel(1);
        let (err_tx, err_rx) = oneshot::channel();
        let (notifier, listener) = oneshot::channel();
        let buffer = Arc::clone(&context.buffer);
        let runtime = context.runtime.clone();
        let handle = {
            let span = Span::enter_with_parent("Executor::run", &span);
            runtime
                .primary()
                .spawn(Executor::run(context, listener, tx, err_tx).in_span(span))
        };
        *state = ExecutorState::Running {
            task: ExecutorTask {
                notifier,
                handle,
                buffer,
            },
            span,
        };
        let responses = async_stream::stream! {
            while let Some(output) = rx.recv().await {
                yield Ok(output);
            }
            if let Ok(err) = err_rx.await {
                yield Err(err);
            }
        };
        Ok(Box::pin(responses))
    }

    pub(crate) async fn pause_if_running(&self) -> SparkResult<()> {
        let (task, span) = {
            let mut state = self.state.lock()?;
            match mem::replace(state.deref_mut(), ExecutorState::Idle) {
                ExecutorState::Running { task, span } => {
                    *state = ExecutorState::Pausing { cancelled: false };
                    (task, span)
                }
                x => {
                    *state = x;
                    return Ok(());
                }
            }
        };
        let _ = task.notifier.send(ExecutorSignal::Pause);
        let result = task.handle.await;
        let mut state = self.state.lock()?;
        if matches!(*state, ExecutorState::Pausing { cancelled: true }) {
            *state = ExecutorState::Cancelled;
            return Ok(());
        }
        *state = match result {
            Ok(ExecutorTaskResult::Paused(context)) => ExecutorState::Pending { context, span },
            Ok(ExecutorTaskResult::Cancelled) => ExecutorState::Cancelled,
            Ok(ExecutorTaskResult::Completed) => ExecutorState::Completed {
                buffer: task.buffer,
            },
            Ok(ExecutorTaskResult::Failed(e)) => ExecutorState::Failed(e),
            Err(e) => ExecutorState::Failed(SparkError::from(e)),
        };
        Ok(())
    }

    pub(crate) async fn cancel(&self) -> SparkResult<()> {
        let task = {
            let mut state = self.state.lock()?;
            match mem::replace(state.deref_mut(), ExecutorState::Cancelled) {
                ExecutorState::Preparing { cancel } => {
                    drop(state);
                    let _ = cancel.send(());
                    return Ok(());
                }
                ExecutorState::Running { task, span: _ } => {
                    *state = ExecutorState::Pausing { cancelled: true };
                    task
                }
                ExecutorState::Pausing { .. } => {
                    *state = ExecutorState::Pausing { cancelled: true };
                    return Ok(());
                }
                ExecutorState::Idle
                | ExecutorState::Pending { .. }
                | ExecutorState::Completed { .. }
                | ExecutorState::Cancelled
                | ExecutorState::Failed(_) => {
                    return Ok(());
                }
            }
        };
        let _ = task.notifier.send(ExecutorSignal::Cancel);
        let _ = task.handle.await;
        *(self.state.lock()?) = ExecutorState::Cancelled;
        Ok(())
    }

    pub(crate) fn release(&self, response_id: String) -> SparkResult<()> {
        let state = self.state.lock()?;
        let buffer = match state.deref() {
            ExecutorState::Running { task, span: _ } => &task.buffer,
            ExecutorState::Pending { context, span: _ } => &context.buffer,
            ExecutorState::Completed { buffer } => buffer,
            ExecutorState::Idle
            | ExecutorState::Preparing { .. }
            | ExecutorState::Failed(_)
            | ExecutorState::Pausing { .. }
            | ExecutorState::Cancelled => {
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
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use tokio::runtime::Builder;

    use super::*;

    #[test]
    fn heartbeat_continues_while_compute_is_blocked() -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let busy = compute.spawn(async move {
            let _ = started.send(());
            blocked.recv_timeout(Duration::from_secs(10))
        });
        primary.block_on(ready)?;
        let input = RecordBatchStreamAdapter::new(Arc::new(Schema::empty()), stream::empty());
        let executor = Executor::new(
            ExecutorMetadata {
                operation_id: "test".into(),
                tags: vec![],
                reattachable: true,
            },
            Box::pin(input),
            Duration::from_millis(50),
            ExecutorMode::Query,
            RuntimeHandle::new(primary.handle().clone(), compute.handle().clone()),
        );
        let mut responses = executor.start()?;
        primary.block_on(async {
            let mut next_batch = async || -> Result<_, Box<dyn std::error::Error>> {
                let output = tokio::time::timeout(Duration::from_secs(5), responses.next())
                    .await?
                    .ok_or("missing response while compute is blocked")??;
                Ok(output.batch)
            };
            assert!(matches!(next_batch().await?, ExecutorBatch::Schema(_)));
            assert!(matches!(next_batch().await?, ExecutorBatch::Heartbeat));
            release.send(())?;
            busy.await??;
            Ok(())
        })
    }

    #[test]
    #[expect(clippy::panic)]
    fn compute_panic_is_reported_as_stream_error_and_transitions_to_failed()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        for reattachable in [false, true] {
            let input = RecordBatchStreamAdapter::new(
                Arc::new(Schema::empty()),
                stream::once(async move {
                    panic!("compute stream panic");
                }),
            );
            let executor = Executor::new(
                ExecutorMetadata {
                    operation_id: format!("test-panic-{reattachable}"),
                    tags: vec![],
                    reattachable,
                },
                Box::pin(input),
                Duration::from_secs(5),
                ExecutorMode::Query,
                runtime.clone(),
            );
            let mut responses = executor.start()?;
            primary.block_on(async {
                let first = responses
                    .next()
                    .await
                    .ok_or("missing initial schema response")??;
                assert!(matches!(first.batch, ExecutorBatch::Schema(_)));
                let second = responses
                    .next()
                    .await
                    .ok_or("missing panic error response")?;
                let error = second
                    .err()
                    .ok_or("expected error response after compute panic")?;
                assert!(
                    error.to_string().contains("compute stream panic"),
                    "unexpected error: {error}"
                );
                assert!(responses.next().await.is_none());
                executor.pause_if_running().await?;
                assert!(executor.start().is_err());
                Ok::<_, Box<dyn std::error::Error>>(())
            })?;
        }
        Ok(())
    }

    struct DropSignal(Option<oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    #[test]
    fn cancel_preparing_executor_notifies_and_rejects_attach()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let compute = Builder::new_multi_thread().worker_threads(1).build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let (executor, cancel_rx) = Executor::preparing(ExecutorMetadata {
            operation_id: "test-preparing".into(),
            tags: vec![],
            reattachable: true,
        });
        primary.block_on(async {
            executor.cancel().await?;
            cancel_rx.await?;
            let (dropped_tx, dropped_rx) = oneshot::channel();
            let guard = DropSignal(Some(dropped_tx));
            let input = RecordBatchStreamAdapter::new(
                Arc::new(Schema::empty()),
                async_stream::try_stream! {
                    let _guard = guard;
                    futures::future::pending::<()>().await;
                    yield RecordBatch::new_empty(Arc::new(Schema::empty()));
                },
            );
            assert!(
                executor
                    .attach_and_start(
                        Box::pin(input),
                        Duration::from_secs(5),
                        ExecutorMode::Query,
                        runtime,
                    )
                    .is_err()
            );
            tokio::time::timeout(Duration::from_secs(5), dropped_rx).await??;
            Ok(())
        })
    }

    #[test]
    fn cancel_running_executor_drops_stream_and_delivers_error_when_channel_is_full()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let compute = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        for reattachable in [false, true] {
            let (started_tx, started_rx) = oneshot::channel();
            let (dropped_tx, dropped_rx) = oneshot::channel();
            let input = RecordBatchStreamAdapter::new(
                Arc::new(Schema::empty()),
                async_stream::try_stream! {
                    let _guard = DropSignal(Some(dropped_tx));
                    let _ = started_tx.send(());
                    futures::future::pending::<()>().await;
                    yield RecordBatch::new_empty(Arc::new(Schema::empty()));
                },
            );
            let (executor, _cancel_rx) = Executor::preparing(ExecutorMetadata {
                operation_id: format!("test-running-cancel-{reattachable}"),
                tags: vec![],
                reattachable,
            });
            let mut responses = executor.attach_and_start(
                Box::pin(input),
                Duration::from_secs(5),
                ExecutorMode::Query,
                runtime.clone(),
            )?;
            primary.block_on(async {
                // `started_rx` fires only after `run_internal` has already sent the initial
                // `Schema` into the capacity-1 response channel.
                tokio::time::timeout(Duration::from_secs(5), started_rx).await??;
                tokio::time::timeout(Duration::from_secs(5), executor.cancel()).await??;
                tokio::time::timeout(Duration::from_secs(5), dropped_rx).await??;
                assert!(executor.start().is_err());

                let first = responses
                    .next()
                    .await
                    .ok_or("missing initial schema response")??;
                assert!(matches!(first.batch, ExecutorBatch::Schema(_)));
                let second = responses
                    .next()
                    .await
                    .ok_or("missing interruption error after buffered schema")?;
                let error = second
                    .err()
                    .ok_or("expected interruption error instead of clean EOF")?;
                assert!(
                    error.to_string().contains("operation interrupted"),
                    "unexpected error: {error}"
                );
                assert!(responses.next().await.is_none());
                Ok::<_, Box<dyn std::error::Error>>(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn cancel_does_not_block_when_execution_fails_with_full_response_channel()
    -> Result<(), Box<dyn std::error::Error>> {
        let primary = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let compute = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
        let input = RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::once(async {
                Err(datafusion::common::DataFusionError::Execution(
                    "boom".into(),
                ))
            }),
        );
        let (executor, _cancel_rx) = Executor::preparing(ExecutorMetadata {
            operation_id: "test-fail-with-full-channel".into(),
            tags: vec![],
            reattachable: false,
        });
        let mut responses = executor.attach_and_start(
            Box::pin(input),
            Duration::from_secs(5),
            ExecutorMode::Query,
            runtime,
        )?;
        primary.block_on(async {
            // Even without draining the initial `Schema` from the capacity-1 channel,
            // `Executor::run` must finish delivering the terminal error without blocking.
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let finished = matches!(
                        &*executor.state.lock().map_err(|e| e.to_string())?,
                        ExecutorState::Running { task, .. } if task.handle.is_finished()
                    );
                    if finished {
                        break Ok::<_, String>(());
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await??;
            tokio::time::timeout(Duration::from_secs(5), executor.cancel()).await??;

            let first = responses
                .next()
                .await
                .ok_or("missing initial schema response")??;
            assert!(matches!(first.batch, ExecutorBatch::Schema(_)));
            let second = responses
                .next()
                .await
                .ok_or("missing execution error response")?;
            let error = second.err().ok_or("expected execution error")?;
            assert!(
                error.to_string().contains("boom"),
                "unexpected error: {error}"
            );
            assert!(responses.next().await.is_none());
            Ok(())
        })
    }
}
