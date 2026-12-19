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
use sail_common::runtime::{HandleExt, RuntimeHandle};
use sail_common_datafusion::schema::{PySparkWireOptions, pyspark_wire_record_batch};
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

struct ExecutorTask {
    notifier: oneshot::Sender<()>,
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

/// Drives a single Spark Connect execution across reattachments.
///
/// The underlying DataFusion batch stream and command completion run on `compute`,
/// while `Executor::run` stays on `primary` to keep heartbeats and replay buffering
/// responsive even when `compute` is saturated.
impl Executor {
    pub(crate) fn new(
        metadata: ExecutorMetadata,
        stream: SendableRecordBatchStream,
        heartbeat_interval: Duration,
        mode: ExecutorMode,
        outbound_tz: Arc<str>,
        runtime: RuntimeHandle,
    ) -> Self {
        let reattachable = metadata.reattachable;
        // Capture `initial_schema` before wire batch normalization so `Time32`/`Time64` precisions
        // (`TIME(0|3|6|9)`) and Parquet nanosecond timestamp markers are preserved.
        let initial_schema = matches!(mode, ExecutorMode::Query)
            .then(|| to_spark_schema(stream.schema()).map(Box::new));
        // Keep the batch stream and command completion on the compute runtime across reattachments.
        let output_stream = runtime.compute().spawn_stream(
            Self::output_stream(stream, mode, reattachable, outbound_tz),
            SparkError::from,
        );
        let buffer = if metadata.reattachable {
            ExecutorBuffer::new(EXECUTOR_BUFFER_CAPACITY)
        } else {
            ExecutorBuffer::new(0)
        };
        Self {
            metadata,
            state: Mutex::new(ExecutorState::Pending {
                context: ExecutorTaskContext {
                    initial_schema,
                    output_stream,
                    runtime,
                    heartbeat_interval,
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

    fn output_stream(
        mut stream: SendableRecordBatchStream,
        mode: ExecutorMode,
        reattachable: bool,
        outbound_tz: Arc<str>,
    ) -> BoxStream<'static, SparkResult<Option<ExecutorOutput>>> {
        async_stream::try_stream! {
            let schema = stream.schema();
            match mode {
                ExecutorMode::Query => {
                    let mut empty = true;
                    while let Some(batch) = stream.next().await {
                        let batch = to_arrow_batch(&batch?, &outbound_tz)?;
                        yield Some(ExecutorOutput::new(ExecutorBatch::ArrowBatch(batch)));
                        empty = false;
                    }
                    if empty {
                        let batch = to_arrow_batch(&RecordBatch::new_empty(schema), &outbound_tz)?;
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
        tx: &mpsc::Sender<SparkResult<ExecutorOutput>>,
    ) -> SparkResult<()> {
        let outputs = {
            let buffer = context.buffer.lock()?;
            buffer.iter().cloned().collect::<Vec<_>>()
        };
        for output in outputs {
            tx.send(Ok(output)).await?;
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
        listener: oneshot::Receiver<()>,
        tx: mpsc::Sender<SparkResult<ExecutorOutput>>,
    ) -> ExecutorTaskResult {
        let out = tokio::select! {
            x = Executor::run_internal(&mut context, &tx) => x,
            pause = listener => match pause {
                Ok(()) => return ExecutorTaskResult::Paused(context),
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
                *state = ExecutorState::Failed(SparkError::internal(
                    "task failed due to a previous error",
                ));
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
        let runtime = context.runtime.clone();
        let handle = {
            let span = Span::enter_with_parent("Executor::run", &span);
            runtime
                .primary()
                .spawn(Executor::run(context, listener, tx).in_span(span))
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
        let _ = task.notifier.send(());
        let state = match task.handle.await {
            Ok(ExecutorTaskResult::Paused(context)) => ExecutorState::Pending { context, span },
            Ok(ExecutorTaskResult::Completed) => ExecutorState::Completed {
                buffer: task.buffer,
            },
            Ok(ExecutorTaskResult::Failed(e)) => ExecutorState::Failed(e),
            Err(e) => ExecutorState::Failed(SparkError::from(e)),
        };
        *(self.state.lock()?) = state;
        Ok(())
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

pub(crate) fn to_arrow_batch(
    batch: &RecordBatch,
    outbound_tz: &Arc<str>,
) -> SparkResult<ArrowBatch> {
    let mut output = ArrowBatch::default();
    {
        let wire_options = PySparkWireOptions::connect(Arc::clone(outbound_tz));
        let wire_batch = pyspark_wire_record_batch(batch, &wire_options)?;
        let cursor = Cursor::new(&mut output.data);
        let schema = wire_batch.schema();
        let mut writer = StreamWriter::try_new(cursor, schema.as_ref())?;
        writer.write(wire_batch.as_ref())?;
        output.row_count += wire_batch.num_rows() as i64;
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
            Arc::from("UTC"),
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
                Arc::from("UTC"),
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
}
