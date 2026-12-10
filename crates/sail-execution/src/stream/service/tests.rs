// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_flight::flight_service_server::FlightServiceServer;
use datafusion::arrow::array::{
    Array, ArrayRef, Decimal256Array, DictionaryArray, Int32Array, Int64Array, ListViewArray,
    MapArray, NullArray, RecordBatch, RecordBatchOptions, RunArray, StringArray, StringViewArray,
    StructArray, UInt64Array, UnionArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, Int32Type, Schema, SchemaRef, UnionFields, i256,
};
use datafusion::common::DataFusionError;
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use sail_common::actor::{ActorContext, ActorSystem};
use sail_common::runtime::RuntimeHandle;
use sail_common::server::ServerBuilder;
use sail_common_datafusion::error::{
    CommonErrorCause, PythonErrorCause, RemoteError, StreamAbortedError,
};
use sail_python_udf::error::PyErrExtractor;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_util::task::AbortOnDropHandle;
use tonic::body::Body;
use tonic::codegen::http::Request;
use tonic::server::NamedService;
use tower::Service;

use crate::driver::DriverOptions;
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{DriverId, JobId, TaskAttempt, TaskKey, TaskStreamKey, TaskStreamKeySet};
use crate::rpc::{ClientOptions, server_options};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::r#gen::TaskStreamTicket;
use crate::stream::local::LocalStreamManager;
use crate::stream::local::memory::MemoryStream;
use crate::stream::local::queue::StreamMemory;
use crate::stream::reader::TaskStreamSource;
use crate::stream::service::client::decode_task_stream;
use crate::stream::service::server::encode_task_stream;
use crate::stream::service::{
    TaskStreamFetcher, TaskStreamFlightClient, TaskStreamFlightServer, TaskStreamKeyDecoder,
    TaskStreamOwner,
};
use crate::task::definition::{
    TaskDefinition, TaskOutput, TaskOutputDistribution, TaskOutputLocator,
};
use crate::task_runner::TaskRunnerActor;
use crate::test_utils::{
    BlockingGate, TestError, encode_memory_plan, fetch_local_streams,
    run_paused_single_blocking_thread, run_task_batch, task_context_with_shuffle,
    test_config_and_runtime, test_task_runner, yield_tasks,
};

#[test]
fn ticket_has_the_channels_of_several_tasks() -> Result<(), TestError> {
    let ticket = TaskStreamTicket {
        job_id: 7,
        stage: 3,
        partition: vec![0, 5, 2],
        attempt: vec![1, 0, 0],
        channel: vec![4, 0],
        release: false,
    };
    let keys = TaskStreamKeySet::decode(&ticket.encode_to_vec())?;
    let expected = TaskStreamKeySet {
        job_id: JobId::from(7),
        stage: 3,
        tasks: vec![(0, 1), (5, 0), (2, 0)],
        channels: vec![4, 0],
        release: false,
    };
    assert_eq!(keys, expected);
    // The ticket of a reader that releases the streams.
    let ticket = TaskStreamTicket {
        release: true,
        ..ticket
    };
    let keys = TaskStreamKeySet::decode(&ticket.encode_to_vec())?;
    let expected = TaskStreamKeySet {
        release: true,
        ..expected
    };
    assert_eq!(keys, expected);
    let key = |partition, attempt, channel| TaskStreamKey {
        job_id: JobId::from(7),
        stage: 3,
        partition,
        attempt,
        channel,
    };
    assert_eq!(
        keys.keys().collect::<Vec<_>>(),
        vec![
            key(0, 1, 4),
            key(0, 1, 0),
            key(5, 0, 4),
            key(5, 0, 0),
            key(2, 0, 4),
            key(2, 0, 0),
        ]
    );
    // The ticket for a single stream has one task and one channel.
    let ticket = TaskStreamTicket {
        job_id: 7,
        stage: 3,
        partition: vec![0],
        attempt: vec![0],
        channel: vec![0],
        release: false,
    };
    assert_eq!(TaskStreamKey::try_from(ticket.clone())?, key(0, 0, 0));
    let keys = TaskStreamKeySet::decode(&ticket.encode_to_vec())?;
    assert_eq!(keys, key(0, 0, 0).into());
    Ok(())
}

#[test]
fn ticket_without_tasks_or_channels_is_rejected() {
    let ticket = |partition: &[u64], attempt: &[u64], channel: &[u64]| TaskStreamTicket {
        job_id: 7,
        stage: 3,
        partition: partition.to_vec(),
        attempt: attempt.to_vec(),
        channel: channel.to_vec(),
        release: false,
    };
    for invalid in [
        ticket(&[], &[], &[]),
        ticket(&[], &[], &[0]),
        ticket(&[0], &[0], &[]),
        ticket(&[0, 1], &[0], &[0]),
        ticket(&[0], &[0, 1], &[0]),
    ] {
        let result = TaskStreamKeySet::decode(&invalid.encode_to_vec());
        assert!(result.is_err_and(|e| e.code() == tonic::Code::InvalidArgument));
        let result = TaskStreamKey::try_from(invalid);
        assert!(result.is_err_and(|e| e.code() == tonic::Code::InvalidArgument));
    }
    // The driver serves a single stream per request.
    for several in [ticket(&[0, 1], &[0, 0], &[0]), ticket(&[0], &[0], &[0, 1])] {
        assert!(TaskStreamKeySet::decode(&several.encode_to_vec()).is_ok());
        let result = TaskStreamKey::try_from(several);
        assert!(result.is_err_and(|e| e.code() == tonic::Code::InvalidArgument));
    }
}

fn dictionary_schema() -> SchemaRef {
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    Arc::new(Schema::new(vec![
        Field::new("k", dictionary, true),
        Field::new("v", DataType::Int32, false),
    ]))
}

/// Creates a batch whose dictionary has only the given values, in the given order.
fn dictionary_batch(values: &[&str], start: i32) -> Result<RecordBatch, TestError> {
    let keys = Int32Array::from_iter_values((0..values.len() as i32).rev());
    let keys = DictionaryArray::<Int32Type>::try_new(
        keys,
        Arc::new(StringArray::from_iter_values(values.iter().copied())),
    )?;
    let numbers = Int32Array::from_iter_values(start..start + values.len() as i32);
    Ok(RecordBatch::try_new(
        dictionary_schema(),
        vec![Arc::new(keys), Arc::new(numbers)],
    )?)
}

fn rows(batch: &RecordBatch) -> Result<Vec<(String, i32)>, TestError> {
    let keys: ArrayRef = cast(batch.column(0), &DataType::Utf8)?;
    let keys = keys
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("invalid keys")?;
    let numbers = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("invalid numbers")?;
    Ok((0..batch.num_rows())
        .map(|i| (keys.value(i).to_string(), numbers.value(i)))
        .collect())
}

#[tokio::test]
async fn batches_of_several_tasks_are_encoded_in_one_stream() -> Result<(), TestError> {
    // Each task has its own dictionaries, which also differ from one batch to the next.
    let tasks = [
        vec![
            dictionary_batch(&["a", "b"], 0)?,
            dictionary_batch(&["c"], 10)?,
        ],
        vec![
            dictionary_batch(&["x", "y", "z"], 20)?,
            dictionary_batch(&["b", "a"], 30)?,
        ],
        vec![dictionary_batch(&["a"], 40)?],
    ];
    let mut expected = vec![];
    for batch in tasks.iter().flatten() {
        expected.extend(rows(batch)?);
    }
    expected.sort();
    for compression in [
        ShuffleCompression::None,
        ShuffleCompression::Lz4,
        ShuffleCompression::Zstd,
    ] {
        let sources = tasks.iter().map(|batches| {
            let batches = batches.clone().into_iter().map(Ok);
            Box::pin(futures::stream::iter(batches)) as TaskStreamSource
        });
        let source = Box::pin(futures::stream::select_all(sources)) as TaskStreamSource;
        let runtime = RuntimeHandle::current();
        let data = encode_task_stream(source, compression, &runtime).map_err(|e| e.to_string())?;
        let batches: Vec<RecordBatch> = decode_task_stream(data, dictionary_schema(), &runtime)
            .try_collect()
            .await?;
        assert_eq!(batches.len(), 5);
        let mut actual = vec![];
        for batch in &batches {
            assert_eq!(batch.schema(), dictionary_schema());
            actual.extend(rows(batch)?);
        }
        actual.sort();
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[tokio::test]
async fn batches_of_tasks_with_different_nullability_are_encoded_in_one_stream()
-> Result<(), TestError> {
    // The tasks of a stage can run different inputs of a union, which passes on the
    // batches of its inputs as they are. So the batches of one task can declare a
    // column as non-nullable, while the batches of another task have nulls in it.
    // The schema of the stage, which the streams are created with, has a nullable column.
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let strict = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batches = [
        RecordBatch::try_new(strict, vec![Arc::new(Int64Array::from(vec![1, 2]))])?,
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![None::<i64>]))],
        )?,
    ];
    let mut sources = vec![];
    for (partition, batch) in batches.into_iter().enumerate() {
        let key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition,
            attempt: 0,
        };
        let memory = Arc::new(StreamMemory::new(usize::MAX));
        let (mut sink, mut streams) =
            MemoryStream::create(&key, vec![vec![]], 1, None, memory, schema.clone());
        sink.write(vec![Some(batch)]).await?;
        sink.commit().await?;
        let stream = streams.first_mut().ok_or("missing stream")?;
        sources.push(stream.subscribe()?);
    }
    // The batch of the task without nulls is the first one that is encoded.
    let source = Box::pin(futures::stream::iter(sources).flatten()) as TaskStreamSource;
    let runtime = RuntimeHandle::current();
    let data = encode_task_stream(source, ShuffleCompression::None, &runtime)
        .map_err(|e| e.to_string())?;
    let batches: Vec<RecordBatch> = decode_task_stream(data, schema.clone(), &runtime)
        .try_collect()
        .await?;
    let rows = batches
        .iter()
        .map(RecordBatch::num_rows)
        .collect::<Vec<_>>();
    assert_eq!(rows, [2, 1]);
    assert!(batches.iter().all(|batch| batch.schema() == schema));
    assert_eq!(batches[1].column(0).null_count(), 1);
    Ok(())
}

#[test]
fn flight_body_is_polled_on_the_primary_runtime() -> Result<(), TestError> {
    use tokio::runtime::{Handle, Runtime};

    let primary = Runtime::new()?;
    let compute = Runtime::new()?;
    let primary_id = primary.handle().id();
    let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
    let body = futures::stream::once(async move {
        assert_eq!(Handle::current().id(), primary_id);
        Err(tonic::Status::unavailable("connection closed"))
    });
    let batches = decode_task_stream(body, Arc::new(Schema::empty()), &runtime);
    let result = compute.block_on(batches.try_collect::<Vec<_>>());
    assert!(matches!(result, Err(error) if error.to_string().contains("connection closed")));
    Ok(())
}

#[test]
fn flight_fetch_connects_on_primary_runtime() -> Result<(), TestError> {
    use tokio::runtime::Builder;

    let primary = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    // Keep I/O and timers disabled on compute so connecting or polling there fails.
    let compute = Builder::new_multi_thread().worker_threads(1).build()?;
    let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());

    let (client, _server) = primary.block_on(spawn_flight_client_on(
        "flight_primary_connect_test",
        Box::new(EmptyStreamFetcher(Arc::new(AtomicUsize::new(0)))),
        runtime,
    ))?;
    let keys = TaskStreamKeySet::from(TaskStreamKey {
        job_id: JobId::from(1),
        stage: 0,
        partition: 0,
        attempt: 0,
        channel: 0,
    });
    let batches: Vec<RecordBatch> = compute.block_on(async {
        let stream = client
            .fetch_task_streams(keys, Arc::new(Schema::empty()))
            .await?;
        Ok::<_, TestError>(stream.try_collect().await?)
    })?;
    assert!(batches.is_empty());
    Ok(())
}

#[test]
fn flight_encoding_runs_on_compute_runtime() -> Result<(), TestError> {
    use tokio::runtime::{Handle, Runtime};

    let primary = Runtime::new()?;
    let compute = Runtime::new()?;
    let compute_id = compute.handle().id();
    let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
    let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let source = Box::pin(futures::stream::once(async move {
        assert_eq!(Handle::current().id(), compute_id);
        Ok(batch)
    })) as TaskStreamSource;
    let encoded = primary.block_on(async {
        let data = encode_task_stream(source, ShuffleCompression::None, &runtime)
            .map_err(|e| e.to_string())?;
        data.try_collect::<Vec<_>>()
            .await
            .map_err(|e| e.to_string())
    })?;
    assert!(!encoded.is_empty());
    Ok(())
}

#[test]
#[expect(clippy::panic)]
fn flight_encoding_panic_is_reported_as_status_error() -> Result<(), TestError> {
    use tokio::runtime::Runtime;

    let primary = Runtime::new()?;
    let compute = Runtime::new()?;
    let runtime = RuntimeHandle::new(primary.handle().clone(), compute.handle().clone());
    async fn panic_item() -> Result<RecordBatch, TaskStreamError> {
        panic!("encoder stream panic");
    }

    let source = Box::pin(futures::stream::once(panic_item())) as TaskStreamSource;
    let result = primary.block_on(async {
        let data = encode_task_stream(source, ShuffleCompression::None, &runtime)?;
        data.try_collect::<Vec<_>>().await
    });
    match result {
        Err(status) => {
            assert_eq!(status.code(), tonic::Code::Internal);
            assert!(
                status.message().contains("encoder stream panic"),
                "unexpected status: {status}"
            );
            Ok(())
        }
        Ok(_) => Err("expected internal status after compute panic".into()),
    }
}

/// A fetcher of streams that have no data. It counts the requests.
struct EmptyStreamFetcher(Arc<AtomicUsize>);

#[tonic::async_trait]
impl TaskStreamFetcher<TaskStreamKeySet> for EmptyStreamFetcher {
    async fn fetch(
        &self,
        _key: TaskStreamKeySet,
        sender: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ExecutionResult<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let _ = sender.send(Ok(Box::pin(futures::stream::empty())));
        Ok(())
    }
}

/// A service that gets each request after a delay, as the service of a busy server does.
#[derive(Clone)]
struct LateService<S>(S);

impl<S: NamedService> NamedService for LateService<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<Request<Body>> for LateService<S>
where
    S: Service<Request<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let mut service = self.0.clone();
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            service.call(request).await
        })
    }
}

#[tokio::test]
async fn worker_server_keeps_connection_with_many_unread_tickets() -> Result<(), TestError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let count = Arc::new(AtomicUsize::new(0));
    let fetcher = EmptyStreamFetcher(count.clone());
    let runtime = RuntimeHandle::current();
    let server = TaskStreamFlightServer::<TaskStreamKeySet>::new(
        Box::new(fetcher),
        ShuffleCompression::None,
        runtime.clone(),
    );
    let service = LateService(FlightServiceServer::new(server));
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        ServerBuilder::new("test", server_options())
            .add_service(service, None)
            .await
            .serve(listener, std::future::pending())
            .await
            .map_err(|e| e.to_string())
    }));
    let options = ClientOptions {
        enable_tls: false,
        host: address.ip().to_string(),
        port: address.port(),
        flight_connection_count: NonZeroUsize::MIN,
        flight_initial_stream_window_size: None,
        flight_initial_connection_window_size: None,
        runtime,
    };
    let client = TaskStreamFlightClient::new(options, TaskStreamOwner::Worker);
    // With 1,000 partitions on 4 workers, the ticket of a reader has the 250 tasks of a
    // worker. The server receives 1,000 such tickets before it reads the first one.
    let mut keys = TaskStreamKeySet::from(TaskStreamKey {
        job_id: JobId::from(1),
        stage: 0,
        partition: 0,
        attempt: 0,
        channel: 0,
    });
    keys.tasks = (0..250).map(|i| (4 * i, 0)).collect();
    let schema = Arc::new(Schema::empty());
    let mut readers = JoinSet::new();
    for _ in 0..1000 {
        let (client, keys, schema) = (client.clone(), keys.clone(), schema.clone());
        readers.spawn(async move {
            let stream = client.fetch_task_streams(keys, schema).await;
            let stream = stream.map_err(|e| e.to_string())?;
            // The stream has no data. Reading it to the end fails if the server has
            // closed the connection.
            let batches: Vec<RecordBatch> =
                stream.try_collect().await.map_err(|e| e.to_string())?;
            Ok::<_, String>(batches.len())
        });
    }
    while let Some(result) = readers.join_next().await {
        assert_eq!(result??, 0);
    }
    assert_eq!(count.load(Ordering::SeqCst), 1000);
    Ok(())
}

async fn spawn_flight_client(
    name: &'static str,
    fetcher: Box<dyn TaskStreamFetcher<TaskStreamKeySet>>,
) -> Result<
    (
        TaskStreamFlightClient,
        AbortOnDropHandle<Result<(), String>>,
    ),
    TestError,
> {
    spawn_flight_client_on(name, fetcher, RuntimeHandle::current()).await
}

async fn spawn_flight_client_on(
    name: &'static str,
    fetcher: Box<dyn TaskStreamFetcher<TaskStreamKeySet>>,
    runtime: RuntimeHandle,
) -> Result<
    (
        TaskStreamFlightClient,
        AbortOnDropHandle<Result<(), String>>,
    ),
    TestError,
> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = TaskStreamFlightServer::<TaskStreamKeySet>::new(
        fetcher,
        ShuffleCompression::None,
        runtime.clone(),
    );
    let service = FlightServiceServer::new(server);
    let handle = AbortOnDropHandle::new(tokio::spawn(async move {
        ServerBuilder::new(name, server_options())
            .add_service(service, None)
            .await
            .serve(listener, std::future::pending())
            .await
            .map_err(|e| e.to_string())
    }));
    let options = ClientOptions {
        enable_tls: false,
        host: address.ip().to_string(),
        port: address.port(),
        flight_connection_count: NonZeroUsize::MIN,
        flight_initial_stream_window_size: None,
        flight_initial_connection_window_size: None,
        runtime,
    };
    Ok((
        TaskStreamFlightClient::new(options, TaskStreamOwner::Worker),
        handle,
    ))
}

#[tokio::test]
async fn aborted_task_stream_round_trips_over_flight_with_and_without_cause()
-> Result<(), TestError> {
    struct AbortedFetcher(Option<RemoteError>);

    #[tonic::async_trait]
    impl TaskStreamFetcher<TaskStreamKeySet> for AbortedFetcher {
        async fn fetch(
            &self,
            _key: TaskStreamKeySet,
            sender: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
        ) -> ExecutionResult<()> {
            let err = TaskStreamError::aborted(self.0.clone());
            let _ = sender.send(Ok(Box::pin(futures::stream::iter([Err(err)]))));
            Ok(())
        }
    }

    for remote in [
        None,
        Some(RemoteError {
            cause: CommonErrorCause::Python(PythonErrorCause {
                summary: "ValueError: bad row".to_string(),
                traceback: None,
            }),
        }),
    ] {
        let (client, _server) =
            spawn_flight_client("test", Box::new(AbortedFetcher(remote.clone()))).await?;
        let keys = TaskStreamKeySet::from(TaskStreamKey {
            job_id: JobId::from(1),
            stage: 0,
            partition: 0,
            attempt: 0,
            channel: 0,
        });
        let mut stream = client
            .fetch_task_streams(keys, Arc::new(Schema::empty()))
            .await?;
        let next = stream.next().await;
        match (&remote, next) {
            (None, Some(Err(err @ TaskStreamError::Aborted(StreamAbortedError(None))))) => {
                let df_err = DataFusionError::External(Box::new(err));
                assert!(matches!(
                    CommonErrorCause::new::<PyErrExtractor>(&df_err),
                    CommonErrorCause::StreamAborted(None)
                ));
            }
            (
                Some(_),
                Some(Err(
                    err @ TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
                        cause: CommonErrorCause::Python(PythonErrorCause { .. }),
                    }))),
                )),
            ) => {
                let df_err = DataFusionError::External(Box::new(err));
                assert!(matches!(
                    CommonErrorCause::new::<PyErrExtractor>(&df_err),
                    CommonErrorCause::StreamAborted(Some(inner))
                        if matches!(
                            inner.as_ref(),
                            CommonErrorCause::Python(PythonErrorCause { summary, .. })
                                if summary == "ValueError: bad row"
                        )
                ));
            }
            other => return Err(format!("unexpected Flight abort item: {other:?}").into()),
        }
    }
    Ok(())
}

#[tokio::test]
async fn oversized_aborted_cause_does_not_overflow_flight_or_break_concurrent_stream()
-> Result<(), TestError> {
    struct MultiplexedAbortFetcher {
        schema: SchemaRef,
        release_healthy: Arc<tokio::sync::Notify>,
    }

    #[tonic::async_trait]
    impl TaskStreamFetcher<TaskStreamKeySet> for MultiplexedAbortFetcher {
        async fn fetch(
            &self,
            key: TaskStreamKeySet,
            sender: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
        ) -> ExecutionResult<()> {
            let stream: TaskStreamSource = match u64::from(key.job_id) {
                1 => {
                    let huge = RemoteError {
                        cause: CommonErrorCause::Python(PythonErrorCause {
                            summary: format!("ValueError: HEAD_{}_TAIL", "A".repeat(1_200_000)),
                            traceback: Some(vec![format!(
                                "Traceback:\n{}_END",
                                "B".repeat(1_200_000)
                            )]),
                        }),
                    };
                    let err = TaskStreamError::aborted(Some(huge));
                    Box::pin(futures::stream::iter([Err(err)]))
                }
                2 => {
                    let schema = self.schema.clone();
                    let release = self.release_healthy.clone();
                    Box::pin(futures::stream::unfold(0u8, move |step| {
                        let schema = schema.clone();
                        let release = release.clone();
                        async move {
                            match step {
                                0 => {
                                    let batch = RecordBatch::try_new(
                                        schema,
                                        vec![Arc::new(Int64Array::from(vec![10, 20]))],
                                    )
                                    .map_err(|e| TaskStreamError::External(Arc::new(e)));
                                    Some((batch, 1))
                                }
                                1 => {
                                    release.notified().await;
                                    let batch = RecordBatch::try_new(
                                        schema,
                                        vec![Arc::new(Int64Array::from(vec![30, 40]))],
                                    )
                                    .map_err(|e| TaskStreamError::External(Arc::new(e)));
                                    Some((batch, 2))
                                }
                                _ => None,
                            }
                        }
                    }))
                }
                3 => {
                    let medium = RemoteError {
                        cause: CommonErrorCause::Python(PythonErrorCause {
                            summary: format!("ValueError: {}", "C".repeat(32 * 1024)),
                            traceback: None,
                        }),
                    };
                    let err = TaskStreamError::aborted(Some(medium));
                    Box::pin(futures::stream::iter([Err(err)]))
                }
                4 => {
                    let pathological = RemoteError {
                        cause: CommonErrorCause::Python(PythonErrorCause {
                            summary: format!("HEAD_NUL:{}:TAIL_NUL", "\0".repeat(100_000)),
                            traceback: Some(vec![format!(
                                "TB_HEAD:{}:TB_TAIL\n",
                                "\0".repeat(100_000)
                            )]),
                        }),
                    };
                    let err = TaskStreamError::aborted(Some(pathological));
                    Box::pin(futures::stream::iter([Err(err)]))
                }
                other => {
                    return Err(ExecutionError::InvalidArgument(format!(
                        "unexpected job id {other}"
                    )));
                }
            };
            let _ = sender.send(Ok(stream));
            Ok(())
        }
    }

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let release_healthy = Arc::new(tokio::sync::Notify::new());
    // Force a single shared HTTP/2 connection so any header-list overflow would tear down
    // the concurrent healthy stream.
    let (client, _server) = spawn_flight_client(
        "test",
        Box::new(MultiplexedAbortFetcher {
            schema: schema.clone(),
            release_healthy: release_healthy.clone(),
        }),
    )
    .await?;
    let key_for = |job_id| {
        TaskStreamKeySet::from(TaskStreamKey {
            job_id: JobId::from(job_id),
            stage: 0,
            partition: 0,
            attempt: 0,
            channel: 0,
        })
    };

    // 1. Start the concurrent healthy stream and read its first batch on the shared connection.
    let s = schema.clone();
    let mut healthy = client.fetch_task_streams(key_for(2), s).await?;
    let first = healthy.next().await;
    let first = first.ok_or("missing first healthy batch")??;
    assert_eq!(first.num_rows(), 2);

    // 2. Receive a 1.2 MiB aborted cause on the same connection: it must truncate inline
    //    details below the HTTP/2 header limit and preserve the Python variant without an
    //    h2 protocol error.
    let s = schema.clone();
    let mut oversized = client.fetch_task_streams(key_for(1), s).await?;
    match oversized.next().await {
        Some(Err(TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
            cause: CommonErrorCause::Python(PythonErrorCause { summary, traceback }),
        }))))) => {
            assert!(summary.starts_with("ValueError: HEAD_"));
            assert!(summary.ends_with("_TAIL"));
            assert!(summary.contains("\n[truncated]\n"));
            assert!(traceback.is_some());
        }
        other => {
            return Err(format!("expected bounded Aborted(Some(Python)), got {other:?}").into());
        }
    }

    // 3. A pathological NUL-byte cause that expands 6x in JSON still stays within the 64 KiB
    //    budget via adaptive halving and preserves the structured Python variant without an h2
    //    protocol error.
    let s = schema.clone();
    let mut pathological = client.fetch_task_streams(key_for(4), s).await?;
    match pathological.next().await {
        Some(Err(TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
            cause: CommonErrorCause::Python(PythonErrorCause { summary, traceback }),
        }))))) => {
            assert!(summary.starts_with("HEAD_NUL:"));
            assert!(summary.contains("\n[truncated]\n"));
            assert!(summary.ends_with(":TAIL_NUL"));
            let frames = traceback.ok_or("missing bounded traceback")?;
            assert_eq!(frames.len(), 1);
            assert!(frames[0].starts_with("TB_HEAD:"));
            assert!(frames[0].contains("\n[truncated]\n"));
            assert!(frames[0].ends_with(":TB_TAIL\n"));
        }
        other => {
            return Err(format!("expected bounded Aborted(Some(Python)), got {other:?}").into());
        }
    }

    // 4. The concurrent healthy stream on the same HTTP/2 connection must complete intact.
    release_healthy.notify_one();
    let second = healthy.next().await;
    let second = second.ok_or("missing second healthy batch")??;
    assert_eq!(second.num_rows(), 2);
    assert!(healthy.next().await.is_none());

    // 5. A <= 64 KiB cause still round-trips intact over the same connection.
    let mut medium = client.fetch_task_streams(key_for(3), schema).await?;
    match medium.next().await {
        Some(Err(TaskStreamError::Aborted(StreamAbortedError(Some(RemoteError {
            cause: CommonErrorCause::Python(PythonErrorCause { summary, .. }),
        }))))) => {
            assert_eq!(summary.len(), "ValueError: ".len() + 32 * 1024);
        }
        other => return Err(format!("expected Aborted(Some(Python)), got {other:?}").into()),
    }

    Ok(())
}

#[test]
fn delayed_run_task_batch_preserves_arrow_types_and_channel_partitioning() -> Result<(), TestError>
{
    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let runner = test_task_runner(&mut system, "arrow-types-delayed")?;
        let task_ctx = task_context_with_shuffle();

        let utf8_view = Arc::new(StringViewArray::from(vec![
            Some("short"),
            Some("a-much-longer-string-view-payload"),
        ])) as ArrayRef;
        let dict_array: DictionaryArray<Int32Type> = ["alpha", "beta"].into_iter().collect();
        let dict_col = Arc::new(dict_array) as ArrayRef;
        let list_item = Arc::new(Field::new_list_field(DataType::Int32, true));
        let list_view = Arc::new(ListViewArray::try_new(
            Arc::clone(&list_item),
            vec![0i32, 2i32].into(),
            vec![2i32, 1i32].into(),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
            None,
        )?) as ArrayRef;
        let struct_col = Arc::new(StructArray::try_new(
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("s1"), None])) as ArrayRef,
            ],
            None,
        )?) as ArrayRef;
        let map_entries = StructArray::try_new(
            vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec!["k0", "k1"])) as ArrayRef,
                Arc::new(Int32Array::from(vec![Some(100), Some(200)])) as ArrayRef,
            ],
            None,
        )?;
        let map_col = Arc::new(MapArray::try_new(
            Arc::new(Field::new(
                "entries",
                map_entries.data_type().clone(),
                false,
            )),
            OffsetBuffer::from_lengths([1, 1]),
            map_entries,
            None,
            false,
        )?) as ArrayRef;
        let union_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("i", DataType::Int64, true),
                Field::new("s", DataType::Utf8View, true),
            ],
        )?;
        let union_col = Arc::new(UnionArray::try_new(
            union_fields,
            vec![0i8, 1i8].into(),
            Some(vec![0i32, 0i32].into()),
            vec![
                Arc::new(Int64Array::from(vec![99i64])) as ArrayRef,
                Arc::new(StringViewArray::from(vec!["u-view"])) as ArrayRef,
            ],
        )?) as ArrayRef;
        let run_ends = Int32Array::from(vec![1, 2]);
        let run_values = StringViewArray::from(vec!["run-a", "run-b"]);
        let ree_col = Arc::new(RunArray::<Int32Type>::try_new(&run_ends, &run_values)?) as ArrayRef;
        let dec256_col = Arc::new(
            Decimal256Array::from_iter_values([i256::from_i128(12345), i256::from_i128(-67890)])
                .with_precision_and_scale(40, 4)?,
        ) as ArrayRef;
        let null_col = Arc::new(NullArray::new(2)) as ArrayRef;
        let channel_col = Arc::new(UInt64Array::from(vec![0u64, 1u64])) as ArrayRef;

        let payload_fields = vec![
            Field::new("utf8_view", utf8_view.data_type().clone(), true),
            Field::new("dict", dict_col.data_type().clone(), true),
            Field::new("list_view", list_view.data_type().clone(), false),
            Field::new("struct_col", struct_col.data_type().clone(), false),
            Field::new("map_col", map_col.data_type().clone(), false),
            Field::new("union_col", union_col.data_type().clone(), false),
            Field::new("ree_col", ree_col.data_type().clone(), false),
            Field::new("dec256_col", dec256_col.data_type().clone(), false),
            Field::new("null_col", DataType::Null, true),
        ];
        let payload_schema = Arc::new(Schema::new(payload_fields.clone()));
        let mut input_fields = payload_fields;
        input_fields.push(Field::new("__channel", DataType::UInt64, false));
        let input_schema = Arc::new(Schema::new(input_fields));

        let payload_columns = vec![
            utf8_view, dict_col, list_view, struct_col, map_col, union_col, ree_col, dec256_col,
            null_col,
        ];
        let expected_payload =
            RecordBatch::try_new(Arc::clone(&payload_schema), payload_columns.clone())?;
        let mut input_columns = payload_columns;
        input_columns.push(channel_col);
        let input_batch = RecordBatch::try_new(Arc::clone(&input_schema), input_columns)?;
        let encoded_plan = encode_memory_plan(&[vec![input_batch]], input_schema)?;

        let gate = BlockingGate::acquire().await?;

        // Fetch channel 0 before `RunTaskBatch`.
        let key = |channel| {
            TaskStreamKey {
                job_id: JobId::from(1),
                stage: 0,
                partition: 0,
                attempt: 0,
                channel,
            }
            .into()
        };
        let source0 = fetch_local_streams(&runner, key(0)).await??;

        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            Arc::new(TaskDefinition {
                plan: encoded_plan,
                inputs: vec![],
                output: TaskOutput {
                    distribution: TaskOutputDistribution::Channel { channels: 2 },
                    locator: TaskOutputLocator::Pipelined {
                        replicas: 1,
                        bounded: false,
                    },
                },
            }),
            task_ctx,
        )
        .await??;

        // Fetch channel 1 after `RunTaskBatch`.
        let source1 = fetch_local_streams(&runner, key(1)).await??;

        tokio::time::advance(Duration::from_secs(5)).await;
        yield_tasks().await;
        gate.release().await?;

        let runtime = RuntimeHandle::current();
        for (channel_idx, source) in [source0, source1].into_iter().enumerate() {
            let encoded = encode_task_stream(source, ShuffleCompression::None, &runtime)
                .map_err(|e| e.to_string())?;
            let decoded: Vec<RecordBatch> =
                decode_task_stream(encoded, Arc::clone(&payload_schema), &runtime)
                    .try_collect()
                    .await?;
            assert_eq!(decoded.len(), 1);
            let actual = &decoded[0];
            assert_eq!(actual.schema(), payload_schema);
            assert_eq!(actual.num_rows(), 1);

            let expected_row = expected_payload.slice(channel_idx, 1);
            for col_idx in 0..payload_schema.fields().len() {
                let actual_col = actual.column(col_idx);
                let expected_col = expected_row.column(col_idx);
                if let DataType::Dictionary(_, value_type) = actual_col.data_type() {
                    let actual_vals = cast(actual_col, value_type)?;
                    let expected_vals = cast(expected_col, value_type)?;
                    assert_eq!(actual_vals.as_ref(), expected_vals.as_ref());
                } else {
                    assert_eq!(actual_col.as_ref(), expected_col.as_ref());
                }
            }
        }
        Ok(())
    })
}

#[test]
fn delayed_run_task_batch_preserves_empty_schema_batch() -> Result<(), TestError> {
    run_paused_single_blocking_thread(|| async {
        let mut system = ActorSystem::new();
        let runner = test_task_runner(&mut system, "empty-schema-delayed")?;
        let task_ctx = task_context_with_shuffle();

        let empty_schema = Arc::new(Schema::empty());
        let empty_batch = RecordBatch::try_new_with_options(
            Arc::clone(&empty_schema),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )?;
        let encoded_empty_plan =
            encode_memory_plan(&[vec![empty_batch]], Arc::clone(&empty_schema))?;

        let gate = BlockingGate::acquire().await?;
        let source = fetch_local_streams(
            &runner,
            TaskStreamKey {
                job_id: JobId::from(1),
                stage: 0,
                partition: 0,
                attempt: 0,
                channel: 0,
            }
            .into(),
        )
        .await??;

        run_task_batch(
            &runner,
            JobId::from(1),
            0,
            vec![TaskAttempt {
                partition: 0,
                attempt: 0,
            }],
            Arc::new(TaskDefinition {
                plan: encoded_empty_plan,
                inputs: vec![],
                output: TaskOutput {
                    distribution: TaskOutputDistribution::RoundRobinBatch { channels: 1 },
                    locator: TaskOutputLocator::Pipelined {
                        replicas: 1,
                        bounded: false,
                    },
                },
            }),
            task_ctx,
        )
        .await??;

        tokio::time::advance(Duration::from_secs(5)).await;
        yield_tasks().await;
        gate.release().await?;

        let runtime = RuntimeHandle::current();
        let encoded = encode_task_stream(source, ShuffleCompression::None, &runtime)
            .map_err(|e| e.to_string())?;
        let decoded: Vec<RecordBatch> =
            decode_task_stream(encoded, Arc::clone(&empty_schema), &runtime)
                .try_collect()
                .await?;
        let total_rows: usize = decoded.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);
        assert!(decoded.iter().all(|b| b.schema() == empty_schema));
        Ok(())
    })
}

struct LocalStreamManagerFetcher {
    state: Arc<Mutex<(LocalStreamManager, ActorContext<TaskRunnerActor>)>>,
}

#[tonic::async_trait]
impl TaskStreamFetcher<TaskStreamKeySet> for LocalStreamManagerFetcher {
    async fn fetch(
        &self,
        keys: TaskStreamKeySet,
        sender: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    ) -> ExecutionResult<()> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (manager, ctx) = &mut *guard;
        let _ = sender.send(manager.fetch_streams(ctx, &keys));
        Ok(())
    }
}

struct LocalStreamFlightHarness {
    client: TaskStreamFlightClient,
    _server: AbortOnDropHandle<Result<(), String>>,
    state: Arc<Mutex<(LocalStreamManager, ActorContext<TaskRunnerActor>)>>,
    _system: ActorSystem,
}

impl LocalStreamFlightHarness {
    async fn new(name: &'static str) -> Result<Self, TestError> {
        let mut system = ActorSystem::new();
        let runner = test_task_runner(&mut system, name)?;
        let ctx = ActorContext::new(&runner);
        let (config, runtime) = test_config_and_runtime()?;
        let options =
            DriverOptions::try_new(&config, runtime, name.to_string(), DriverId::from(1), 0)?;
        let manager = LocalStreamManager::new((&options).into());
        let state = Arc::new(Mutex::new((manager, ctx)));

        let (client, _server) = spawn_flight_client(
            name,
            Box::new(LocalStreamManagerFetcher {
                state: Arc::clone(&state),
            }),
        )
        .await?;

        Ok(Self {
            client,
            _server,
            state,
            _system: system,
        })
    }

    fn with_state<R>(
        &self,
        f: impl FnOnce(&mut LocalStreamManager, &mut ActorContext<TaskRunnerActor>) -> R,
    ) -> R {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (manager, ctx) = &mut *guard;
        f(manager, ctx)
    }
}

fn local_task_key(partition: usize) -> TaskKey {
    TaskKey {
        job_id: JobId::from(1),
        stage: 0,
        partition,
        attempt: 0,
    }
}

fn local_stream_keys(partition: usize, channel: usize) -> TaskStreamKeySet {
    TaskStreamKeySet::from(local_task_key(partition).task_stream_key(channel))
}

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]))
}

fn int_batch(schema: &SchemaRef, value: i32) -> Result<RecordBatch, TestError> {
    Ok(RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(Int32Array::from(vec![value]))],
    )?)
}

fn extract_ints(batch: &RecordBatch) -> Result<Vec<i32>, TestError> {
    let array = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected int32 column")?;
    Ok(array.values().to_vec())
}

#[tokio::test]
async fn flight_do_get_preserves_remote_error_cause_and_keeps_non_stream_status_errors()
-> Result<(), TestError> {
    let harness = LocalStreamFlightHarness::new("flight-remote-error").await?;

    let cases: Vec<(usize, CommonErrorCause)> = vec![
        (
            0,
            CommonErrorCause::CommitStateUnknown("ambiguous commit".into()),
        ),
        (
            1,
            CommonErrorCause::CommitRequiresReplanning("stale plan".into()),
        ),
        (
            2,
            CommonErrorCause::Python(PythonErrorCause {
                summary: "ZeroDivisionError: division by zero".into(),
                traceback: Some(vec![
                    "File \"udf.py\", line 1".into(),
                    "ZeroDivisionError: division by zero".into(),
                ]),
            }),
        ),
        (3, CommonErrorCause::InvalidArgument("bad partition".into())),
    ];

    harness.with_state(|manager, ctx| -> Result<(), TestError> {
        for (partition, cause) in cases {
            let key = local_task_key(partition);
            manager.register_task(key.clone(), 1);
            let _waiter = manager.fetch_stream(ctx, &key.task_stream_key(0))?;
            manager.fail_task_if_pending(&key, cause);
        }
        Ok(())
    })?;

    let schema = Arc::new(Schema::empty());

    let fetch_failed = |partition: usize| {
        let client = harness.client.clone();
        let schema = Arc::clone(&schema);
        async move {
            match client
                .fetch_task_streams(local_stream_keys(partition, 0), schema)
                .await
            {
                Err(err) => Ok(err),
                Ok(_) => Err::<_, TestError>(
                    format!("expected failed stream error for partition {partition}").into(),
                ),
            }
        }
    };

    for (partition, retryable) in [(0, false), (1, false), (2, true), (3, true)] {
        let err = fetch_failed(partition).await?;
        let ExecutionError::RemoteError(RemoteError {
            cause: ref wire_cause,
        }) = err
        else {
            return Err(
                format!("expected RemoteError for partition {partition}, got {err}").into(),
            );
        };
        assert_eq!(wire_cause.is_retryable(), retryable);
        let cause =
            CommonErrorCause::new::<PyErrExtractor>(&DataFusionError::External(Box::new(err)));
        assert_eq!(cause.is_retryable(), retryable);
        match (partition, cause) {
            (0, CommonErrorCause::CommitStateUnknown(message)) => {
                assert_eq!(message, "ambiguous commit");
            }
            (1, CommonErrorCause::CommitRequiresReplanning(message)) => {
                assert_eq!(message, "stale plan");
            }
            (
                2,
                CommonErrorCause::Python(PythonErrorCause {
                    summary,
                    traceback: Some(frames),
                }),
            ) => {
                assert_eq!(summary, "ZeroDivisionError: division by zero");
                assert_eq!(
                    frames.as_slice(),
                    [
                        "File \"udf.py\", line 1",
                        "ZeroDivisionError: division by zero",
                    ]
                );
            }
            (3, CommonErrorCause::InvalidArgument(message)) => {
                assert_eq!(message, "bad partition");
            }
            (_, other) => {
                return Err(
                    format!("unexpected cause for partition {partition}: {other:?}").into(),
                );
            }
        }
    }

    // Non-task-stream gRPC errors (e.g. invalid ticket -> `Status::invalid_argument`)
    // remain `ExecutionError::TonicStatusError`.
    let invalid_keys = TaskStreamKeySet {
        job_id: JobId::from(1),
        stage: 0,
        tasks: vec![],
        channels: vec![],
        release: false,
    };
    let Err(status_err) = harness
        .client
        .fetch_task_streams(invalid_keys, schema)
        .await
    else {
        return Err("expected invalid ticket to fail with TonicStatusError".into());
    };
    assert!(matches!(
        status_err,
        ExecutionError::TonicStatusError(status) if status.code() == tonic::Code::InvalidArgument
    ));

    Ok(())
}

#[tokio::test]
async fn flight_do_get_round_trips_stream_aborted_headers_and_preserves_retryability()
-> Result<(), TestError> {
    let harness = LocalStreamFlightHarness::new("flight-aborted-do-get").await?;

    harness.with_state(|manager, _| {
        // Partition 0: failed with `StreamAborted(Some(NonRetryable(Execution(huge))))`.
        let key0 = local_task_key(0);
        manager.register_task(key0.clone(), 1);
        manager.fail_task_if_pending(
            &key0,
            CommonErrorCause::StreamAborted(Some(Box::new(CommonErrorCause::NonRetryable(
                Box::new(CommonErrorCause::Execution(format!(
                    "DO_GET_HEAD:{}:DO_GET_TAIL",
                    "\0".repeat(256 * 1024)
                ))),
            )))),
        );

        // Partition 1: failed with bare `StreamAborted(None)`.
        let key1 = local_task_key(1);
        manager.register_task(key1.clone(), 1);
        manager.fail_task_if_pending(&key1, CommonErrorCause::StreamAborted(None));

        // Partition 2: healthy stream sharing the same HTTP/2 connection.
        manager.register_task(local_task_key(2), 1);
    });

    let empty_schema = Arc::new(Schema::empty());

    let Err(ExecutionError::RemoteError(RemoteError { cause: cause0 })) = harness
        .client
        .fetch_task_streams(local_stream_keys(0, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError(StreamAborted) for partition 0".into());
    };
    assert!(!cause0.is_retryable());
    assert!(matches!(
        cause0,
        CommonErrorCause::StreamAborted(Some(inner))
            if matches!(
                inner.as_ref(),
                CommonErrorCause::NonRetryable(leaf)
                    if matches!(
                        leaf.as_ref(),
                        CommonErrorCause::Execution(msg)
                            if msg.starts_with("DO_GET_HEAD:")
                                && msg.contains("\n[truncated]\n")
                                && msg.ends_with(":DO_GET_TAIL")
                    )
            )
    ));

    let Err(ExecutionError::RemoteError(RemoteError { cause: cause1 })) = harness
        .client
        .fetch_task_streams(local_stream_keys(1, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError(StreamAborted(None)) for partition 1".into());
    };
    assert!(cause1.is_retryable());
    assert!(matches!(cause1, CommonErrorCause::StreamAborted(None)));

    // Healthy stream on the exact same HTTP/2 connection must still succeed.
    let int_schema = int_schema();
    let mut sink2 = harness.with_state(|manager, _| {
        manager.create_stream(&local_task_key(2), 1, 1, false, Arc::clone(&int_schema))
    })?;
    sink2
        .write(vec![Some(int_batch(&int_schema, 123)?)])
        .await?;
    sink2.commit().await?;
    let batches: Vec<RecordBatch> = harness
        .client
        .fetch_task_streams(local_stream_keys(2, 0), Arc::clone(&int_schema))
        .await?
        .try_collect()
        .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(extract_ints(&batches[0])?, vec![123]);
    Ok(())
}

#[tokio::test]
async fn flight_do_get_and_stream_trailers_bound_huge_error_causes_and_keep_connection_healthy()
-> Result<(), TestError> {
    let harness = LocalStreamFlightHarness::new("flight-huge-error").await?;

    let huge_python_utf8 = || {
        let mut frames = Vec::with_capacity(20_000);
        frames.push("Traceback (most recent call last):\n".to_string());
        for i in 1..19_999 {
            frames.push(format!("  File \"udf.py\", line {i}, in run\n"));
        }
        frames.push("ValueError: final python failure\n".to_string());
        CommonErrorCause::Python(PythonErrorCause {
            summary: format!("HEAD_PY_🚀\n{}\nTAIL_PY_🎯", "🦀".repeat(300_000)),
            traceback: Some(frames),
        })
    };
    let huge_python_nul = || {
        CommonErrorCause::Python(PythonErrorCause {
            summary: format!("HEAD_NUL:{}:TAIL_NUL", "\0".repeat(1024 * 1024)),
            traceback: Some(vec![format!(
                "FRAME_HEAD:{}:FRAME_TAIL\n",
                "\0".repeat(1024 * 1024)
            )]),
        })
    };
    let huge_commit_unknown = || {
        CommonErrorCause::CommitStateUnknown(format!(
            "HEAD_UNKNOWN:{}:TAIL_UNKNOWN",
            "u".repeat(1024 * 1024)
        ))
    };
    let huge_commit_replan = || {
        CommonErrorCause::CommitRequiresReplanning(format!(
            "HEAD_REPLAN:{}:TAIL_REPLAN",
            "r".repeat(1024 * 1024)
        ))
    };

    harness.with_state(|manager, ctx| -> Result<(), TestError> {
        // Partitions 0..=3 fail before client `do_get` (refetching reader path via HTTP/2 headers).
        for (partition, cause) in [
            (0, huge_python_utf8()),
            (1, huge_python_nul()),
            (2, huge_commit_unknown()),
            (3, huge_commit_replan()),
        ] {
            let key = local_task_key(partition);
            manager.register_task(key.clone(), 1);
            let _waiter = manager.fetch_stream(ctx, &key.task_stream_key(0))?;
            manager.fail_task_if_pending(&key, cause);
        }
        // Partitions 4..=5 fail while readers are waiting (streaming path via HTTP/2 trailers).
        // Partitions 6..=7 are healthy streams sharing the exact same single HTTP/2 connection.
        for partition in 4..=7 {
            manager.register_task(local_task_key(partition), 1);
        }
        Ok(())
    })?;

    let empty_schema = Arc::new(Schema::empty());
    let int_schema = int_schema();

    // Open a concurrent healthy stream on the single HTTP/2 connection and read its first batch
    // so the connection and stream are provably active before any huge error is sent.
    let mut concurrent_healthy = harness
        .client
        .fetch_task_streams(local_stream_keys(6, 0), Arc::clone(&int_schema))
        .await?;
    let mut sink6 = harness.with_state(|manager, _| {
        manager.create_stream(&local_task_key(6), 1, 1, false, Arc::clone(&int_schema))
    })?;
    sink6.write(vec![Some(int_batch(&int_schema, 42)?)]).await?;
    let first_batch = concurrent_healthy
        .next()
        .await
        .ok_or("missing first batch from concurrent healthy stream")??;
    assert_eq!(extract_ints(&first_batch)?, vec![42]);

    // Open waiting readers for partitions 4 and 5 so `do_get` returns 200 OK and errors flow via
    // HTTP/2 trailers through `encode_task_stream` -> `decode_task_stream`.
    let waiting_py = harness
        .client
        .fetch_task_streams(local_stream_keys(4, 0), Arc::clone(&empty_schema))
        .await?;
    let waiting_commit = harness
        .client
        .fetch_task_streams(local_stream_keys(5, 0), Arc::clone(&empty_schema))
        .await?;

    let assert_truncated_python_utf8 = |cause: CommonErrorCause| -> Result<(), TestError> {
        let CommonErrorCause::Python(PythonErrorCause {
            summary,
            traceback: Some(frames),
        }) = cause
        else {
            return Err(format!("expected Python cause, got {cause:?}").into());
        };
        assert!(summary.starts_with("HEAD_PY_🚀\n"));
        assert!(summary.contains("\n[truncated]\n"));
        assert!(summary.ends_with("\nTAIL_PY_🎯"));
        assert_eq!(
            frames.first().map(String::as_str),
            Some("Traceback (most recent call last):\n")
        );
        assert_eq!(
            frames.last().map(String::as_str),
            Some("ValueError: final python failure\n")
        );
        assert!(frames.iter().any(|frame| frame == "\n[truncated]\n"));
        Ok(())
    };

    // Refetching reader path (`do_get` error headers) for partitions 0..=3.
    let Err(ExecutionError::RemoteError(RemoteError { cause })) = harness
        .client
        .fetch_task_streams(local_stream_keys(0, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError for huge UTF-8 Python cause".into());
    };
    assert_truncated_python_utf8(cause)?;

    let Err(ExecutionError::RemoteError(RemoteError { cause })) = harness
        .client
        .fetch_task_streams(local_stream_keys(1, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError for huge NUL Python cause".into());
    };
    assert!(matches!(
        cause,
        CommonErrorCause::Python(PythonErrorCause {
            summary,
            traceback: Some(frames),
        }) if summary.starts_with("HEAD_NUL:")
            && summary.contains("\n[truncated]\n")
            && summary.ends_with(":TAIL_NUL")
            && frames.len() == 1
            && frames[0].starts_with("FRAME_HEAD:")
            && frames[0].contains("\n[truncated]\n")
            && frames[0].ends_with(":FRAME_TAIL\n")
    ));

    let Err(ExecutionError::RemoteError(RemoteError { cause })) = harness
        .client
        .fetch_task_streams(local_stream_keys(2, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError for huge CommitStateUnknown cause".into());
    };
    assert!(!cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::CommitStateUnknown(message)
            if message.starts_with("HEAD_UNKNOWN:")
                && message.contains("\n[truncated]\n")
                && message.ends_with(":TAIL_UNKNOWN")
    ));

    let Err(ExecutionError::RemoteError(RemoteError { cause })) = harness
        .client
        .fetch_task_streams(local_stream_keys(3, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError for huge CommitRequiresReplanning cause".into());
    };
    assert!(!cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::CommitRequiresReplanning(message)
            if message.starts_with("HEAD_REPLAN:")
                && message.contains("\n[truncated]\n")
                && message.ends_with(":TAIL_REPLAN")
    ));

    // Waiting reader path (`encode_task_stream` -> HTTP/2 trailers -> `decode_task_stream`).
    harness.with_state(|manager, _| {
        manager.fail_task_if_pending(&local_task_key(4), huge_python_utf8());
        manager.fail_task_if_pending(&local_task_key(5), huge_commit_unknown());
    });
    let Err(err) = waiting_py.try_collect::<Vec<RecordBatch>>().await else {
        return Err("expected waiting Python stream to fail".into());
    };
    assert_truncated_python_utf8(CommonErrorCause::from(err))?;

    let Err(err) = waiting_commit.try_collect::<Vec<RecordBatch>>().await else {
        return Err("expected waiting CommitStateUnknown stream to fail".into());
    };
    let cause = CommonErrorCause::from(err);
    assert!(!cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::CommitStateUnknown(message)
            if message.starts_with("HEAD_UNKNOWN:")
                && message.contains("\n[truncated]\n")
                && message.ends_with(":TAIL_UNKNOWN")
    ));

    // Direct `encode_task_stream` -> `decode_task_stream` round-trip for a huge Python cause.
    let err_source: TaskStreamSource = Box::pin(futures::stream::once(futures::future::ready(
        Err(TaskStreamError::from(huge_python_utf8())),
    )));
    let runtime = RuntimeHandle::current();
    let encoded = encode_task_stream(err_source, ShuffleCompression::None, &runtime)
        .map_err(|e| e.to_string())?;
    let Err(err) = decode_task_stream(encoded, Arc::clone(&empty_schema), &runtime)
        .try_collect::<Vec<RecordBatch>>()
        .await
    else {
        return Err("expected direct encoded stream to fail".into());
    };
    assert_truncated_python_utf8(CommonErrorCause::from(err))?;

    // The concurrent healthy stream on the same shared HTTP/2 connection must still complete.
    sink6.write(vec![Some(int_batch(&int_schema, 99)?)]).await?;
    sink6.commit().await?;
    let remaining: Vec<RecordBatch> = concurrent_healthy.try_collect().await?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(extract_ints(&remaining[0])?, vec![99]);

    // A subsequent healthy Flight `do_get` on the same client must also succeed cleanly.
    let mut sink7 = harness.with_state(|manager, _| {
        manager.create_stream(&local_task_key(7), 1, 1, false, Arc::clone(&int_schema))
    })?;
    sink7.write(vec![Some(int_batch(&int_schema, 7)?)]).await?;
    sink7.commit().await?;
    let batches: Vec<RecordBatch> = harness
        .client
        .fetch_task_streams(local_stream_keys(7, 0), Arc::clone(&int_schema))
        .await?
        .try_collect()
        .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(extract_ints(&batches[0])?, vec![7]);

    Ok(())
}

#[tokio::test]
async fn flight_do_get_on_unfetched_failed_task_channel_returns_bounded_cause_without_tearing_down_connection()
-> Result<(), TestError> {
    let harness = LocalStreamFlightHarness::new("flight-unfetched-failed-task").await?;

    harness.with_state(|manager, _| {
        // Partition 0: 2-channel task fails with ZERO prior fetches and a >500 KiB structured cause.
        let huge_unknown = CommonErrorCause::CommitStateUnknown(format!(
            "UNFETCHED_HEAD:{}:UNFETCHED_TAIL",
            "x".repeat(600 * 1024)
        ));
        manager.register_task(local_task_key(0), 2);
        manager.fail_task_if_pending(&local_task_key(0), huge_unknown);

        // Partition 1: 1-channel task fails with ZERO prior fetches and a >500 KiB Python cause.
        let huge_python = CommonErrorCause::Python(PythonErrorCause {
            summary: format!("PY_HEAD:{}:PY_TAIL", "y".repeat(600 * 1024)),
            traceback: Some(vec![
                "Traceback (most recent call last):\n".to_string(),
                format!("  File \"udf.py\", line 1: {}\n", "z".repeat(600 * 1024)),
                "RuntimeError: boom\n".to_string(),
            ]),
        });
        manager.register_task(local_task_key(1), 1);
        manager.fail_task_if_pending(&local_task_key(1), huge_python);

        // Partitions 2..=3: healthy streams sharing the exact same single HTTP/2 connection.
        for partition in [2, 3] {
            manager.register_task(local_task_key(partition), 1);
        }
    });

    let empty_schema = Arc::new(Schema::empty());
    let int_schema = int_schema();

    // Establish an active healthy stream on the single HTTP/2 connection first.
    let mut concurrent_healthy = harness
        .client
        .fetch_task_streams(local_stream_keys(2, 0), Arc::clone(&int_schema))
        .await?;
    let mut sink2 = harness.with_state(|manager, _| {
        manager.create_stream(&local_task_key(2), 1, 1, false, Arc::clone(&int_schema))
    })?;
    sink2.write(vec![Some(int_batch(&int_schema, 11)?)]).await?;
    let first_batch = concurrent_healthy
        .next()
        .await
        .ok_or("missing first batch from concurrent healthy stream")??;
    assert_eq!(extract_ints(&first_batch)?, vec![11]);

    // Fetch unseen channel 1 of never-fetched partition 0.
    let Err(ExecutionError::RemoteError(RemoteError { cause })) = harness
        .client
        .fetch_task_streams(local_stream_keys(0, 1), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError for unseen channel 1 of failed task".into());
    };
    assert!(!cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::CommitStateUnknown(message)
            if message.starts_with("UNFETCHED_HEAD:")
                && message.contains("\n[truncated]\n")
                && message.ends_with(":UNFETCHED_TAIL")
    ));

    // Fetch unseen channel 0 of never-fetched partition 1.
    let Err(ExecutionError::RemoteError(RemoteError { cause })) = harness
        .client
        .fetch_task_streams(local_stream_keys(1, 0), Arc::clone(&empty_schema))
        .await
    else {
        return Err("expected RemoteError for never-fetched failed Python task".into());
    };
    assert!(cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::Python(PythonErrorCause {
            summary,
            traceback: Some(frames),
        }) if summary.starts_with("PY_HEAD:")
            && summary.contains("\n[truncated]\n")
            && summary.ends_with(":PY_TAIL")
            && frames.first().map(String::as_str) == Some("Traceback (most recent call last):\n")
            && frames.last().map(String::as_str) == Some("RuntimeError: boom\n")
    ));

    // Both the concurrent healthy stream and a subsequent healthy `do_get` must succeed cleanly.
    sink2.write(vec![Some(int_batch(&int_schema, 22)?)]).await?;
    sink2.commit().await?;
    let remaining: Vec<RecordBatch> = concurrent_healthy.try_collect().await?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(extract_ints(&remaining[0])?, vec![22]);

    let mut sink3 = harness.with_state(|manager, _| {
        manager.create_stream(&local_task_key(3), 1, 1, false, Arc::clone(&int_schema))
    })?;
    sink3.write(vec![Some(int_batch(&int_schema, 33)?)]).await?;
    sink3.commit().await?;
    let batches: Vec<RecordBatch> = harness
        .client
        .fetch_task_streams(local_stream_keys(3, 0), Arc::clone(&int_schema))
        .await?
        .try_collect()
        .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(extract_ints(&batches[0])?, vec![33]);
    Ok(())
}
