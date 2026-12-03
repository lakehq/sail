// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_flight::flight_service_server::FlightServiceServer;
use datafusion::arrow::array::{
    Array, ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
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

use crate::error::ExecutionResult;
use crate::id::{JobId, TaskKey, TaskStreamKey, TaskStreamKeySet};
use crate::rpc::{ClientOptions, server_options};
use crate::shuffle::ShuffleCompression;
use crate::stream::error::TaskStreamError;
use crate::stream::r#gen::TaskStreamTicket;
use crate::stream::local::memory::MemoryStream;
use crate::stream::local::queue::StreamMemory;
use crate::stream::reader::TaskStreamSource;
use crate::stream::service::client::decode_task_stream;
use crate::stream::service::server::encode_task_stream;
use crate::stream::service::{
    TaskStreamFetcher, TaskStreamFlightClient, TaskStreamFlightServer, TaskStreamKeyDecoder,
    TaskStreamOwner,
};

type TestError = Box<dyn std::error::Error>;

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
        let data = encode_task_stream(source, compression).map_err(|e| e.to_string())?;
        let batches: Vec<RecordBatch> = decode_task_stream(data, dictionary_schema())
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
    let data = encode_task_stream(source, ShuffleCompression::None).map_err(|e| e.to_string())?;
    let batches: Vec<RecordBatch> = decode_task_stream(data, schema.clone())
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
    let server = TaskStreamFlightServer::<TaskStreamKeySet>::new(
        Box::new(fetcher),
        ShuffleCompression::None,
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
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = TaskStreamFlightServer::<TaskStreamKeySet>::new(
            Box::new(AbortedFetcher(remote.clone())),
            ShuffleCompression::None,
        );
        let service = FlightServiceServer::new(server);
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
        };
        let client = TaskStreamFlightClient::new(options, TaskStreamOwner::Worker);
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
                let df_err = datafusion::common::DataFusionError::External(Box::new(err));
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
                let df_err = datafusion::common::DataFusionError::External(Box::new(err));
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
                            summary: "\0".repeat(100_000),
                            traceback: Some(vec!["\0".repeat(100_000)]),
                        }),
                    };
                    let err = TaskStreamError::aborted(Some(pathological));
                    Box::pin(futures::stream::iter([Err(err)]))
                }
                other => {
                    return Err(crate::error::ExecutionError::InvalidArgument(format!(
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
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = TaskStreamFlightServer::<TaskStreamKeySet>::new(
        Box::new(MultiplexedAbortFetcher {
            schema: schema.clone(),
            release_healthy: release_healthy.clone(),
        }),
        ShuffleCompression::None,
    );
    let service = FlightServiceServer::new(server);
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        ServerBuilder::new("test", server_options())
            .add_service(service, None)
            .await
            .serve(listener, std::future::pending())
            .await
            .map_err(|e| e.to_string())
    }));

    // Force a single shared HTTP/2 connection so any header-list overflow would tear down
    // the concurrent healthy stream.
    let options = ClientOptions {
        enable_tls: false,
        host: address.ip().to_string(),
        port: address.port(),
        flight_connection_count: NonZeroUsize::MIN,
        flight_initial_stream_window_size: None,
        flight_initial_connection_window_size: None,
    };
    let client = TaskStreamFlightClient::new(options, TaskStreamOwner::Worker);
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

    // 3. A pathological oversized cause that still exceeds the 64 KiB JSON budget after
    //    truncation drops inline details cleanly to Aborted(None) without an h2 protocol error.
    let s = schema.clone();
    let mut fallback = client.fetch_task_streams(key_for(4), s).await?;
    match fallback.next().await {
        Some(Err(TaskStreamError::Aborted(StreamAbortedError(None)))) => {}
        other => return Err(format!("expected Aborted(None), got {other:?}").into()),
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
