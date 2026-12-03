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
use sail_common::server::ServerBuilder;
use sail_common_datafusion::error::{CommonErrorCause, PythonErrorCause, RemoteError};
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

        for (channel_idx, source) in [source0, source1].into_iter().enumerate() {
            let encoded =
                encode_task_stream(source, ShuffleCompression::None).map_err(|e| e.to_string())?;
            let decoded: Vec<RecordBatch> =
                decode_task_stream(encoded, Arc::clone(&payload_schema))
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

        let encoded =
            encode_task_stream(source, ShuffleCompression::None).map_err(|e| e.to_string())?;
        let decoded: Vec<RecordBatch> = decode_task_stream(encoded, Arc::clone(&empty_schema))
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

#[tokio::test]
async fn flight_do_get_preserves_remote_error_cause_and_keeps_non_stream_status_errors()
-> Result<(), TestError> {
    let mut system = ActorSystem::new();
    let runner = test_task_runner(&mut system, "flight-remote-error")?;
    let mut ctx = ActorContext::new(&runner);
    let (config, runtime) = test_config_and_runtime()?;
    let options = DriverOptions::try_new(
        &config,
        runtime,
        "flight-remote-error".to_string(),
        DriverId::from(1),
        0,
    )?;
    let mut manager = LocalStreamManager::new((&options).into());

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

    for (partition, cause) in cases {
        let key = TaskKey {
            job_id: JobId::from(1),
            stage: 0,
            partition,
            attempt: 0,
        };
        manager.register_task(key.clone(), 1);
        let _waiter = manager.fetch_stream(&mut ctx, &key.task_stream_key(0))?;
        manager.fail_task_if_pending(&key, cause);
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let state = Arc::new(Mutex::new((manager, ctx)));
    let server = TaskStreamFlightServer::<TaskStreamKeySet>::new(
        Box::new(LocalStreamManagerFetcher { state }),
        ShuffleCompression::None,
    );
    let service = FlightServiceServer::new(server);
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        ServerBuilder::new("test-remote-error", server_options())
            .add_service(service, None)
            .await
            .serve(listener, std::future::pending())
            .await
            .map_err(|e| e.to_string())
    }));

    let client_options = ClientOptions {
        enable_tls: false,
        host: address.ip().to_string(),
        port: address.port(),
        flight_connection_count: NonZeroUsize::MIN,
        flight_initial_stream_window_size: None,
        flight_initial_connection_window_size: None,
    };
    let client = TaskStreamFlightClient::new(client_options, TaskStreamOwner::Worker);
    let schema = Arc::new(Schema::empty());

    let fetch_failed = |partition: usize| {
        let client = client.clone();
        let schema = Arc::clone(&schema);
        async move {
            let keys = TaskStreamKey {
                job_id: JobId::from(1),
                stage: 0,
                partition,
                attempt: 0,
                channel: 0,
            }
            .into();
            match client.fetch_task_streams(keys, schema).await {
                Err(err) => Ok(err),
                Ok(_) => Err::<_, TestError>(
                    format!("expected failed stream error for partition {partition}").into(),
                ),
            }
        }
    };

    // 1. Non-retryable `CommitStateUnknown` survives real Flight `do_get`.
    let err = fetch_failed(0).await?;
    assert!(matches!(
        &err,
        ExecutionError::RemoteError(RemoteError {
            cause: CommonErrorCause::CommitStateUnknown(message)
        }) if message == "ambiguous commit"
    ));
    let cause = CommonErrorCause::new::<PyErrExtractor>(&DataFusionError::External(Box::new(err)));
    assert!(!cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::CommitStateUnknown(ref message) if message == "ambiguous commit"
    ));

    // 2. Non-retryable `CommitRequiresReplanning` survives real Flight `do_get`.
    let err = fetch_failed(1).await?;
    assert!(matches!(
        &err,
        ExecutionError::RemoteError(RemoteError {
            cause: CommonErrorCause::CommitRequiresReplanning(message)
        }) if message == "stale plan"
    ));
    let cause = CommonErrorCause::new::<PyErrExtractor>(&DataFusionError::External(Box::new(err)));
    assert!(!cause.is_retryable());
    assert!(matches!(
        cause,
        CommonErrorCause::CommitRequiresReplanning(ref message) if message == "stale plan"
    ));

    // 3. Structured `Python { summary, traceback }` survives real Flight `do_get`.
    let err = fetch_failed(2).await?;
    assert!(matches!(
        &err,
        ExecutionError::RemoteError(RemoteError {
            cause: CommonErrorCause::Python(PythonErrorCause {
                summary,
                traceback: Some(frames),
            })
        }) if summary == "ZeroDivisionError: division by zero"
            && frames.as_slice()
                == [
                    "File \"udf.py\", line 1",
                    "ZeroDivisionError: division by zero",
                ]
    ));
    let cause = CommonErrorCause::new::<PyErrExtractor>(&DataFusionError::External(Box::new(err)));
    assert!(matches!(
        cause,
        CommonErrorCause::Python(PythonErrorCause {
            ref summary,
            traceback: Some(ref frames),
        }) if summary == "ZeroDivisionError: division by zero"
            && frames.as_slice()
                == [
                    "File \"udf.py\", line 1",
                    "ZeroDivisionError: division by zero",
                ]
    ));

    // 4. `InvalidArgument` survives real Flight `do_get`.
    let err = fetch_failed(3).await?;
    assert!(matches!(
        &err,
        ExecutionError::RemoteError(RemoteError {
            cause: CommonErrorCause::InvalidArgument(message)
        }) if message == "bad partition"
    ));
    let cause = CommonErrorCause::new::<PyErrExtractor>(&DataFusionError::External(Box::new(err)));
    assert!(matches!(
        cause,
        CommonErrorCause::InvalidArgument(ref message) if message == "bad partition"
    ));

    // 5. Non-task-stream gRPC errors (e.g. invalid ticket -> `Status::invalid_argument`)
    // remain `ExecutionError::TonicStatusError`.
    let invalid_keys = TaskStreamKeySet {
        job_id: JobId::from(1),
        stage: 0,
        tasks: vec![],
        channels: vec![],
        release: false,
    };
    let Err(status_err) = client.fetch_task_streams(invalid_keys, schema).await else {
        return Err("expected invalid ticket to fail with TonicStatusError".into());
    };
    assert!(matches!(
        status_err,
        ExecutionError::TonicStatusError(status) if status.code() == tonic::Code::InvalidArgument
    ));

    Ok(())
}
