// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::common::spawn_buffered;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt, stream};
use sail_common::actor::ActorSystem;
use sail_common_datafusion::session::job::{JobRunner, QueryCancellation};
use sail_physical_plan::range_repartition::{RangeRepartitionExec, resolve_range_partitions};
use sail_telemetry::telemetry::global_metrics;
use sail_telemetry::{TracingExecOptions, trace_execution_plan};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::driver::{DriverActor, DriverComponents, DriverHandle, DriverMessage, DriverOptions};
use crate::job_graph::{JobGraph, JobGraphOptions};
use crate::shuffle::ShuffleBackendKind;

fn explain_job_graph(
    plan: Arc<dyn ExecutionPlan>,
    shuffle_backend: ShuffleBackendKind,
) -> Result<String> {
    JobGraph::try_new(plan, JobGraphOptions { shuffle_backend })
        .map(|graph| graph.to_string())
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

pub struct LocalJobRunner {
    session_id: String,
    next_job_id: AtomicU64,
    stopped: AtomicBool,
}

impl LocalJobRunner {
    pub fn new(session_id: String) -> Self {
        Self {
            session_id,
            next_job_id: AtomicU64::new(1),
            stopped: AtomicBool::new(false),
        }
    }
}

impl Default for LocalJobRunner {
    fn default() -> Self {
        Self::new(String::new())
    }
}

#[tonic::async_trait]
impl JobRunner for LocalJobRunner {
    fn explain(&self, plan: Arc<dyn ExecutionPlan>) -> Result<String> {
        explain_job_graph(
            plan,
            ShuffleBackendKind::Flight {
                compression: crate::shuffle::ShuffleCompression::None,
                connection_count: std::num::NonZeroUsize::MIN,
                initial_stream_window_size: None,
                initial_connection_window_size: None,
            },
        )
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        if self.stopped.load(Ordering::Relaxed) {
            return internal_err!("job runner is stopped");
        }
        let job_id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
        let options = TracingExecOptions {
            metrics: global_metrics(),
            session_id: Some(self.session_id.clone()),
            job_id: Some(job_id),
            stage: None,
            attempt: None,
            operator_id: None,
        };
        let context = ctx.task_ctx();
        let has_range_repartition = plan.exists(|node| Ok(node.is::<RangeRepartitionExec>()))?;
        let input: SendableRecordBatchStream = if has_range_repartition {
            // Resolve partitions on first poll so dropping the stream also stops the sample.
            let schema = plan.schema();
            let stream = stream::once(async move {
                let plan = resolve_range_partitions(plan, Arc::clone(&context)).await?;
                execute_stream(trace_execution_plan(plan, options)?, context)
            })
            .try_flatten();
            Box::pin(RecordBatchStreamAdapter::new(schema, stream))
        } else {
            execute_stream(trace_execution_plan(plan, options)?, context)?
        };

        let schema = input.schema();
        // Start the producer lazily on the runtime that created the stream. The
        // consumer can observe shutdown while the producer finishes a batch.
        let runtime = Handle::try_current().ok();
        let output = stream::once(async move {
            let _guard = runtime.as_ref().map(Handle::enter);
            spawn_buffered(input, 1)
        })
        .flatten();
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, output));
        Ok(QueryCancellation::cancel_stream_on_shutdown(ctx, stream))
    }

    async fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }
}

/// Applies the settings that cluster execution requires, on the driver that plans for the
/// cluster and on workers.
///
/// Each task of a stage decodes its own copy of the plan, so the partitions of a stage cannot
/// share state within a process. DataFusion's coordinated nested loop join fallback and its
/// hash join dynamic filter both assume that every partition of the plan reports to
/// process-local state, so both are disabled. Task-local TopK and aggregate dynamic filters
/// remain enabled.
pub fn apply_cluster_constraints(options: &mut ConfigOptions) {
    options.execution.enable_nlj_coordinated_fallback = false;
    options.optimizer.enable_join_dynamic_filter_pushdown = false;
}

/// Reapplies [`apply_cluster_constraints`] to a job's driver task context when a session
/// command (such as `SET datafusion.optimizer.enable_dynamic_filter_pushdown = true`) has
/// re-enabled an option that cluster execution must keep disabled.
pub(crate) fn constrain_job_context(context: Arc<TaskContext>) -> Arc<TaskContext> {
    let options = context.session_config().options();
    if !options.execution.enable_nlj_coordinated_fallback
        && !options.optimizer.enable_join_dynamic_filter_pushdown
    {
        return context;
    }
    let mut config = context.session_config().clone();
    apply_cluster_constraints(config.options_mut());
    Arc::new(TaskContext::new(
        context.task_id(),
        context.session_id(),
        config,
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        context.runtime_env(),
    ))
}

pub struct ClusterJobRunner {
    driver: DriverHandle,
    shuffle_backend: ShuffleBackendKind,
}

impl ClusterJobRunner {
    pub fn new(
        system: &mut ActorSystem,
        options: DriverOptions,
        components: DriverComponents,
    ) -> Self {
        let shuffle_backend = options.shuffle_backend.clone();
        let driver = DriverHandle::new(system.spawn::<DriverActor>((options, components)));
        Self {
            driver,
            shuffle_backend,
        }
    }

    pub fn driver(&self) -> DriverHandle {
        self.driver.clone()
    }
}

#[tonic::async_trait]
impl JobRunner for ClusterJobRunner {
    fn explain(&self, plan: Arc<dyn ExecutionPlan>) -> Result<String> {
        explain_job_graph(plan, self.shuffle_backend.clone())
    }

    /// Executes a plan on the cluster. This is where the cool stuff happens.
    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = execute_job(&self.driver, plan, ctx.task_ctx()).await?;
        Ok(QueryCancellation::cancel_stream_on_shutdown(ctx, stream))
    }

    async fn stop(&self) {
        let _ = self.driver.shutdown_and_wait().await;
    }
}

async fn execute_job(
    driver: &DriverHandle,
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    let (tx, rx) = oneshot::channel();
    driver
        .send(DriverMessage::ExecuteJob {
            plan,
            context,
            result: tx,
        })
        .await
        .map_err(|e| internal_datafusion_err!("{e}"))?;
    rx.await
        .map_err(|e| internal_datafusion_err!("failed to create job stream: {e}"))?
        .map_err(|e| internal_datafusion_err!("{e}"))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
    use sail_physical_plan::range_repartition::RangeSample;
    use sail_physical_plan::range_sample::RangePartitionSampleExec;

    use super::*;

    /// A source whose streams never return, which counts the streams that are open.
    #[derive(Debug)]
    struct Pending {
        schema: SchemaRef,
        open: Arc<AtomicUsize>,
    }

    struct Open(Arc<AtomicUsize>);

    impl Drop for Open {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl PartitionStream for Pending {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.open.fetch_add(1, Ordering::SeqCst);
            let open = Open(Arc::clone(&self.open));
            let stream = futures::stream::pending::<Result<RecordBatch>>().map(move |batch| {
                let _ = &open;
                batch
            });
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            ))
        }
    }

    #[tokio::test]
    async fn range_sample_runs_in_the_returned_stream() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let open = Arc::new(AtomicUsize::new(0));
        let source = Arc::new(Pending {
            schema: Arc::clone(&schema),
            open: Arc::clone(&open),
        });
        let input: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
            Arc::clone(&schema),
            vec![source],
            None,
            vec![],
            false,
            None,
        )?);
        let sample = Arc::new(RangeSample::try_new(
            Arc::new(RangePartitionSampleExec::try_new(Arc::clone(&input), 10)?),
            20.0,
            vec![SortOptions::default()],
            2,
        )?);
        let ordering = [PhysicalSortExpr::new_default(col("k", &schema)?)].into();
        let plan = Arc::new(RangeRepartitionExec::try_new(input, sample, ordering)?);
        let runner = LocalJobRunner::default();
        // The sample never ends, so the stream is returned before the sample runs, and
        // the executor of the stream can stop the sample.
        let ctx = SessionContext::new();
        let execute = runner.execute(&ctx, plan);
        let mut stream = tokio::time::timeout(Duration::from_secs(5), execute)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))??;
        assert_eq!(open.load(Ordering::SeqCst), 0);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stream.next())
                .await
                .is_err()
        );
        assert_eq!(open.load(Ordering::SeqCst), 1, "the sample reads the input");
        drop(stream);
        assert_eq!(open.load(Ordering::SeqCst), 0, "the sample stops");
        Ok(())
    }

    mod cluster_tests {
        use std::sync::{Arc, Mutex, PoisonError};
        use std::time::Duration;

        use arrow_flight::flight_service_server::FlightServiceServer;
        use datafusion::arrow::array::{AsArray, Int32Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::SendableRecordBatchStream;
        use datafusion::physical_expr::Partitioning;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use datafusion_proto::protobuf::PhysicalPlanNode;
        use futures::future::BoxFuture;
        use futures::{StreamExt, TryStreamExt};
        use prost::Message;
        use sail_common::actor::{ActorHandle, ActorSystem};
        use sail_common::config::{AppConfig, GRPC_MAX_MESSAGE_LENGTH_DEFAULT, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_common::server::{CONNECTION_GRACE_PERIOD, ServerBuilder};
        use sail_common::utils::retry::RetryStrategy;
        use sail_common_datafusion::error::CommonErrorCause;
        use sail_common_datafusion::session::job::JobRunner;
        use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
        use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
        use tokio::net::TcpListener;
        use tokio::sync::{Notify, oneshot};
        use tonic::codec::CompressionEncoding;
        use tonic::{Request, Response, Status};

        use crate::driver::job_scheduler::event_reporter;
        use crate::driver::{
            DriverClientSet, DriverComponents, DriverGateway, DriverGatewayOptions, DriverHandle,
            DriverOptions, DriverRegistryAccessor, TaskStatus,
        };
        use crate::error::{ExecutionError, ExecutionResult};
        use crate::id::{DriverId, JobId, TaskAttempt, TaskKey, TaskStreamKeySet, WorkerId};
        use crate::job_runner::ClusterJobRunner;
        use crate::rpc::{ClientOptions, server_options};
        use crate::stream::local::LocalStreamManager;
        use crate::stream::reader::TaskStreamSource;
        use crate::stream::service::{TaskStreamFetcher, TaskStreamFlightServer};
        use crate::task::definition::TaskDefinition;
        use crate::task_runner::{
            TaskBatchContext, TaskRunnerActor, TaskRunnerComponents, TaskRunnerExtensions,
            TaskRunnerMessage, TaskRunnerPlacement,
        };
        use crate::worker::r#gen::worker_service_server::{WorkerService, WorkerServiceServer};
        use crate::worker::r#gen::{
            CleanUpJobRequest, CleanUpJobResponse, RunTaskBatchRequest, RunTaskBatchResponse,
            StopTaskRequest, StopTaskResponse, StopWorkerRequest, StopWorkerResponse,
        };
        use crate::worker::peer_tracker::{PeerTracker, PeerTrackerOptions};
        use crate::worker::{WorkerActor, WorkerLocation, WorkerOptions};
        use crate::worker_manager::{LocalWorkerManager, WorkerLaunchOptions, WorkerManager};

        type TestError = Box<dyn std::error::Error>;

        struct BlockingGate {
            release: Option<std::sync::mpsc::Sender<()>>,
            handle: Option<tokio::task::JoinHandle<()>>,
        }

        impl BlockingGate {
            async fn acquire() -> Result<Self, TestError> {
                let (started_tx, started_rx) = oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let handle = tokio::task::spawn_blocking(move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                });
                started_rx.await?;
                Ok(Self {
                    release: Some(release_tx),
                    handle: Some(handle),
                })
            }

            async fn release(mut self) -> Result<(), TestError> {
                if let Some(tx) = self.release.take() {
                    let _ = tx.send(());
                }
                if let Some(handle) = self.handle.take() {
                    handle.await?;
                }
                Ok(())
            }
        }

        impl Drop for BlockingGate {
            fn drop(&mut self) {
                if let Some(tx) = self.release.take() {
                    let _ = tx.send(());
                }
            }
        }

        #[derive(Default)]
        struct SingleDriverRegistry {
            driver: Mutex<Option<(DriverId, DriverHandle)>>,
        }

        impl SingleDriverRegistry {
            fn set(&self, driver_id: DriverId, handle: DriverHandle) {
                let mut guard = self.driver.lock().unwrap_or_else(PoisonError::into_inner);
                *guard = Some((driver_id, handle));
            }
        }

        #[tonic::async_trait]
        impl DriverRegistryAccessor for SingleDriverRegistry {
            async fn get(&self, driver_id: DriverId) -> ExecutionResult<DriverHandle> {
                let guard = self.driver.lock().unwrap_or_else(PoisonError::into_inner);
                match guard.as_ref() {
                    Some((id, handle)) if *id == driver_id => Ok(handle.clone()),
                    _ => Err(ExecutionError::InvalidArgument(format!(
                        "driver {driver_id} not found"
                    ))),
                }
            }
        }

        fn int_schema() -> SchemaRef {
            Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]))
        }

        fn int_batch(value: i32) -> Result<RecordBatch, TestError> {
            Ok(RecordBatch::try_new(
                int_schema(),
                vec![Arc::new(Int32Array::from(vec![value]))],
            )?)
        }

        fn cluster_session(config: &AppConfig) -> SessionContext {
            let session_config = SessionConfig::new()
                .with_extension(Arc::new(RepartitionBufferConfig::new(
                    config.cluster.task_stream_buffer,
                )))
                .with_extension(Arc::new(ShuffleWriteConfig::new(
                    config.cluster.shuffle_write_buffer_size,
                )));
            SessionContext::new_with_config(session_config)
        }

        fn cluster_config(timeout_secs: u64, max_attempts: usize) -> Result<AppConfig, TestError> {
            let mut config = AppConfig::load()?;
            config.cluster.driver_listen_host = "127.0.0.1".to_string();
            config.cluster.driver_listen_port = 0;
            config.cluster.driver_external_host = "127.0.0.1".to_string();
            config.cluster.driver_external_port = 0;
            config.cluster.worker_initial_count = 1;
            config.cluster.worker_max_count = 1;
            config.cluster.worker_task_slots = 4;
            config.cluster.task_stream_creation_timeout_secs = timeout_secs;
            config.cluster.task_max_attempts = max_attempts;
            config.catalog.system.store = SystemCatalogStore::Memory;
            config.telemetry.export_traces = false;
            config.telemetry.export_metrics = false;
            config.telemetry.export_logs = false;
            Ok(config)
        }

        async fn collect_i32_values(
            stream: SendableRecordBatchStream,
        ) -> Result<Vec<i32>, TestError> {
            let batches: Vec<RecordBatch> = stream.try_collect().await?;
            let mut values = vec![];
            for batch in batches {
                values.extend(batch.column(0).as_primitive::<Int32Type>().values());
            }
            values.sort();
            Ok(values)
        }

        struct LocalTaskStreamFetcher {
            task_runner: ActorHandle<TaskRunnerActor>,
        }

        #[tonic::async_trait]
        impl TaskStreamFetcher<TaskStreamKeySet> for LocalTaskStreamFetcher {
            async fn fetch(
                &self,
                keys: TaskStreamKeySet,
                sender: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
            ) -> ExecutionResult<()> {
                self.task_runner
                    .send(TaskRunnerMessage::FetchLocalStreams {
                        keys,
                        result: sender,
                    })
                    .await
                    .map_err(ExecutionError::from)
            }
        }

        enum FaultMode {
            /// For `target_job_id`: attempt 0 fails in `TaskPreparation` before `CreateLocalStream`,
            /// and attempt 1 sleeps past `task_stream_creation_timeout` before running cleanly.
            FinalStageRetryAfterPrepFailure {
                target_job_id: JobId,
                attempt_1_delay: Duration,
            },
            /// Scenario Z-cancel for `target_job_id`:
            /// Stage 1 p0 creates its output stream and waits on Stage 0 p0's pending local stream,
            /// Stage 0 p0 is admitted under `BlockingGate`, and Stage 1 p1 fails with a real error.
            ScenarioZCancel {
                target_job_id: JobId,
                allow_stage0: Arc<Notify>,
                stage0_admitted: Arc<Notify>,
                gate: Arc<Mutex<Option<BlockingGate>>>,
                error_message: String,
            },
        }

        struct FaultInjectingWorkerService {
            task_runner: ActorHandle<TaskRunnerActor>,
            shutdown: Mutex<Option<oneshot::Sender<()>>>,
            mode: Arc<FaultMode>,
        }

        impl FaultInjectingWorkerService {
            async fn admit(
                task_runner: &ActorHandle<TaskRunnerActor>,
                job_id: JobId,
                stage: usize,
                tasks: Vec<TaskAttempt>,
                definition: Arc<TaskDefinition>,
                session: Arc<crate::worker::r#gen::JobSession>,
                peers: Vec<WorkerLocation>,
            ) -> Result<(), Status> {
                let (result, rx) = oneshot::channel();
                task_runner
                    .send(TaskRunnerMessage::RunTaskBatch {
                        job_id,
                        stage,
                        tasks,
                        definition,
                        context: TaskBatchContext::Worker(session),
                        peers,
                        result,
                    })
                    .await
                    .map_err(ExecutionError::from)?;
                rx.await
                    .map_err(|_| Status::unavailable("task runner stopped before admission"))??;
                Ok(())
            }
        }

        #[tonic::async_trait]
        impl WorkerService for FaultInjectingWorkerService {
            async fn run_task_batch(
                &self,
                request: Request<RunTaskBatchRequest>,
            ) -> Result<Response<RunTaskBatchResponse>, Status> {
                let RunTaskBatchRequest {
                    job_id,
                    stage,
                    tasks,
                    definition,
                    peers,
                    session,
                } = request.into_inner();
                let job_id = JobId::from(job_id);
                let session = Arc::new(
                    session.ok_or_else(|| Status::invalid_argument("missing job session"))?,
                );
                let peers = peers
                    .into_iter()
                    .map(|x| x.try_into())
                    .collect::<ExecutionResult<Vec<WorkerLocation>>>()?;
                let definition = crate::task::r#gen::TaskDefinition::decode(definition.as_slice())
                    .map_err(|e| {
                        Status::invalid_argument(format!("invalid task definition: {e}"))
                    })?;
                let mut definition = TaskDefinition::try_from(definition)?;
                let stage = usize::try_from(stage)
                    .map_err(|_| Status::invalid_argument("stage overflow"))?;
                let tasks = tasks
                    .into_iter()
                    .map(|task| {
                        Ok(TaskAttempt {
                            partition: usize::try_from(task.partition)
                                .map_err(|_| Status::invalid_argument("partition overflow"))?,
                            attempt: usize::try_from(task.attempt)
                                .map_err(|_| Status::invalid_argument("attempt overflow"))?,
                        })
                    })
                    .collect::<Result<Vec<_>, Status>>()?;

                match self.mode.as_ref() {
                    FaultMode::FinalStageRetryAfterPrepFailure {
                        target_job_id,
                        attempt_1_delay,
                    } if job_id == *target_job_id => {
                        let attempt = tasks.first().map(|t| t.attempt).unwrap_or(0);
                        if attempt == 0 {
                            definition.plan =
                                Arc::from(PhysicalPlanNode::default().encode_to_vec());
                            Self::admit(
                                &self.task_runner,
                                job_id,
                                stage,
                                tasks,
                                Arc::new(definition),
                                session,
                                peers,
                            )
                            .await?;
                        } else {
                            let delay = *attempt_1_delay;
                            let task_runner = self.task_runner.clone();
                            let definition = Arc::new(definition);
                            tokio::spawn(async move {
                                tokio::time::sleep(delay).await;
                                let _ = Self::admit(
                                    &task_runner,
                                    job_id,
                                    stage,
                                    tasks,
                                    definition,
                                    session,
                                    peers,
                                )
                                .await;
                            });
                        }
                        Ok(Response::new(RunTaskBatchResponse {}))
                    }
                    FaultMode::ScenarioZCancel {
                        target_job_id,
                        allow_stage0,
                        stage0_admitted,
                        gate,
                        error_message,
                    } if job_id == *target_job_id => {
                        let definition = Arc::new(definition);
                        if stage == 0 {
                            let allow_stage0 = Arc::clone(allow_stage0);
                            let stage0_admitted = Arc::clone(stage0_admitted);
                            let task_runner = self.task_runner.clone();
                            tokio::spawn(async move {
                                allow_stage0.notified().await;
                                if Self::admit(
                                    &task_runner,
                                    job_id,
                                    stage,
                                    tasks,
                                    definition,
                                    session,
                                    peers,
                                )
                                .await
                                .is_ok()
                                {
                                    stage0_admitted.notify_one();
                                }
                            });
                        } else {
                            for task in tasks {
                                if task.partition == 0 {
                                    let task_peers = peers
                                        .iter()
                                        .map(|peer| WorkerLocation {
                                            worker_id: peer.worker_id,
                                            host: peer.host.clone(),
                                            port: peer.port,
                                        })
                                        .collect();
                                    Self::admit(
                                        &self.task_runner,
                                        job_id,
                                        stage,
                                        vec![task],
                                        Arc::clone(&definition),
                                        Arc::clone(&session),
                                        task_peers,
                                    )
                                    .await?;
                                    let allow_stage0 = Arc::clone(allow_stage0);
                                    let gate = Arc::clone(gate);
                                    tokio::spawn(async move {
                                        // Allow Stage 1 p0 to prepare, create its local stream,
                                        // subscribe JobOutputStream, and wait on Stage 0 p0.
                                        tokio::time::sleep(Duration::from_millis(200)).await;
                                        if let Ok(acquired) = BlockingGate::acquire().await {
                                            let mut slot =
                                                gate.lock().unwrap_or_else(PoisonError::into_inner);
                                            *slot = Some(acquired);
                                            allow_stage0.notify_one();
                                        }
                                    });
                                } else {
                                    let stage0_admitted = Arc::clone(stage0_admitted);
                                    let task_runner = self.task_runner.clone();
                                    let error_message = error_message.clone();
                                    tokio::spawn(async move {
                                        stage0_admitted.notified().await;
                                        let _ = task_runner
                                            .send(TaskRunnerMessage::ReportTaskStatus {
                                                key: task.task_key(job_id, stage),
                                                status: TaskStatus::Failed,
                                                message: Some(error_message.clone()),
                                                cause: Some(CommonErrorCause::Execution(
                                                    error_message,
                                                )),
                                                commit_messages: vec![],
                                            })
                                            .await;
                                    });
                                }
                            }
                        }
                        Ok(Response::new(RunTaskBatchResponse {}))
                    }
                    _ => {
                        Self::admit(
                            &self.task_runner,
                            job_id,
                            stage,
                            tasks,
                            Arc::new(definition),
                            session,
                            peers,
                        )
                        .await?;
                        Ok(Response::new(RunTaskBatchResponse {}))
                    }
                }
            }

            async fn stop_task(
                &self,
                request: Request<StopTaskRequest>,
            ) -> Result<Response<StopTaskResponse>, Status> {
                let StopTaskRequest {
                    job_id,
                    stage,
                    partition,
                    attempt,
                } = request.into_inner();
                self.task_runner
                    .send(TaskRunnerMessage::StopTask {
                        key: TaskKey {
                            job_id: job_id.into(),
                            stage: stage as usize,
                            partition: partition as usize,
                            attempt: attempt as usize,
                        },
                    })
                    .await
                    .map_err(ExecutionError::from)?;
                Ok(Response::new(StopTaskResponse {}))
            }

            async fn clean_up_job(
                &self,
                request: Request<CleanUpJobRequest>,
            ) -> Result<Response<CleanUpJobResponse>, Status> {
                let CleanUpJobRequest { job_id, stage } = request.into_inner();
                let job_id = job_id.into();
                let stage = stage.map(|x| x as usize);
                if stage.is_none() {
                    self.task_runner
                        .send(TaskRunnerMessage::CloseJob { job_id })
                        .await
                        .map_err(ExecutionError::from)?;
                }
                self.task_runner
                    .send(TaskRunnerMessage::CleanUpLocalStreams { job_id, stage })
                    .await
                    .map_err(ExecutionError::from)?;
                Ok(Response::new(CleanUpJobResponse {}))
            }

            async fn stop_worker(
                &self,
                _request: Request<StopWorkerRequest>,
            ) -> Result<Response<StopWorkerResponse>, Status> {
                let _ = self.task_runner.send(TaskRunnerMessage::Shutdown).await;
                let tx = self
                    .shutdown
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if let Some(tx) = tx {
                    let _ = tx.send(());
                }
                Ok(Response::new(StopWorkerResponse {}))
            }
        }

        struct FaultInjectingWorkerManager {
            runtime: RuntimeHandle,
            session: SessionContext,
            mode: Arc<FaultMode>,
        }

        #[tonic::async_trait]
        impl WorkerManager for FaultInjectingWorkerManager {
            fn launch_worker(
                &self,
                system: &mut ActorSystem,
                id: WorkerId,
                options: WorkerLaunchOptions,
            ) -> BoxFuture<'static, ExecutionResult<()>> {
                let worker_options = WorkerOptions::local(
                    id,
                    options.clone(),
                    self.runtime.clone(),
                    self.session.clone(),
                );
                let placeholder_options = WorkerOptions::local(
                    id,
                    WorkerLaunchOptions {
                        driver_id: DriverId::from(999),
                        driver_external_port: 1,
                        rpc_retry_strategy: RetryStrategy::Fixed {
                            max_count: 0,
                            delay: Duration::from_millis(1),
                        },
                        ..options
                    },
                    self.runtime.clone(),
                    self.session.clone(),
                );
                let placeholder_worker = system.spawn::<WorkerActor>(placeholder_options);
                let driver = DriverClientSet::new(
                    worker_options.driver_id,
                    ClientOptions {
                        enable_tls: worker_options.enable_tls,
                        host: worker_options.driver_host.clone(),
                        port: worker_options.driver_port,
                        flight_connection_count: worker_options
                            .shuffle_backend
                            .flight_connection_count(),
                        flight_initial_stream_window_size: worker_options
                            .shuffle_backend
                            .flight_initial_stream_window_size(),
                        flight_initial_connection_window_size: worker_options
                            .shuffle_backend
                            .flight_initial_connection_window_size(),
                    },
                );
                let task_runner = system.spawn::<TaskRunnerActor>(TaskRunnerComponents {
                    session_id: worker_options.session_id.clone(),
                    extensions: TaskRunnerExtensions {
                        local_streams: LocalStreamManager::new((&worker_options).into()),
                        storage_streams: None,
                        celeborn_streams: None,
                    },
                    placement: TaskRunnerPlacement::Worker {
                        worker_id: id,
                        sequence: 42,
                        driver: driver.clone(),
                        worker: placeholder_worker,
                        peers: Box::new(PeerTracker::new(PeerTrackerOptions::from(
                            &worker_options,
                        ))),
                        retry_strategy: worker_options.rpc_retry_strategy.clone(),
                        context: self.session.task_ctx(),
                    },
                });
                let compression = worker_options.shuffle_backend.flight_compression();
                let mode = Arc::clone(&self.mode);
                Box::pin(async move {
                    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
                    let port = listener.local_addr()?.port();
                    let (shutdown_tx, shutdown_rx) = oneshot::channel();
                    let worker_service = WorkerServiceServer::new(FaultInjectingWorkerService {
                        task_runner: task_runner.clone(),
                        shutdown: Mutex::new(Some(shutdown_tx)),
                        mode,
                    })
                    .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd);
                    let flight_service =
                        FlightServiceServer::new(TaskStreamFlightServer::<TaskStreamKeySet>::new(
                            Box::new(LocalTaskStreamFetcher { task_runner }),
                            compression,
                        ))
                        .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
                        .accept_compressed(CompressionEncoding::Gzip)
                        .accept_compressed(CompressionEncoding::Zstd)
                        .send_compressed(CompressionEncoding::Gzip)
                        .send_compressed(CompressionEncoding::Zstd);
                    tokio::spawn(async move {
                        let _ = ServerBuilder::new("test_fault_worker", server_options())
                            .with_shutdown_grace_period(CONNECTION_GRACE_PERIOD)
                            .add_service(
                                worker_service,
                                Some(crate::worker::r#gen::FILE_DESCRIPTOR_SET),
                            )
                            .await
                            .add_service(flight_service, None)
                            .await
                            .serve(listener, async {
                                let _ = shutdown_rx.await;
                            })
                            .await;
                    });
                    driver
                        .core
                        .register_worker(id, "127.0.0.1".to_string(), port)
                        .await?;
                    Ok(())
                })
            }

            async fn stop(&self) -> ExecutionResult<()> {
                Ok(())
            }
        }

        async fn start_cluster(
            config: &AppConfig,
            name: &str,
            worker_manager: Box<dyn WorkerManager>,
        ) -> Result<(ActorSystem, DriverGateway, ClusterJobRunner, SessionContext), TestError>
        {
            let handle = tokio::runtime::Handle::current();
            let runtime = RuntimeHandle::new(handle.clone(), handle);
            let mut gateway = DriverGateway::try_new(DriverGatewayOptions::new(config)).await?;
            let registry = Arc::new(SingleDriverRegistry::default());
            let driver_id = DriverId::from(1);
            let options = DriverOptions::try_new(
                config,
                runtime,
                name.to_string(),
                driver_id,
                gateway.port(),
            )?;
            let components = DriverComponents {
                worker_manager,
                event_reporter: event_reporter(config)?,
            };
            let mut system = ActorSystem::new();
            let runner = ClusterJobRunner::new(&mut system, options, components);
            registry.set(driver_id, runner.driver());
            gateway.start(registry);
            runner.driver().activate().await?;
            let session = cluster_session(config);
            Ok((system, gateway, runner, session))
        }

        #[test]
        fn cluster_pipelined_shuffle_survives_slow_producer_startup_past_creation_timeout()
        -> Result<(), TestError> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(1)
                .enable_all()
                .build()?;

            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(30), async {
                    let config = cluster_config(1, 1)?;
                    let handle = tokio::runtime::Handle::current();
                    let rt_handle = RuntimeHandle::new(handle.clone(), handle);
                    let worker_manager =
                        Box::new(LocalWorkerManager::new(rt_handle, cluster_session(&config)));
                    let (_system, mut gateway, runner, session) =
                        start_cluster(&config, "e2e-slow-producer", worker_manager).await?;

                    // Warmup query ensures the worker is registered before the timed test.
                    let warmup = MemorySourceConfig::try_new_exec(
                        &[vec![int_batch(1)?]],
                        int_schema(),
                        None,
                    )?;
                    assert_eq!(
                        collect_i32_values(runner.execute(&session, warmup).await?).await?,
                        vec![1]
                    );

                    // Multi-stage pipelined hash shuffle delayed past `task_stream_creation_timeout` (1s).
                    let schema = int_schema();
                    let input = MemorySourceConfig::try_new_exec(
                        &[vec![int_batch(10)?], vec![int_batch(20)?]],
                        Arc::clone(&schema),
                        None,
                    )?;
                    let plan: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                        input,
                        Partitioning::Hash(vec![col("x", &schema)?], 2),
                    )?);

                    let gate = BlockingGate::acquire().await?;
                    let stream = runner.execute(&session, plan).await?;
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    gate.release().await?;

                    let values = collect_i32_values(stream).await?;
                    assert_eq!(values, vec![10, 20]);

                    runner.stop().await;
                    gateway.stop().await;
                    Ok::<_, TestError>(())
                })
                .await?
            })
        }

        #[test]
        fn cluster_final_stage_retry_after_preparation_failure_survives_creation_timeout()
        -> Result<(), TestError> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(2)
                .enable_all()
                .build()?;

            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(30), async {
                    let config = cluster_config(1, 2)?;
                    let handle = tokio::runtime::Handle::current();
                    let rt_handle = RuntimeHandle::new(handle.clone(), handle);
                    let mode = Arc::new(FaultMode::FinalStageRetryAfterPrepFailure {
                        target_job_id: JobId::from(2),
                        attempt_1_delay: Duration::from_millis(1500),
                    });
                    let worker_manager = Box::new(FaultInjectingWorkerManager {
                        runtime: rt_handle,
                        session: cluster_session(&config),
                        mode,
                    });
                    let (_system, mut gateway, runner, session) =
                        start_cluster(&config, "e2e-final-stage-retry", worker_manager).await?;

                    // Job 1 warmup ensures worker registration.
                    let warmup = MemorySourceConfig::try_new_exec(
                        &[vec![int_batch(1)?]],
                        int_schema(),
                        None,
                    )?;
                    assert_eq!(
                        collect_i32_values(runner.execute(&session, warmup).await?).await?,
                        vec![1]
                    );

                    // Job 2: final-stage attempt 0 fails in `TaskPreparation` before `CreateLocalStream`,
                    // and attempt 1 starts after 1.5s (> 1s `task_stream_creation_timeout`).
                    // Deferred `Running` prevents premature `JobOutputStream` subscription on attempt 0.
                    let plan = MemorySourceConfig::try_new_exec(
                        &[vec![int_batch(42)?]],
                        int_schema(),
                        None,
                    )?;
                    let values = collect_i32_values(runner.execute(&session, plan).await?).await?;
                    assert_eq!(values, vec![42]);

                    runner.stop().await;
                    gateway.stop().await;
                    Ok::<_, TestError>(())
                })
                .await?
            })
        }

        #[test]
        fn cluster_scenario_z_cancel_preserves_real_error_from_sibling_stage_task()
        -> Result<(), TestError> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(1)
                .enable_all()
                .build()?;

            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(30), async {
                    let config = cluster_config(5, 1)?;
                    let handle = tokio::runtime::Handle::current();
                    let rt_handle = RuntimeHandle::new(handle.clone(), handle);
                    let gate = Arc::new(Mutex::new(None));
                    let mode = Arc::new(FaultMode::ScenarioZCancel {
                        target_job_id: JobId::from(2),
                        allow_stage0: Arc::new(Notify::new()),
                        stage0_admitted: Arc::new(Notify::new()),
                        gate: Arc::clone(&gate),
                        error_message: "stage 1 partition 1 real failure".to_string(),
                    });
                    let worker_manager = Box::new(FaultInjectingWorkerManager {
                        runtime: rt_handle,
                        session: cluster_session(&config),
                        mode,
                    });
                    let (_system, mut gateway, runner, session) =
                        start_cluster(&config, "e2e-scenario-z-cancel", worker_manager).await?;

                    // Job 1 warmup ensures worker registration.
                    let warmup = MemorySourceConfig::try_new_exec(
                        &[vec![int_batch(1)?]],
                        int_schema(),
                        None,
                    )?;
                    assert_eq!(
                        collect_i32_values(runner.execute(&session, warmup).await?).await?,
                        vec![1]
                    );

                    // Job 2: Stage 0 (1 partition) -> Stage 1 (2 partitions, RoundRobinBatch).
                    // Stage 1 p0 subscribes to Stage 0 p0 while Stage 0 p0 is blocked in preparation;
                    // Stage 1 p1 fails with a real error, triggering StopTask on Stage 0 p0.
                    let input = MemorySourceConfig::try_new_exec(
                        &[vec![int_batch(10)?]],
                        int_schema(),
                        None,
                    )?;
                    let plan: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                        input,
                        Partitioning::RoundRobinBatch(2),
                    )?);
                    let mut stream = runner.execute(&session, plan).await?;
                    let mut observed_error = None;
                    while let Some(item) = stream.next().await {
                        if let Err(error) = item {
                            observed_error = Some(error.to_string());
                            break;
                        }
                    }

                    // Always release the blocking gate before shutting down.
                    let held = gate.lock().unwrap_or_else(PoisonError::into_inner).take();
                    if let Some(held) = held {
                        held.release().await?;
                    }

                    let error =
                        observed_error.ok_or("expected job failure from stage 1 partition 1")?;
                    assert!(
                        error.contains("stage 1 partition 1 real failure"),
                        "expected real stage 1 p1 error, got: {error}"
                    );
                    assert!(
                        !error.contains("task canceled"),
                        "real error was masked by task canceled: {error}"
                    );

                    runner.stop().await;
                    gateway.stop().await;
                    Ok::<_, TestError>(())
                })
                .await?
            })
        }
    }
}
