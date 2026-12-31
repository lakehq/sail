// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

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
use sail_common_datafusion::catalog::{TableAccessCleanup, TableAccessCleanupGuard};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::{
    AccessCleanupStream, JobRunner, QueryCancellation, extract_access_cleanups,
};
use sail_physical_plan::barrier::ConditionalCreate;
use sail_physical_plan::range_repartition::{RangeRepartitionExec, resolve_range_partitions};
use sail_telemetry::telemetry::global_metrics;
use sail_telemetry::{TracingExecOptions, trace_execution_plan};
use tokio::sync::oneshot;

use crate::driver::{DriverActor, DriverComponents, DriverHandle, DriverMessage, DriverOptions};
use crate::job_graph::{JobGraph, JobGraphOptions};
use crate::shuffle::ShuffleBackendKind;

fn explain_job_graph(
    plan: Arc<dyn ExecutionPlan>,
    shuffle_backend: ShuffleBackendKind,
) -> Result<String> {
    let (plan, _cleanups) = extract_access_cleanups(plan)?;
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
        let (plan, cleanups) = extract_access_cleanups(plan)?;
        let mut cleanup_guard = TableAccessCleanupGuard::new(cleanups);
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
        let mut context = ctx.task_ctx();
        let (plan, create) = ConditionalCreate::extract(plan, &mut context)?;
        let has_range_repartition = plan.exists(|node| Ok(node.is::<RangeRepartitionExec>()))?;
        let input: SendableRecordBatchStream = if has_range_repartition || create.is_some() {
            // Resolve partitions on first poll so dropping the stream also stops the sample.
            let schema = plan.schema();
            let stream = stream::once(async move {
                let plan = match create {
                    Some(create) => create.resolve(plan, context.clone()).await?,
                    None => plan,
                };
                let plan = resolve_range_partitions(plan, Arc::clone(&context)).await?;
                execute_stream(trace_execution_plan(plan, options)?, context)
            })
            .try_flatten();
            Box::pin(RecordBatchStreamAdapter::new(schema, stream))
        } else {
            execute_stream(trace_execution_plan(plan, options)?, context)?
        };

        let schema = input.schema();
        // Start the producer lazily on the compute runtime with a 1-batch buffer.
        // Keeping a dedicated producer task lets direct stream consumers observe
        // shutdown while a batch is in flight (server RPCs also wrap streams at
        // the protocol boundary for encoding and heartbeats).
        let runtime = ctx.try_runtime_handle();
        let output = stream::once(async move {
            let _guard = runtime.as_ref().map(|r| r.compute().enter());
            spawn_buffered(input, 1)
        })
        .flatten();
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, output));
        let stream = QueryCancellation::cancel_stream_on_shutdown(ctx, stream);
        Ok(AccessCleanupStream::wrap(stream, cleanup_guard.take()))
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
        let vended_object_stores = Arc::new(OnceLock::new());
        let driver = DriverHandle::new(
            system.spawn::<DriverActor>((options, components, Arc::clone(&vended_object_stores))),
            vended_object_stores,
        );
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
        let (plan, cleanups) = extract_access_cleanups(plan)?;
        let mut cleanup_guard = TableAccessCleanupGuard::new(cleanups.clone());
        let context = ctx.task_ctx();
        let stream = execute_job(&self.driver, plan, context, cleanups).await?;
        let stream = QueryCancellation::cancel_stream_on_shutdown(ctx, stream);
        Ok(AccessCleanupStream::wrap(stream, cleanup_guard.take()))
    }

    async fn stop(&self) {
        let _ = self.driver.shutdown_and_wait().await;
    }
}

async fn execute_job(
    driver: &DriverHandle,
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    access_cleanups: Vec<TableAccessCleanup>,
) -> Result<SendableRecordBatchStream> {
    let (tx, rx) = oneshot::channel();
    driver
        .send(DriverMessage::ExecuteJob {
            plan,
            context,
            access_cleanups,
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

    impl PartitionStream for Pending {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            self.open.fetch_add(1, Ordering::SeqCst);
            let open = std::mem::DropGuard::new(Arc::clone(&self.open), |open| {
                open.fetch_sub(1, Ordering::SeqCst);
            });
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
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
        use datafusion::physical_plan::streaming::StreamingTableExec;
        use datafusion::prelude::{SessionConfig, SessionContext};
        use datafusion_proto::protobuf::PhysicalPlanNode;
        use futures::future::BoxFuture;
        use futures::{StreamExt, TryStreamExt};
        use prost::Message;
        use sail_catalog::command::CatalogCommand;
        use sail_catalog::provider::{CreateTableMode, CreateTableOptions};
        use sail_common::actor::{ActorHandle, ActorSystem};
        use sail_common::config::{AppConfig, GRPC_MAX_MESSAGE_LENGTH_DEFAULT, SystemCatalogStore};
        use sail_common::runtime::RuntimeHandle;
        use sail_common::server::{CONNECTION_GRACE_PERIOD, ServerBuilder};
        use sail_common_datafusion::error::CommonErrorCause;
        use sail_common_datafusion::session::job::JobRunner;
        use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
        use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
        use sail_physical_plan::barrier::BarrierExec;
        use sail_physical_plan::catalog_command::CatalogCommandExec;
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
        use crate::test_utils::{BlockingGate, TestError};
        use crate::worker::r#gen::worker_service_server::{WorkerService, WorkerServiceServer};
        use crate::worker::r#gen::{
            CleanUpJobRequest, CleanUpJobResponse, JobSession, RunTaskBatchRequest,
            RunTaskBatchResponse, StopTaskRequest, StopTaskResponse, StopWorkerRequest,
            StopWorkerResponse,
        };
        use crate::worker::peer_tracker::{PeerTracker, PeerTrackerOptions};
        use crate::worker::{WorkerActor, WorkerLocation, WorkerOptions};
        use crate::worker_manager::{LocalWorkerManager, WorkerLaunchOptions, WorkerManager};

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

        struct WorkerRegistrationTracker {
            expected: usize,
            registered: AtomicUsize,
            ready: Notify,
        }

        impl WorkerRegistrationTracker {
            fn new(expected: usize) -> Arc<Self> {
                Arc::new(Self {
                    expected,
                    registered: AtomicUsize::new(0),
                    ready: Notify::new(),
                })
            }

            fn mark_registered(&self) {
                if self.registered.fetch_add(1, Ordering::SeqCst) + 1 >= self.expected {
                    self.ready.notify_waiters();
                }
            }

            async fn wait_ready(&self) {
                loop {
                    let notified = self.ready.notified();
                    if self.registered.load(Ordering::SeqCst) >= self.expected {
                        return;
                    }
                    notified.await;
                }
            }
        }

        fn int_schema() -> SchemaRef {
            Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]))
        }

        fn memory_plan(partitions: &[Vec<i32>]) -> Result<Arc<dyn ExecutionPlan>, TestError> {
            let schema = int_schema();
            let batches = partitions
                .iter()
                .map(|values| {
                    let batch = RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![Arc::new(Int32Array::from(values.clone()))],
                    )?;
                    Ok(vec![batch])
                })
                .collect::<Result<Vec<_>, TestError>>()?;
            Ok(MemorySourceConfig::try_new_exec(&batches, schema, None)?)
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

        fn cluster_config(
            timeout_secs: u64,
            max_attempts: usize,
            workers: usize,
            slots: usize,
        ) -> Result<AppConfig, TestError> {
            let mut config = AppConfig::load()?;
            config.cluster.driver_listen_host = "127.0.0.1".to_string();
            config.cluster.driver_listen_port = 0;
            config.cluster.driver_external_host = "127.0.0.1".to_string();
            config.cluster.driver_external_port = 0;
            config.cluster.worker_initial_count = workers;
            config.cluster.worker_max_count = workers;
            config.cluster.worker_task_slots = slots;
            config.cluster.task_stream_creation_timeout_secs = timeout_secs;
            config.cluster.task_max_attempts = max_attempts;
            config.catalog.system.store = SystemCatalogStore::Memory;
            config.telemetry.disable();
            Ok(config)
        }

        fn run_cluster_test<F, Fut>(max_blocking_threads: usize, f: F) -> Result<(), TestError>
        where
            F: FnOnce() -> Fut,
            Fut: Future<Output = Result<(), TestError>>,
        {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(max_blocking_threads)
                .enable_all()
                .build()?;
            runtime.block_on(async { tokio::time::timeout(Duration::from_secs(30), f()).await? })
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

        /// Builds an inert `ActorHandle<WorkerActor>` without polling `WorkerActor::start`,
        /// so the test worker does not bind a second server or issue background RPCs.
        fn inert_worker_handle(
            options: WorkerOptions,
        ) -> ExecutionResult<ActorHandle<WorkerActor>> {
            let idle = tokio::runtime::Builder::new_current_thread().build()?;
            let handle = {
                let _guard = idle.enter();
                let mut system = ActorSystem::new();
                system.spawn::<WorkerActor>(options)
            };
            idle.shutdown_background();
            Ok(handle)
        }

        struct DecodedTaskBatch {
            job_id: JobId,
            stage: usize,
            tasks: Vec<TaskAttempt>,
            definition: TaskDefinition,
            session: Arc<JobSession>,
            storage_routes: Option<sail_object_store::StorageRoutes>,
            peers: Vec<WorkerLocation>,
        }

        fn decode_task_batch(request: RunTaskBatchRequest) -> Result<DecodedTaskBatch, Status> {
            let RunTaskBatchRequest {
                job_id,
                stage,
                tasks,
                definition,
                peers,
                session,
                storage_routes,
            } = request;
            let job_id = JobId::from(job_id);
            let session =
                Arc::new(session.ok_or_else(|| Status::invalid_argument("missing job session"))?);
            let peers = peers
                .into_iter()
                .map(|x| x.try_into())
                .collect::<ExecutionResult<Vec<WorkerLocation>>>()?;
            let definition = crate::task::r#gen::TaskDefinition::decode(definition.as_slice())
                .map_err(|e| Status::invalid_argument(format!("invalid task definition: {e}")))?;
            let definition = TaskDefinition::try_from(definition)?;
            let stage =
                usize::try_from(stage).map_err(|_| Status::invalid_argument("stage overflow"))?;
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
            Ok(DecodedTaskBatch {
                job_id,
                stage,
                tasks,
                definition,
                session,
                storage_routes: storage_routes.map(TryInto::try_into).transpose()?,
                peers,
            })
        }

        async fn admit_task_batch(
            task_runner: &ActorHandle<TaskRunnerActor>,
            batch: DecodedTaskBatch,
        ) -> Result<(), Status> {
            let (result, rx) = oneshot::channel();
            task_runner
                .send(TaskRunnerMessage::RunTaskBatch {
                    job_id: batch.job_id,
                    stage: batch.stage,
                    tasks: batch.tasks,
                    definition: Arc::new(batch.definition),
                    context: TaskBatchContext::Worker {
                        session: batch.session,
                        storage_routes: batch.storage_routes,
                    },
                    peers: batch.peers,
                    result,
                })
                .await
                .map_err(ExecutionError::from)?;
            rx.await
                .map_err(|_| Status::unavailable("task runner stopped before admission"))??;
            Ok(())
        }

        struct LocalTaskStreamFetcher {
            task_runner: ActorHandle<TaskRunnerActor>,
            mode: Arc<FaultMode>,
        }

        #[tonic::async_trait]
        impl TaskStreamFetcher<TaskStreamKeySet> for LocalTaskStreamFetcher {
            async fn fetch(
                &self,
                keys: TaskStreamKeySet,
                sender: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
            ) -> ExecutionResult<()> {
                let (inner_tx, inner_rx) = oneshot::channel();
                self.task_runner
                    .send(TaskRunnerMessage::FetchLocalStreams {
                        keys: keys.clone(),
                        result: inner_tx,
                    })
                    .await
                    .map_err(ExecutionError::from)?;
                let result = inner_rx.await?;
                let ok = result.is_ok();
                let _ = sender.send(result);
                if ok {
                    match self.mode.as_ref() {
                        FaultMode::SlowProducerAfterConsumerFetch {
                            target_job_id,
                            stage0_fetched,
                            stage0_flight_fetched,
                            ..
                        } if keys.job_id == *target_job_id && keys.stage == 0 => {
                            stage0_flight_fetched.store(true, Ordering::SeqCst);
                            stage0_fetched.notify_one();
                        }
                        FaultMode::CancelPendingUpstreamOnSiblingFailure {
                            target_job_id,
                            stage0_p0_fetched,
                            stage1_p0_fetched,
                            ..
                        } if keys.job_id == *target_job_id => {
                            if keys.stage == 0 && keys.tasks.iter().any(|&(p, _)| p == 0) {
                                stage0_p0_fetched.notify_one();
                            } else if keys.stage == 1 && keys.tasks.iter().any(|&(p, _)| p == 0) {
                                stage1_p0_fetched.notify_one();
                            }
                        }
                        _ => {}
                    }
                }
                Ok(())
            }
        }

        enum FaultMode {
            /// Stage 1 runs first and sends a real inter-stage Flight `DoGet` for Stage 0;
            /// once Stage 0's pending local stream is registered, Stage 0 is admitted under
            /// `BlockingGate` and held past `task_stream_creation_timeout` before releasing.
            SlowProducerAfterConsumerFetch {
                target_job_id: JobId,
                stage0_fetched: Arc<Notify>,
                stage0_flight_fetched: Arc<AtomicBool>,
                hold_duration: Duration,
            },
            /// For `target_job_id`: attempt 0 fails in `TaskPreparation` before `CreateLocalStream`,
            /// and attempt 1 sleeps past `task_stream_creation_timeout` before running cleanly.
            FinalStageRetryAfterPrepFailure {
                target_job_id: JobId,
                attempt_1_delay: Duration,
            },
            /// Stage 1 p0 runs on its own worker, subscribes `JobOutputStream` via Flight `DoGet`,
            /// and fetches Stage 0 p0 via inter-stage Flight `DoGet`. Once both fetches are live,
            /// Stage 0 p0 is admitted under `BlockingGate`, and Stage 1 p1 fails with a real error.
            CancelPendingUpstreamOnSiblingFailure {
                target_job_id: JobId,
                stage0_p0_fetched: Arc<Notify>,
                stage1_p0_fetched: Arc<Notify>,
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

        #[tonic::async_trait]
        impl WorkerService for FaultInjectingWorkerService {
            async fn run_task_batch(
                &self,
                request: Request<RunTaskBatchRequest>,
            ) -> Result<Response<RunTaskBatchResponse>, Status> {
                let mut batch = decode_task_batch(request.into_inner())?;
                match self.mode.as_ref() {
                    FaultMode::SlowProducerAfterConsumerFetch {
                        target_job_id,
                        stage0_fetched,
                        hold_duration,
                        ..
                    } if batch.job_id == *target_job_id && batch.stage == 0 => {
                        let stage0_fetched = Arc::clone(stage0_fetched);
                        let hold_duration = *hold_duration;
                        let task_runner = self.task_runner.clone();
                        tokio::spawn(async move {
                            stage0_fetched.notified().await;
                            let Ok(gate) = BlockingGate::acquire().await else {
                                return;
                            };
                            if admit_task_batch(&task_runner, batch).await.is_ok() {
                                tokio::time::sleep(hold_duration).await;
                            }
                            let _ = gate.release().await;
                        });
                    }
                    FaultMode::FinalStageRetryAfterPrepFailure {
                        target_job_id,
                        attempt_1_delay,
                    } if batch.job_id == *target_job_id => {
                        let attempt = batch.tasks.first().map(|t| t.attempt).unwrap_or(0);
                        if attempt == 0 {
                            batch.definition.plan =
                                Arc::from(PhysicalPlanNode::default().encode_to_vec());
                            admit_task_batch(&self.task_runner, batch).await?;
                        } else {
                            let delay = *attempt_1_delay;
                            let task_runner = self.task_runner.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(delay).await;
                                let _ = admit_task_batch(&task_runner, batch).await;
                            });
                        }
                    }
                    FaultMode::CancelPendingUpstreamOnSiblingFailure {
                        target_job_id,
                        stage0_p0_fetched,
                        stage1_p0_fetched,
                        stage0_admitted,
                        gate,
                        error_message,
                    } if batch.job_id == *target_job_id => {
                        if batch.stage == 0 {
                            let stage0_p0_fetched = Arc::clone(stage0_p0_fetched);
                            let stage1_p0_fetched = Arc::clone(stage1_p0_fetched);
                            let stage0_admitted = Arc::clone(stage0_admitted);
                            let gate = Arc::clone(gate);
                            let task_runner = self.task_runner.clone();
                            tokio::spawn(async move {
                                // Wait deterministically until JobOutputStream has subscribed to
                                // Stage 1 p0 AND Stage 1 p0 has fetched Stage 0 p0 over Flight.
                                stage1_p0_fetched.notified().await;
                                stage0_p0_fetched.notified().await;
                                let Ok(acquired) = BlockingGate::acquire().await else {
                                    return;
                                };
                                {
                                    let mut slot =
                                        gate.lock().unwrap_or_else(PoisonError::into_inner);
                                    *slot = Some(acquired);
                                }
                                if admit_task_batch(&task_runner, batch).await.is_ok() {
                                    stage0_admitted.notify_one();
                                }
                            });
                        } else if batch.tasks.first().is_some_and(|t| t.partition == 0) {
                            admit_task_batch(&self.task_runner, batch).await?;
                        } else if let Some(task) = batch.tasks.first().copied() {
                            let stage0_admitted = Arc::clone(stage0_admitted);
                            let task_runner = self.task_runner.clone();
                            let error_message = error_message.clone();
                            let key = task.task_key(batch.job_id, batch.stage);
                            tokio::spawn(async move {
                                stage0_admitted.notified().await;
                                let _ = task_runner
                                    .send(TaskRunnerMessage::ReportTaskStatus {
                                        key,
                                        status: TaskStatus::Failed,
                                        message: Some(error_message.clone()),
                                        cause: Some(CommonErrorCause::Execution(error_message)),
                                    })
                                    .await;
                            });
                        }
                    }
                    _ => {
                        admit_task_batch(&self.task_runner, batch).await?;
                    }
                }
                Ok(Response::new(RunTaskBatchResponse {}))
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
            tracker: Arc<WorkerRegistrationTracker>,
        }

        #[tonic::async_trait]
        impl WorkerManager for FaultInjectingWorkerManager {
            fn launch_worker(
                &self,
                system: &mut ActorSystem,
                id: WorkerId,
                options: WorkerLaunchOptions,
            ) -> BoxFuture<'static, ExecutionResult<()>> {
                let worker_options =
                    WorkerOptions::local(id, options, self.runtime.clone(), self.session.clone());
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
                        runtime: worker_options.runtime.clone(),
                    },
                );
                let session_id = worker_options.session_id.clone();
                let local_streams = LocalStreamManager::new((&worker_options).into());
                let peers = Box::new(PeerTracker::new(PeerTrackerOptions::from(&worker_options)));
                let retry_strategy = worker_options.rpc_retry_strategy.clone();
                let compression = worker_options.shuffle_backend.flight_compression();
                let runtime = worker_options.runtime.clone();
                let worker = match inert_worker_handle(worker_options) {
                    Ok(handle) => handle,
                    Err(error) => return Box::pin(async move { Err(error) }),
                };
                let task_runner = system.spawn::<TaskRunnerActor>(TaskRunnerComponents {
                    session_id,
                    runtime: runtime.clone(),
                    extensions: TaskRunnerExtensions {
                        local_streams,
                        storage_streams: None,
                        celeborn_streams: None,
                    },
                    placement: TaskRunnerPlacement::Worker {
                        worker_id: id,
                        sequence: 42,
                        driver: driver.clone(),
                        worker,
                        peers,
                        retry_strategy,
                        context: self.session.task_ctx(),
                    },
                });
                let mode = Arc::clone(&self.mode);
                let tracker = Arc::clone(&self.tracker);
                Box::pin(async move {
                    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
                    let port = listener.local_addr()?.port();
                    let (shutdown_tx, shutdown_rx) = oneshot::channel();
                    let worker_service = WorkerServiceServer::new(FaultInjectingWorkerService {
                        task_runner: task_runner.clone(),
                        shutdown: Mutex::new(Some(shutdown_tx)),
                        mode: Arc::clone(&mode),
                    })
                    .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH_DEFAULT)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd);
                    let flight_service =
                        FlightServiceServer::new(TaskStreamFlightServer::<TaskStreamKeySet>::new(
                            Box::new(LocalTaskStreamFetcher { task_runner, mode }),
                            compression,
                            runtime,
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
                    tracker.mark_registered();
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
            let runtime = RuntimeHandle::current();
            let mut gateway =
                DriverGateway::try_new(DriverGatewayOptions::new(config, runtime.clone())).await?;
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
        fn cluster_conditional_create_obeys_driver_admission_and_shutdown() -> Result<(), TestError>
        {
            run_cluster_test(1, || async {
                let config = cluster_config(1, 1, 1, 1)?;
                let workers = Box::new(LocalWorkerManager::new(
                    RuntimeHandle::current(),
                    cluster_session(&config),
                ));
                let (_system, mut gateway, runner, session) =
                    start_cluster(&config, "conditional-create", workers).await?;

                // Block at the entrance to the catalog precondition so its lifetime is observable.
                let open = Arc::new(AtomicUsize::new(0));
                let source = Arc::new(super::Pending {
                    schema: int_schema(),
                    open: Arc::clone(&open),
                });
                let gate = Arc::new(StreamingTableExec::try_new(
                    int_schema(),
                    vec![source],
                    None,
                    vec![],
                    false,
                    None,
                )?);
                let command = CatalogCommand::CreateTableForConditionalWrite {
                    table: vec!["target".into()],
                    options: CreateTableOptions {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: None,
                        format: "iceberg".into(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        cluster_by: None,
                        mode: CreateTableMode::CreateIfNotExists,
                        properties: vec![],
                        is_external: false,
                        is_write_precondition: true,
                    },
                };
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "created",
                    DataType::Boolean,
                    false,
                )]));
                let create = Arc::new(BarrierExec::new(
                    vec![gate],
                    Arc::new(CatalogCommandExec::new(command, schema)),
                ));
                let plan = Arc::new(BarrierExec::new(vec![create], memory_plan(&[vec![1]])?));
                let mut stream = runner.execute(&session, plan.clone()).await?;
                assert_eq!(open.load(Ordering::SeqCst), 0);
                tokio::select! {
                    batch = stream.next() => {
                        return Err(format!("write ran before table creation: {batch:?}").into());
                    }
                    () = async {
                        while open.load(Ordering::SeqCst) == 0 {
                            tokio::task::yield_now().await;
                        }
                    } => {}
                }
                runner.stop().await;
                assert!(matches!(stream.next().await, Some(Err(_))));
                while open.load(Ordering::SeqCst) != 0 {
                    tokio::task::yield_now().await;
                }

                // A stopped driver must reject the plan without entering the blocked create.
                assert!(runner.execute(&session, plan).await.is_err());
                assert_eq!(open.load(Ordering::SeqCst), 0);
                gateway.stop().await;
                Ok(())
            })
        }

        #[test]
        fn cluster_pipelined_shuffle_survives_slow_producer_startup_past_creation_timeout()
        -> Result<(), TestError> {
            run_cluster_test(1, || async {
                let config = cluster_config(1, 1, 1, 4)?;
                let rt_handle = RuntimeHandle::current();
                let worker_manager =
                    Box::new(LocalWorkerManager::new(rt_handle, cluster_session(&config)));
                let (_system, mut gateway, runner, session) =
                    start_cluster(&config, "e2e-slow-producer", worker_manager).await?;

                // Warmup query ensures the worker is registered before the timed test.
                assert_eq!(
                    collect_i32_values(runner.execute(&session, memory_plan(&[vec![1]])?).await?)
                        .await?,
                    vec![1]
                );

                // Multi-stage pipelined hash shuffle delayed past `task_stream_creation_timeout` (1s).
                let schema = int_schema();
                let input = memory_plan(&[vec![10], vec![20]])?;
                let plan: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                    input,
                    Partitioning::Hash(vec![col("x", &schema)?], 2),
                )?);

                let gate = BlockingGate::acquire().await?;
                let stream = runner.execute(&session, plan).await?;
                tokio::time::sleep(Duration::from_millis(1500)).await;
                gate.release().await?;

                assert_eq!(collect_i32_values(stream).await?, vec![10, 20]);

                runner.stop().await;
                gateway.stop().await;
                Ok(())
            })
        }

        #[test]
        fn cluster_inter_stage_pipelined_fetch_survives_slow_producer_startup_past_creation_timeout()
        -> Result<(), TestError> {
            run_cluster_test(1, || async {
                let config = cluster_config(1, 1, 2, 1)?;
                let rt_handle = RuntimeHandle::current();
                let tracker = WorkerRegistrationTracker::new(2);
                let stage0_flight_fetched = Arc::new(AtomicBool::new(false));
                let mode = Arc::new(FaultMode::SlowProducerAfterConsumerFetch {
                    target_job_id: JobId::from(1),
                    stage0_fetched: Arc::new(Notify::new()),
                    stage0_flight_fetched: Arc::clone(&stage0_flight_fetched),
                    hold_duration: Duration::from_millis(1500),
                });
                let worker_manager = Box::new(FaultInjectingWorkerManager {
                    runtime: rt_handle,
                    session: cluster_session(&config),
                    mode,
                    tracker: Arc::clone(&tracker),
                });
                let (_system, mut gateway, runner, session) =
                    start_cluster(&config, "e2e-inter-stage-flight", worker_manager).await?;
                tracker.wait_ready().await;

                // `StageGroup` assigns `max(stage0_partitions, stage1_partitions)` slot-sharing
                // buckets, placing Stage 0 p0 in bucket 0 and Stage 1 p0 in bucket 1. With two
                // single-slot workers, Stage 1 p0 runs on a distinct worker from Stage 0 p0 and
                // fetches Stage 0 channel 0 over a real inter-stage Flight `DoGet` while Stage 0
                // is held in `TaskPreparation` past the 1s `task_stream_creation_timeout`.
                let schema = int_schema();
                let plan: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                    memory_plan(&[vec![10, 20]])?,
                    Partitioning::Hash(vec![col("x", &schema)?], 2),
                )?);
                let values = collect_i32_values(runner.execute(&session, plan).await?).await?;
                assert_eq!(values, vec![10, 20]);
                assert!(
                    stage0_flight_fetched.load(Ordering::SeqCst),
                    "expected Stage 1 to fetch Stage 0 over inter-stage Flight DoGet"
                );

                runner.stop().await;
                gateway.stop().await;
                Ok(())
            })
        }

        #[test]
        fn cluster_final_stage_retry_after_preparation_failure_survives_creation_timeout()
        -> Result<(), TestError> {
            run_cluster_test(2, || async {
                let config = cluster_config(1, 2, 1, 4)?;
                let rt_handle = RuntimeHandle::current();
                let tracker = WorkerRegistrationTracker::new(1);
                let mode = Arc::new(FaultMode::FinalStageRetryAfterPrepFailure {
                    target_job_id: JobId::from(1),
                    attempt_1_delay: Duration::from_millis(1500),
                });
                let worker_manager = Box::new(FaultInjectingWorkerManager {
                    runtime: rt_handle,
                    session: cluster_session(&config),
                    mode,
                    tracker: Arc::clone(&tracker),
                });
                let (_system, mut gateway, runner, session) =
                    start_cluster(&config, "e2e-final-stage-retry", worker_manager).await?;
                tracker.wait_ready().await;

                // Final-stage attempt 0 fails in `TaskPreparation` before `CreateLocalStream`,
                // and attempt 1 starts after 1.5s (> 1s `task_stream_creation_timeout`).
                // Deferred `Running` prevents premature `JobOutputStream` subscription on attempt 0.
                let values =
                    collect_i32_values(runner.execute(&session, memory_plan(&[vec![42]])?).await?)
                        .await?;
                assert_eq!(values, vec![42]);

                runner.stop().await;
                gateway.stop().await;
                Ok(())
            })
        }

        #[test]
        fn cluster_cancel_during_preparation_preserves_real_error_from_sibling_stage_task()
        -> Result<(), TestError> {
            run_cluster_test(1, || async {
                let config = cluster_config(5, 1, 3, 1)?;
                let rt_handle = RuntimeHandle::current();
                let tracker = WorkerRegistrationTracker::new(3);
                let gate = Arc::new(Mutex::new(None));
                let mode = Arc::new(FaultMode::CancelPendingUpstreamOnSiblingFailure {
                    target_job_id: JobId::from(1),
                    stage0_p0_fetched: Arc::new(Notify::new()),
                    stage1_p0_fetched: Arc::new(Notify::new()),
                    stage0_admitted: Arc::new(Notify::new()),
                    gate: Arc::clone(&gate),
                    error_message: "stage 1 partition 1 real failure".to_string(),
                });
                let worker_manager = Box::new(FaultInjectingWorkerManager {
                    runtime: rt_handle,
                    session: cluster_session(&config),
                    mode,
                    tracker: Arc::clone(&tracker),
                });
                let (_system, mut gateway, runner, session) =
                    start_cluster(&config, "e2e-cancel-preserves-error", worker_manager).await?;
                tracker.wait_ready().await;

                // Three workers with one slot each place Stage 0 p0, Stage 1 p0, and Stage 1 p1 on
                // distinct workers. Stage 1 p0 subscribes to Stage 0 p0 over Flight while Stage 0 p0
                // is held in preparation; Stage 1 p1 fails with a real error, triggering StopTask.
                let plan: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
                    memory_plan(&[vec![10]])?,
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
                Ok(())
            })
        }
    }
}
