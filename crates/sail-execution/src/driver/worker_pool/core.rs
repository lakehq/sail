// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use chrono::Utc;
use datafusion::arrow::datatypes::SchemaRef;
use fastrace::Span;
use fastrace::collector::SpanContext;
use futures::TryStreamExt;
use log::{debug, error, info, warn};
use sail_common::actor::{ActorContext, ActorTimer};
use sail_common::telemetry::SpanAttribute;
use sail_common_datafusion::error::CommonErrorCause;
use sail_python_udf::error::PyErrExtractor;
use sail_system_store::SystemEvent;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tonic::Code;

use crate::driver::worker_pool::state::WorkerState;
use crate::driver::worker_pool::{WorkerDescriptor, WorkerPool, WorkerPoolOptions};
use crate::driver::{DriverActor, DriverMessage, TaskStatus};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskKey, TaskKeyDisplay, TaskStreamKeySet, WorkerId};
use crate::rpc::ClientOptions;
use crate::stream::error::TaskStreamError;
use crate::stream::reader::TaskStreamSource;
use crate::worker::{WorkerClientSet, WorkerLocation, WorkerTaskBatch};
use crate::worker_manager::WorkerLaunchOptions;

impl WorkerPool {
    pub async fn close(&mut self, ctx: &mut ActorContext<DriverActor>) -> ExecutionResult<()> {
        let worker_ids = self.workers.keys().cloned().collect::<Vec<_>>();
        for worker_id in worker_ids {
            self.stop_worker(ctx, worker_id, Some("closing worker pool".to_string()));
        }
        // TODO: support timeout for worker manager stop
        self.worker_manager.stop().await?;
        Ok(())
    }

    pub fn start_worker(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
    ) -> ExecutionResult<WorkerId> {
        let worker_id = self.worker_id_generator.generate()?;
        info!("starting worker {worker_id}");
        let mut launch_timer = ActorTimer::default();
        launch_timer.reset(
            ctx,
            DriverMessage::ProbePendingWorker { worker_id },
            self.options.worker_launch_timeout,
        );
        let descriptor = WorkerDescriptor {
            state: WorkerState::Pending {
                _launch_timer: launch_timer,
            },
            messages: vec![],
            peers: HashSet::new(),
            known_storage_routes_version: 0,
        };
        let status = descriptor.state.status().to_string();
        self.workers.insert(worker_id, descriptor);
        self.event_reporter.report(SystemEvent::WorkerCreated {
            session_id: self.options.session_id.clone(),
            worker_id: u64::from(worker_id),
            host: None,
            port: None,
            status,
            created_at: Utc::now(),
        });
        // We create a placeholder span when starting the worker before creating the new trace.
        let span = Span::enter_with_local_parent("WorkerPool::start_worker")
            .with_property(|| (SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
        let _guard = span.set_local_parent();
        // Create a new trace when starting the worker. Otherwise, the spans for the worker
        // may be nested in a query execution trace, which makes the trace harder to understand.
        // Note: We could have linked the span to the current trace,
        // but Fastrace currently does not support span links yet.
        let span = Span::root("WorkerPool::start_worker", SpanContext::random())
            .with_property(|| (SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
        let _guard = span.set_local_parent();
        let options = WorkerLaunchOptions {
            enable_tls: self.options.enable_tls,
            session_id: self.options.session_id.clone(),
            driver_id: self.options.driver_id,
            driver_external_host: self.options.driver_external_host.to_string(),
            driver_external_port: if self.options.driver_external_port > 0 {
                self.options.driver_external_port
            } else {
                self.options.driver_server_port
            },
            worker_heartbeat_interval: self.options.worker_heartbeat_interval,
            task_stream_buffer: self.options.task_stream_buffer,
            task_stream_memory_limit: self.options.task_stream_memory_limit,
            shuffle_write_buffer_size: self.options.shuffle_write_buffer_size,
            task_stream_stall_timeout: self.options.task_stream_stall_timeout,
            task_stream_creation_timeout: self.options.task_stream_creation_timeout,
            rpc_retry_strategy: self.options.rpc_retry_strategy.clone(),
            shuffle_backend: self.options.shuffle_backend.clone(),
        };
        let task = self
            .worker_manager
            .launch_worker(ctx.children_mut(), worker_id, options);
        let driver = ctx.handle().clone();
        ctx.spawn(async move {
            if let Err(e) = task.await {
                error!("failed to start worker {worker_id}: {e}");
                let _ = driver
                    .send(DriverMessage::WorkerFailedToStart {
                        worker_id,
                        message: e.to_string(),
                    })
                    .await;
            }
        });
        Ok(worker_id)
    }

    pub fn register_worker(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        host: String,
        port: u16,
    ) -> ExecutionResult<()> {
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            return Err(ExecutionError::InvalidArgument(format!(
                "worker {worker_id} not found"
            )));
        };
        match worker.state {
            WorkerState::Pending { .. } => {
                worker.state = WorkerState::Running {
                    host: host.clone(),
                    port,
                    updated_at: Instant::now(),
                    heartbeat_at: Instant::now(),
                    idle_timer: Default::default(),
                    heartbeat_timer: Default::default(),
                    lifetime: tokio::sync::watch::channel(()).0,
                    client: None,
                };
                Self::schedule_lost_worker_probe(ctx, worker_id, worker, &self.options);
                Self::schedule_idle_worker_probe(ctx, worker_id, worker, &self.options);
                event_reporter.report(SystemEvent::WorkerUpdated {
                    session_id,
                    worker_id: u64::from(worker_id),
                    host: Some(host),
                    port: Some(port),
                    status: worker.state.status().to_string(),
                    updated_at: Utc::now(),
                });
                Ok(())
            }
            WorkerState::Running { .. } => Err(ExecutionError::InternalError(format!(
                "worker {worker_id} is already running"
            ))),
            WorkerState::Completed => Err(ExecutionError::InternalError(format!(
                "worker {worker_id} has completed"
            ))),
            WorkerState::Failed => Err(ExecutionError::InternalError(format!(
                "worker {worker_id} has failed"
            ))),
        }
    }

    pub fn stop_worker(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        reason: Option<String>,
    ) {
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return;
        };
        match worker.state {
            WorkerState::Pending { .. } => {
                warn!("trying to stop pending worker {worker_id}");
                worker.state = WorkerState::Completed;
                worker.messages.extend(reason);
                event_reporter.report(SystemEvent::WorkerUpdated {
                    session_id,
                    worker_id: u64::from(worker_id),
                    host: None,
                    port: None,
                    status: worker.state.status().to_string(),
                    updated_at: Utc::now(),
                });
            }
            WorkerState::Running { .. } => {
                info!("stopping worker {worker_id}");
                let client = match Self::get_client_set(worker_id, worker, &self.options) {
                    Ok(x) => x.core,
                    Err(e) => {
                        error!("failed to stop worker {worker_id}: {e}");
                        worker.state = WorkerState::Failed;
                        event_reporter.report(SystemEvent::WorkerUpdated {
                            session_id,
                            worker_id: u64::from(worker_id),
                            host: None,
                            port: None,
                            status: worker.state.status().to_string(),
                            updated_at: Utc::now(),
                        });
                        return;
                    }
                };
                ctx.spawn(async move {
                    if let Err(e) = client.stop_worker().await {
                        Self::log_worker_control_error("stop worker", worker_id, &e);
                    }
                });
                worker.state = WorkerState::Completed;
                worker.messages.extend(reason);
                event_reporter.report(SystemEvent::WorkerUpdated {
                    session_id,
                    worker_id: u64::from(worker_id),
                    host: None,
                    port: None,
                    status: worker.state.status().to_string(),
                    updated_at: Utc::now(),
                });
            }
            WorkerState::Completed | WorkerState::Failed => {}
        }
    }

    fn list_running_workers(&self) -> Vec<WorkerLocation> {
        self.workers
            .iter()
            .filter_map(|(&worker_id, worker)| {
                if let WorkerState::Running { host, port, .. } = &worker.state {
                    Some(WorkerLocation {
                        worker_id,
                        host: host.clone(),
                        port: *port,
                    })
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn update_worker_heartbeat(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
    ) {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return;
        };
        if let WorkerState::Running { heartbeat_at, .. } = &mut worker.state {
            *heartbeat_at = Instant::now();
            Self::schedule_lost_worker_probe(ctx, worker_id, worker, &self.options);
        }
    }

    pub fn update_worker_known_peers(
        &mut self,
        worker_id: WorkerId,
        peer_worker_ids: Vec<WorkerId>,
    ) {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return;
        };
        worker.peers.extend(peer_worker_ids);
    }

    pub fn needs_storage_routes(&self, worker_id: WorkerId, version: u64) -> bool {
        version > 0
            && self
                .workers
                .get(&worker_id)
                .is_some_and(|worker| worker.known_storage_routes_version < version)
    }

    pub fn update_worker_known_storage_routes(&mut self, worker_id: WorkerId, version: u64) {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return;
        };
        worker.known_storage_routes_version = worker.known_storage_routes_version.max(version);
    }

    pub fn fail_worker_if_pending(&mut self, worker_id: WorkerId, message: String) -> bool {
        let event_reporter = self.event_reporter.clone();
        let session_id = self.options.session_id.clone();
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return false;
        };
        if matches!(&worker.state, WorkerState::Pending { .. }) {
            warn!("worker {worker_id} failed to start: {message}");
            worker.state = WorkerState::Failed;
            worker.messages.push(message);
            event_reporter.report(SystemEvent::WorkerUpdated {
                session_id,
                worker_id: u64::from(worker_id),
                host: None,
                port: None,
                status: worker.state.status().to_string(),
                updated_at: Utc::now(),
            });
            true
        } else {
            false
        }
    }

    pub fn mark_worker_idle(&mut self, ctx: &mut ActorContext<DriverActor>, worker_id: WorkerId) {
        if let Some(worker) = self.workers.get_mut(&worker_id)
            && let WorkerState::Running { updated_at, .. } = &mut worker.state
        {
            *updated_at = Instant::now();
            Self::schedule_idle_worker_probe(ctx, worker_id, worker, &self.options);
        }
    }

    pub fn get_worker_last_update(&mut self, worker_id: WorkerId) -> Option<Instant> {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return None;
        };
        match &worker.state {
            WorkerState::Running { updated_at, .. } => Some(*updated_at),
            _ => None,
        }
    }

    pub fn get_worker_last_heartbeat(&mut self, worker_id: WorkerId) -> Option<Instant> {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return None;
        };
        match &worker.state {
            WorkerState::Running { heartbeat_at, .. } => Some(*heartbeat_at),
            _ => None,
        }
    }

    /// Dispatches tasks from one stage and region to a worker as one request.
    pub fn run_task_batch(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        batch: WorkerTaskBatch,
    ) {
        let running_workers = self.list_running_workers();
        let prepare = || -> ExecutionResult<_> {
            let worker = self.workers.get_mut(&worker_id).ok_or_else(|| {
                ExecutionError::InvalidArgument(format!("worker {worker_id} not found"))
            })?;
            Self::track_worker_activity(ctx, worker_id, worker, &self.options)?;
            let client = Self::get_client_set(worker_id, worker, &self.options)?.core;
            let peers = running_workers
                .into_iter()
                .filter(|x| !worker.peers.contains(&x.worker_id))
                .collect();
            Ok((client, peers))
        };
        let (client, peers) = match prepare() {
            Ok(value) => value,
            Err(error) => {
                for task in batch.tasks {
                    ctx.send(DriverMessage::UpdateTask {
                        key: task.task_key(batch.job_id, batch.stage),
                        status: TaskStatus::Failed,
                        message: Some(format!("failed to dispatch task batch: {error}")),
                        cause: Some(CommonErrorCause::new::<PyErrExtractor>(&error)),
                        sequence: None,
                    });
                }
                return;
            }
        };
        let handle = ctx.handle().clone();
        let job_id = batch.job_id;
        let stage = batch.stage;
        let tasks = batch.tasks.clone();
        let sent_routes_version = batch.storage_routes.as_ref().map(|routes| routes.version);
        ctx.spawn(async move {
            match client.run_task_batch(batch, peers).await {
                Ok(()) => {
                    if let Some(version) = sent_routes_version {
                        let _ = handle
                            .send(DriverMessage::WorkerKnownStorageRoutes { worker_id, version })
                            .await;
                    }
                }
                Err(error) => {
                    for task in tasks {
                        let _ = handle
                            .send(DriverMessage::UpdateTask {
                                key: task.task_key(job_id, stage),
                                status: TaskStatus::Failed,
                                message: Some(format!("failed to run task batch: {error}")),
                                cause: Some(CommonErrorCause::new::<PyErrExtractor>(&error)),
                                sequence: None,
                            })
                            .await;
                    }
                }
            }
        });
    }

    pub fn stop_task(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        key: &TaskKey,
    ) {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return;
        };
        let operation = format!("stop task {}", TaskKeyDisplay(key));
        if let Err(e) = Self::track_worker_activity(ctx, worker_id, worker, &self.options) {
            debug!("{operation}: worker {worker_id} was already inactive: {e}");
            return;
        }
        let client = match Self::get_client_set(worker_id, worker, &self.options) {
            Ok(x) => x.core,
            Err(e) => {
                Self::log_worker_control_error(&operation, worker_id, &e);
                return;
            }
        };
        let key = key.clone();
        ctx.spawn(async move {
            if let Err(e) = client.stop_task(key.clone()).await {
                Self::log_worker_control_error(&operation, worker_id, &e);
            }
        });
    }

    pub fn fetch_task_streams(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        keys: TaskStreamKeySet,
        schema: SchemaRef,
    ) -> ExecutionResult<TaskStreamSource> {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            return Err(ExecutionError::InvalidArgument(format!(
                "worker {worker_id} not found"
            )));
        };
        Self::track_worker_activity(ctx, worker_id, worker, &self.options)?;
        let client = match Self::get_client_set(worker_id, worker, &self.options) {
            Ok(x) => x.flight,
            Err(e) => {
                return Err(ExecutionError::InternalError(format!(
                    "failed to get client for worker {worker_id}: {e}"
                )));
            }
        };
        if keys.release {
            // A reader that releases the streams does not read the source that it
            // gets, so the request is sent here and not when the source is read.
            ctx.spawn(async move {
                let _ = client.fetch_task_streams(keys, schema).await;
            });
            return Ok(Box::pin(futures::stream::empty()));
        }
        let stream = futures::stream::once(async move {
            client
                .fetch_task_streams(keys, schema)
                .await
                .map_err(TaskStreamError::from)
        })
        .try_flatten();
        Ok(Box::pin(stream))
    }

    pub fn clean_up_job(
        &mut self,
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        job_id: JobId,
        stage: Option<usize>,
    ) -> Option<oneshot::Receiver<()>> {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return None;
        };
        if !matches!(worker.state, WorkerState::Running { .. }) {
            debug!("clean up job: worker {worker_id} was already inactive");
            return None;
        }
        Self::clean_up_job_for_worker(ctx, job_id, stage, worker_id, worker, &self.options)
    }

    fn get_client_set(
        worker_id: WorkerId,
        worker: &mut WorkerDescriptor,
        options: &WorkerPoolOptions,
    ) -> ExecutionResult<WorkerClientSet> {
        match &mut worker.state {
            WorkerState::Running {
                host, port, client, ..
            } => {
                let client = client.get_or_insert_with(|| {
                    let options = ClientOptions {
                        enable_tls: options.enable_tls,
                        host: host.clone(),
                        port: *port,
                        flight_connection_count: options.shuffle_backend.flight_connection_count(),
                        flight_initial_stream_window_size: options
                            .shuffle_backend
                            .flight_initial_stream_window_size(),
                        flight_initial_connection_window_size: options
                            .shuffle_backend
                            .flight_initial_connection_window_size(),
                        runtime: options.runtime.clone(),
                    };
                    WorkerClientSet::new(options)
                });
                Ok(client.clone())
            }
            _ => Err(ExecutionError::InternalError(format!(
                "cannot get client for inactive worker: {worker_id}"
            ))),
        }
    }

    fn clean_up_job_for_worker(
        ctx: &mut ActorContext<DriverActor>,
        job_id: JobId,
        stage: Option<usize>,
        worker_id: WorkerId,
        worker: &mut WorkerDescriptor,
        options: &WorkerPoolOptions,
    ) -> Option<oneshot::Receiver<()>> {
        let client = match Self::get_client_set(worker_id, worker, options) {
            Ok(x) => x.core,
            Err(e) => {
                Self::log_worker_control_error("clean up job", worker_id, &e);
                return None;
            }
        };
        let WorkerState::Running { lifetime, .. } = &worker.state else {
            return None;
        };
        let mut stopped = lifetime.subscribe();
        let (tx, rx) = oneshot::channel();
        ctx.spawn(async move {
            tokio::select! {
                _ = stopped.changed() => {}
                result = client.clean_up_job(job_id, stage) => match result {
                    Ok(()) => { let _ = tx.send(()); }
                    Err(e) => Self::log_worker_control_error("clean up job", worker_id, &e),
                }
            }
        });
        Some(rx)
    }

    fn log_worker_control_error(operation: &str, worker_id: WorkerId, error: &ExecutionError) {
        if Self::is_worker_unavailable(error) {
            debug!("{operation}: worker {worker_id} was already unavailable: {error}");
        } else {
            error!("{operation}: failed in worker {worker_id}: {error}");
        }
    }

    fn is_worker_unavailable(error: &ExecutionError) -> bool {
        match error {
            ExecutionError::TonicTransportError(_) => true,
            ExecutionError::TonicStatusError(status) => status.code() == Code::Unavailable,
            _ => false,
        }
    }

    fn schedule_idle_worker_probe(
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        worker: &mut WorkerDescriptor,
        options: &WorkerPoolOptions,
    ) {
        let WorkerState::Running {
            updated_at,
            idle_timer,
            ..
        } = &mut worker.state
        else {
            warn!("worker {worker_id} is not running");
            return;
        };
        idle_timer.reset(
            ctx,
            DriverMessage::ProbeIdleWorker {
                worker_id,
                instant: *updated_at,
            },
            options.worker_max_idle_time,
        );
    }

    fn schedule_lost_worker_probe(
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        worker: &mut WorkerDescriptor,
        options: &WorkerPoolOptions,
    ) {
        let WorkerState::Running {
            heartbeat_at,
            heartbeat_timer,
            ..
        } = &mut worker.state
        else {
            warn!("worker {worker_id} is not running");
            return;
        };
        heartbeat_timer.reset(
            ctx,
            DriverMessage::ProbeLostWorker {
                worker_id,
                instant: *heartbeat_at,
            },
            options.worker_heartbeat_timeout,
        );
    }

    fn track_worker_activity(
        ctx: &mut ActorContext<DriverActor>,
        worker_id: WorkerId,
        worker: &mut WorkerDescriptor,
        options: &WorkerPoolOptions,
    ) -> ExecutionResult<()> {
        let WorkerState::Running { updated_at, .. } = &mut worker.state else {
            return Err(ExecutionError::InternalError(format!(
                "worker {worker_id} is not running"
            )));
        };
        *updated_at = Instant::now();
        Self::schedule_idle_worker_probe(ctx, worker_id, worker, options);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::driver::DriverOptions;
    use crate::driver::job_scheduler::event_reporter;
    use crate::id::DriverId;
    use crate::test_utils::test_config_and_runtime;
    use crate::worker_manager::LocalWorkerManager;

    #[tokio::test]
    async fn worker_pool_deduplicates_storage_routes_by_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let (config, runtime) = test_config_and_runtime()?;
        let reporter = event_reporter(&config)?;
        let driver_options = DriverOptions::try_new(
            &config,
            runtime.clone(),
            "worker-pool-routes-dedup".to_string(),
            DriverId::from(1),
            0,
        )?;
        let mut pool = WorkerPool::new(
            Box::new(LocalWorkerManager::new(runtime, SessionContext::new())),
            WorkerPoolOptions::from(&driver_options),
            reporter,
        );
        let worker_id = WorkerId::from(1);
        pool.workers.insert(
            worker_id,
            WorkerDescriptor {
                state: WorkerState::Pending {
                    _launch_timer: ActorTimer::default(),
                },
                messages: vec![],
                peers: HashSet::new(),
                known_storage_routes_version: 0,
            },
        );

        assert!(!pool.needs_storage_routes(worker_id, 0));
        assert!(pool.needs_storage_routes(worker_id, 1));
        assert!(!pool.needs_storage_routes(WorkerId::from(99), 1));

        pool.update_worker_known_storage_routes(worker_id, 1);
        assert!(!pool.needs_storage_routes(worker_id, 1));
        assert!(pool.needs_storage_routes(worker_id, 2));

        // Out-of-order acknowledgements must not regress the known version.
        pool.update_worker_known_storage_routes(worker_id, 3);
        pool.update_worker_known_storage_routes(worker_id, 2);
        assert!(!pool.needs_storage_routes(worker_id, 3));
        assert!(pool.needs_storage_routes(worker_id, 4));
        Ok(())
    }
}
