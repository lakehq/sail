// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, OnceLock};

use log::{error, info};
use sail_celeborn::lifecycle::{
    LifecycleManager, LifecycleManagerActor, LifecycleManagerOptions, LocalLifecycleManager,
};
use sail_celeborn::master::MasterClientOptions;
use sail_celeborn::shuffle::{ShuffleClient, ShuffleClientActor, ShuffleClientOptions};
use sail_common::actor::{Actor, ActorAction, ActorContext};
use sail_object_store::VendedObjectStores;

use crate::driver::job_scheduler::{JobScheduler, JobSchedulerOptions};
use crate::driver::task_assigner::{TaskAssigner, TaskAssignerOptions};
use crate::driver::worker_pool::{WorkerPool, WorkerPoolOptions};
use crate::driver::worker_scaler::{WorkerScaler, WorkerScalerOptions};
use crate::driver::{DriverActor, DriverComponents, DriverMessage, DriverOptions};
use crate::shuffle::{ShuffleBackendKind, celeborn_application_id};
use crate::stream::celeborn::CelebornStreamManager;
use crate::stream::local::LocalStreamManager;
use crate::stream::storage::StorageStreamManager;
use crate::task_runner::{
    TaskRunnerActor, TaskRunnerComponents, TaskRunnerExtensions, TaskRunnerMessage,
    TaskRunnerPlacement,
};

impl Actor for DriverActor {
    type Message = DriverMessage;
    type Options = (
        DriverOptions,
        DriverComponents,
        Arc<OnceLock<Arc<VendedObjectStores>>>,
    );

    fn name() -> &'static str {
        "DriverActor"
    }

    fn new(options: Self::Options) -> Self {
        let (options, components, vended_object_stores) = options;
        let DriverComponents {
            worker_manager,
            event_reporter,
        } = components;
        let worker_pool = WorkerPool::new(
            worker_manager,
            WorkerPoolOptions::from(&options),
            event_reporter.clone(),
        );
        let job_scheduler = JobScheduler::new(JobSchedulerOptions::from(&options), event_reporter);
        let task_assigner = TaskAssigner::new(TaskAssignerOptions::from(&options));
        let worker_scaler = WorkerScaler::new(WorkerScalerOptions::from(&options));
        Self {
            options,
            worker_pool,
            job_scheduler,
            task_assigner,
            worker_scaler,
            task_runner: None,
            extensions: Default::default(),
            vended_object_stores,
            activated: false,
            shutdown_notifier: None,
        }
    }

    async fn start(&mut self, ctx: &mut ActorContext<Self>) {
        let driver = ctx.handle().clone();
        let local_streams = LocalStreamManager::new((&self.options).into());
        let storage_streams = match &self.options.shuffle_backend {
            ShuffleBackendKind::Storage {
                path,
                max_file_size,
                compression,
            } => Some(StorageStreamManager::new(
                path.clone(),
                self.options.session_id.clone(),
                *max_file_size,
                *compression,
            )),
            ShuffleBackendKind::Flight { .. } | ShuffleBackendKind::Celeborn { .. } => None,
        };
        let celeborn_streams = match &self.options.shuffle_backend {
            ShuffleBackendKind::Celeborn {
                master_endpoints,
                compression,
                heartbeat_interval_secs,
                partition_split_threshold,
                partition_split_mode,
                ..
            } => {
                let application_id = celeborn_application_id(&self.options.session_id);
                let options = LifecycleManagerOptions::new(
                    application_id.clone(),
                    MasterClientOptions::new(master_endpoints.clone()),
                );
                let options = match self.options.shuffle_backend.celeborn_endpoint_resolver() {
                    Some(endpoint_resolver) => options.with_endpoint_resolver(endpoint_resolver),
                    None => options,
                };
                let options =
                    options.with_partition_split(*partition_split_threshold, *partition_split_mode);
                let options = options.with_heartbeat_interval(std::time::Duration::from_secs(
                    *heartbeat_interval_secs,
                ));
                let handle = ctx.children_mut().spawn::<LifecycleManagerActor>(options);
                let lifecycle_manager = LocalLifecycleManager::new(handle);
                self.extensions.lifecycle_manager = Some(lifecycle_manager.clone());
                let client = ShuffleClient::new(ctx.children_mut().spawn::<ShuffleClientActor>(
                    ShuffleClientOptions::new(
                        application_id,
                        Arc::new(lifecycle_manager),
                        self.options.shuffle_backend.celeborn_endpoint_resolver(),
                        *compression,
                    ),
                ));
                let streams = CelebornStreamManager::new(client);
                Some(streams)
            }
            ShuffleBackendKind::Flight { .. } | ShuffleBackendKind::Storage { .. } => None,
        };
        self.task_runner = Some(ctx.children_mut().spawn::<TaskRunnerActor>(
            TaskRunnerComponents {
                runtime: self.options.runtime.clone(),
                session_id: self.options.session_id.clone(),
                extensions: TaskRunnerExtensions {
                    local_streams,
                    storage_streams,
                    celeborn_streams,
                },
                placement: TaskRunnerPlacement::Driver { driver },
            },
        ));
    }

    async fn receive(
        &mut self,
        ctx: &mut ActorContext<Self>,
        message: DriverMessage,
    ) -> ActorAction {
        match message {
            DriverMessage::Activate { result } => self.handle_activate(ctx, result),
            DriverMessage::RegisterWorker {
                worker_id,
                host,
                port,
                result,
            } => self.handle_register_worker(ctx, worker_id, host, port, result),
            DriverMessage::WorkerHeartbeat { worker_id } => {
                self.handle_worker_heartbeat(ctx, worker_id)
            }
            DriverMessage::WorkerKnownPeers {
                worker_id,
                peer_worker_ids,
            } => self.handle_worker_known_peers(ctx, worker_id, peer_worker_ids),
            DriverMessage::WorkerKnownStorageRoutes { worker_id, version } => {
                self.handle_worker_known_storage_routes(ctx, worker_id, version)
            }
            DriverMessage::ProbePendingWorker { worker_id } => {
                self.handle_probe_pending_worker(ctx, worker_id)
            }
            DriverMessage::WorkerFailedToStart { worker_id, message } => {
                self.handle_worker_failed_to_start(ctx, worker_id, message)
            }
            DriverMessage::RetryWorkerDemand { request } => {
                self.handle_retry_worker_demand(ctx, request)
            }
            DriverMessage::ProbeIdleWorker { worker_id, instant } => {
                self.handle_probe_idle_worker(ctx, worker_id, instant)
            }
            DriverMessage::ProbeLostWorker { worker_id, instant } => {
                self.handle_probe_lost_worker(ctx, worker_id, instant)
            }
            DriverMessage::ExecuteJob {
                plan,
                context,
                access_cleanups,
                result,
            } => self.handle_execute_job(ctx, plan, context, access_cleanups, result),
            DriverMessage::CleanUpJob { job_id, outcome } => {
                self.handle_clean_up_job(ctx, job_id, outcome)
            }
            DriverMessage::FinishWorkerWrites {
                job_id,
                worker_id,
                drained,
            } => self.handle_finish_worker_writes(ctx, job_id, worker_id, drained),
            DriverMessage::ExpireWorkerWrites { job_id, worker_id } => {
                self.handle_expire_worker_writes(job_id, worker_id)
            }
            DriverMessage::UpdateTask {
                key,
                status,
                message,
                cause,
                sequence,
            } => self.handle_update_task(
                ctx,
                crate::driver::actor::handler::TaskStatusUpdate {
                    key,
                    status,
                    message,
                    cause,
                    sequence,
                },
            ),
            DriverMessage::ProbePendingTask { key } => self.handle_probe_pending_task(ctx, key),
            DriverMessage::RangeSplitPointsRead {
                job_id,
                shuffle,
                partitions,
            } => self.handle_range_split_points_read(ctx, job_id, shuffle, partitions),
            DriverMessage::FetchDriverStream { key, result } => {
                self.handle_fetch_driver_stream(ctx, key, result)
            }
            DriverMessage::FetchWorkerStreams {
                worker_id,
                keys,
                schema,
                result,
            } => self.handle_fetch_worker_streams(ctx, worker_id, keys, schema, result),
            DriverMessage::CelebornGetLifecycleManager { result } => {
                self.handle_celeborn_get_lifecycle_manager(result)
            }
            DriverMessage::Shutdown { result } => self.handle_shutdown(ctx, result),
            #[cfg(test)]
            DriverMessage::Inspect { callback } => {
                callback(self, ctx);
                ActorAction::Continue
            }
        }
    }

    async fn stop(mut self, ctx: &mut ActorContext<Self>) {
        self.job_scheduler.stop();
        if let Some(task_runner) = self.task_runner.take() {
            let _ = task_runner.send(TaskRunnerMessage::Shutdown).await;
        }
        if let Err(e) = self.worker_pool.close(ctx).await {
            error!("encountered error while stopping workers: {e}");
        }
        if let Some(lifecycle_manager) = self.extensions.lifecycle_manager.take() {
            let _ = lifecycle_manager.stop().await;
        }
        ctx.children_mut().join().await;
        if let Some(result) = self.shutdown_notifier.take() {
            let _ = result.send(());
        }
        info!("driver {} has stopped", self.options.driver_id);
    }
}
