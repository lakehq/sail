// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::actor::ActorSystem;
use sail_common::config::{AppConfig, ExecutionMode};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::session::job::JobRunner;
use sail_execution::DriverId;
use sail_execution::driver::{DriverComponents, DriverHandle, DriverOptions};
use sail_execution::job_runner::{ClusterJobRunner, LocalJobRunner};
use sail_execution::worker_manager::{
    KubernetesWorkerManager, KubernetesWorkerManagerOptions, LocalWorkerManager,
};
use sail_telemetry::events::SystemEventReporter;

use crate::error::{SessionError, SessionResult};
use crate::runtime::{RuntimeEnvFactory, SessionRuntime};
use crate::session_factory::WorkerSessionFactory;

pub struct SessionJobRunner {
    runner: Box<dyn JobRunner>,
    driver: Option<DriverHandle>,
}

impl SessionJobRunner {
    fn local(runner: LocalJobRunner) -> Self {
        Self {
            runner: Box::new(runner),
            driver: None,
        }
    }

    fn cluster(runner: ClusterJobRunner) -> Self {
        let driver = runner.driver();
        Self {
            runner: Box::new(runner),
            driver: Some(driver),
        }
    }

    pub(crate) fn into_parts(self) -> (Box<dyn JobRunner>, Option<DriverHandle>) {
        (self.runner, self.driver)
    }
}

pub struct SessionJobRunnerInfo {
    pub session_id: String,
    pub driver_id: DriverId,
    pub driver_server_port: Option<u16>,
    pub event_reporter: SystemEventReporter,
}

pub trait SessionJobRunnerFactory: Send {
    fn create(
        &mut self,
        system: &mut ActorSystem,
        info: SessionJobRunnerInfo,
    ) -> SessionResult<SessionJobRunner>;
}

pub struct ServerSessionJobRunnerFactory {
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
}

impl ServerSessionJobRunnerFactory {
    pub fn new(config: Arc<AppConfig>, runtime: RuntimeHandle) -> Self {
        Self { config, runtime }
    }

    fn create_cluster_runner(
        &self,
        system: &mut ActorSystem,
        info: SessionJobRunnerInfo,
        worker_manager: Box<dyn sail_execution::worker_manager::WorkerManager>,
    ) -> SessionResult<SessionJobRunner> {
        let Some(port) = info.driver_server_port else {
            return Err(SessionError::internal("driver gateway is not available"));
        };
        let options = DriverOptions::try_new(
            &self.config,
            self.runtime.clone(),
            info.session_id,
            info.driver_id,
            port,
        )?;
        let components = DriverComponents {
            worker_manager,
            event_reporter: info.event_reporter,
        };
        Ok(SessionJobRunner::cluster(ClusterJobRunner::new(
            system, options, components,
        )))
    }
}

impl SessionJobRunnerFactory for ServerSessionJobRunnerFactory {
    fn create(
        &mut self,
        system: &mut ActorSystem,
        info: SessionJobRunnerInfo,
    ) -> SessionResult<SessionJobRunner> {
        match self.config.mode {
            ExecutionMode::Local => Ok(SessionJobRunner::local(LocalJobRunner::new(
                info.session_id,
            ))),
            ExecutionMode::LocalCluster => {
                let SessionRuntime {
                    runtime_env: base_runtime,
                    file_listing_cache,
                    file_metadata_single_flight,
                    file_range_cache,
                    iceberg_metadata_cache,
                    ..
                } = RuntimeEnvFactory::new(self.config.clone(), self.runtime.clone()).create(Ok)?;
                let config = self.config.clone();
                let runtime = self.runtime.clone();
                self.create_cluster_runner(
                    system,
                    info,
                    Box::new(LocalWorkerManager::with_session_factory(
                        self.runtime.clone(),
                        move || {
                            WorkerSessionFactory::create_with_base_runtime(
                                &config,
                                &runtime,
                                &base_runtime,
                                file_listing_cache.clone(),
                                Arc::clone(&file_metadata_single_flight),
                                file_range_cache.clone(),
                                iceberg_metadata_cache.clone(),
                            )
                            .map_err(Into::into)
                        },
                    )),
                )
            }
            ExecutionMode::KubernetesCluster => {
                let options = KubernetesWorkerManagerOptions {
                    image: self.config.kubernetes.image.clone(),
                    image_pull_policy: self.config.kubernetes.image_pull_policy.clone(),
                    namespace: self.config.kubernetes.namespace.clone(),
                    driver_pod_name: self.config.kubernetes.driver_pod_name.clone(),
                    worker_pod_name_prefix: self.config.kubernetes.worker_pod_name_prefix.clone(),
                    worker_service_account_name: self
                        .config
                        .kubernetes
                        .worker_service_account_name
                        .clone(),
                    worker_pod_template: self.config.kubernetes.worker_pod_template.clone(),
                };
                self.create_cluster_runner(
                    system,
                    info,
                    Box::new(KubernetesWorkerManager::new(options)),
                )
            }
        }
    }
}
