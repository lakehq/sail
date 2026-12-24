// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use datafusion::prelude::SessionContext;
use sail_common::config::AppConfig;
use sail_common::runtime::RuntimeHandle;
use sail_common::utils::retry::RetryStrategy;
use tokio_util::sync::CancellationToken;

use crate::id::{DriverId, WorkerId};
use crate::shuffle::ShuffleBackendKind;
use crate::task_runner::PreparedHashBuildCacheOptions;
use crate::worker_manager::WorkerLaunchOptions;

#[readonly::make]
pub struct WorkerOptions {
    pub enable_tls: bool,
    pub session_id: String,
    pub driver_id: DriverId,
    pub driver_host: String,
    pub driver_port: u16,
    pub worker_id: WorkerId,
    pub worker_listen_host: String,
    pub worker_listen_port: u16,
    pub worker_external_host: String,
    pub worker_external_port: u16,
    pub worker_heartbeat_interval: Duration,
    pub shuffle_write_buffer_size: usize,
    pub task_stream_stall_timeout: Duration,
    pub task_stream_memory_limit: usize,
    pub prepared_hash_build_cache: PreparedHashBuildCacheOptions,
    pub task_stream_creation_timeout: Duration,
    pub rpc_retry_strategy: RetryStrategy,
    pub shuffle_backend: ShuffleBackendKind,
    pub runtime: RuntimeHandle,
    pub session: SessionContext,
    pub manager_shutdown: Option<CancellationToken>,
}

impl WorkerOptions {
    pub fn new(config: &AppConfig, runtime: RuntimeHandle, session: SessionContext) -> Self {
        Self {
            enable_tls: config.cluster.enable_tls,
            session_id: config.cluster.session_id.clone(),
            driver_id: config.cluster.driver_id.into(),
            driver_host: config.cluster.driver_external_host.clone(),
            driver_port: if config.cluster.driver_external_port > 0 {
                config.cluster.driver_external_port
            } else {
                config.cluster.driver_listen_port
            },
            worker_id: config.cluster.worker_id.into(),
            worker_listen_host: config.cluster.worker_listen_host.clone(),
            worker_listen_port: config.cluster.worker_listen_port,
            worker_external_host: config.cluster.worker_external_host.clone(),
            worker_external_port: config.cluster.worker_external_port,
            worker_heartbeat_interval: Duration::from_secs(
                config.cluster.worker_heartbeat_interval_secs,
            ),
            shuffle_write_buffer_size: config.cluster.shuffle_write_buffer_size,
            task_stream_stall_timeout: Duration::from_secs(
                config.cluster.task_stream_stall_timeout_secs,
            ),
            task_stream_memory_limit: config.cluster.task_stream_memory_limit,
            prepared_hash_build_cache: PreparedHashBuildCacheOptions::from(&config.cluster),
            task_stream_creation_timeout: Duration::from_secs(
                config.cluster.task_stream_creation_timeout_secs,
            ),
            rpc_retry_strategy: (&config.cluster.rpc_retry_strategy).into(),
            shuffle_backend: (&config.cluster.shuffle_backend).into(),
            runtime,
            session,
            manager_shutdown: None,
        }
    }

    pub fn local(
        id: WorkerId,
        options: WorkerLaunchOptions,
        runtime: RuntimeHandle,
        session: SessionContext,
    ) -> Self {
        WorkerOptions {
            enable_tls: options.enable_tls,
            session_id: options.session_id,
            driver_id: options.driver_id,
            driver_host: options.driver_external_host,
            driver_port: options.driver_external_port,
            worker_id: id,
            worker_listen_host: "127.0.0.1".to_string(),
            worker_listen_port: 0,
            worker_external_host: "127.0.0.1".to_string(),
            worker_external_port: 0,
            worker_heartbeat_interval: options.worker_heartbeat_interval,
            shuffle_write_buffer_size: options.shuffle_write_buffer_size,
            task_stream_stall_timeout: options.task_stream_stall_timeout,
            task_stream_memory_limit: options.task_stream_memory_limit,
            prepared_hash_build_cache: options.prepared_hash_build_cache,
            task_stream_creation_timeout: options.task_stream_creation_timeout,
            rpc_retry_strategy: options.rpc_retry_strategy,
            shuffle_backend: options.shuffle_backend,
            runtime: runtime.clone(),
            session,
            manager_shutdown: None,
        }
    }

    pub fn with_manager_shutdown(mut self, token: CancellationToken) -> Self {
        self.manager_shutdown = Some(token);
        self
    }
}
