// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use sail_common::actor::ActorHandle;
use sail_common::runtime::RuntimeHandle;
use sail_common::utils::retry::RetryStrategy;

use crate::driver::{DriverActor, DriverClientSet};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::WorkerId;
use crate::stream::celeborn::CelebornStreamManager;
use crate::stream::local::LocalStreamManager;
use crate::stream::storage::StorageStreamManager;
use crate::task_runner::PreparedHashBuildCacheOptions;
use crate::worker::WorkerActor;
use crate::worker::peer_tracker::PeerTracker;

pub struct TaskRunnerExtensions {
    pub local_streams: LocalStreamManager,
    pub storage_streams: Option<StorageStreamManager>,
    pub celeborn_streams: Option<CelebornStreamManager>,
}

impl TaskRunnerExtensions {
    pub fn storage_streams(&self) -> ExecutionResult<&StorageStreamManager> {
        self.storage_streams.as_ref().ok_or_else(|| {
            ExecutionError::InternalError(
                "storage stream requested without a storage shuffle backend".to_string(),
            )
        })
    }
}

pub enum TaskRunnerPlacement {
    Driver {
        driver: ActorHandle<DriverActor>,
    },
    Worker {
        worker_id: WorkerId,
        /// A monotonically increasing sequence number for ordered messages.
        sequence: u64,
        driver: DriverClientSet,
        worker: ActorHandle<WorkerActor>,
        peers: Box<PeerTracker>,
        retry_strategy: RetryStrategy,
        context: Arc<TaskContext>,
    },
}

pub struct TaskRunnerComponents {
    pub session_id: String,
    pub runtime: RuntimeHandle,
    pub extensions: TaskRunnerExtensions,
    pub placement: TaskRunnerPlacement,
    pub prepared_hash_build_cache: PreparedHashBuildCacheOptions,
}
