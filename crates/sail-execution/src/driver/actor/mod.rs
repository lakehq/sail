// SPDX-License-Identifier: Apache-2.0

mod core;
mod handler;
mod message;
mod options;

use std::sync::{Arc, OnceLock};

pub(crate) use message::{DriverMessage, TaskStatus};
pub use options::{DriverComponents, DriverOptions};
use sail_celeborn::lifecycle::LocalLifecycleManager;
use sail_common::actor::ActorHandle;
use sail_object_store::VendedObjectStores;
use tokio::sync::oneshot;

use crate::driver::job_scheduler::JobScheduler;
use crate::driver::task_assigner::TaskAssigner;
use crate::driver::worker_pool::WorkerPool;
use crate::driver::worker_scaler::WorkerScaler;
use crate::task_runner::TaskRunnerActor;

#[derive(Default)]
pub struct DriverExtensions {
    pub(crate) lifecycle_manager: Option<LocalLifecycleManager>,
}

pub struct DriverActor {
    options: DriverOptions,
    worker_pool: WorkerPool,
    job_scheduler: JobScheduler,
    task_assigner: TaskAssigner,
    worker_scaler: WorkerScaler,
    task_runner: Option<ActorHandle<TaskRunnerActor>>,
    extensions: DriverExtensions,
    /// Shared session [`VendedObjectStores`] cell also held by [`crate::driver::DriverHandle`],
    /// bound eagerly at session creation (with a fallback in `handle_execute_job` for direct
    /// `ClusterJobRunner` tests).
    vended_object_stores: Arc<OnceLock<Arc<VendedObjectStores>>>,
    activated: bool,
    /// An optional channel to signal that the driver has stopped.
    shutdown_notifier: Option<oneshot::Sender<()>>,
}
