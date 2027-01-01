// SPDX-License-Identifier: Apache-2.0

mod core;
mod handler;
mod message;
mod options;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::execution::TaskContext;
pub(crate) use message::{TaskBatchContext, TaskRunnerMessage};
pub use options::{TaskRunnerComponents, TaskRunnerExtensions, TaskRunnerPlacement};
use sail_common::runtime::RuntimeHandle;
use tokio::sync::oneshot;

use crate::id::{JobId, TaskKey};
use crate::task_runner::registry::TaskRegistry;
use crate::worker::WorkerStorageState;

#[derive(Default)]
struct JobTasks {
    /// Sending the stop signal requests cancellation. Only a terminal report
    /// from the monitor confirms that execution has exited.
    signals: HashMap<TaskKey, Option<oneshot::Sender<()>>>,
    drained: Vec<oneshot::Sender<()>>,
}

pub struct TaskRunnerActor {
    session_id: String,
    runtime: RuntimeHandle,
    running: HashMap<JobId, JobTasks>,
    /// Pipelined tasks whose initial `Running` status report is held until their
    /// local streams are created.
    deferred_running: HashSet<TaskKey>,
    tasks: TaskRegistry,
    /// The task context of each job that runs on this worker, built from the driver session.
    job_contexts: HashMap<JobId, Arc<TaskContext>>,
    /// Isolated storage state on a worker for its single bound driver session.
    storage_session: Option<WorkerStorageState>,
    extensions: TaskRunnerExtensions,
    placement: TaskRunnerPlacement,
}
