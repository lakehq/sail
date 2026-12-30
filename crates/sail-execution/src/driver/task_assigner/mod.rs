// SPDX-License-Identifier: Apache-2.0

mod core;
mod options;
mod state;

use std::collections::{HashMap, VecDeque};

use indexmap::IndexMap;
pub use options::TaskAssignerOptions;

use crate::driver::task_assigner::state::{DriverResource, WorkerResource};
use crate::id::{JobId, TaskKey, WorkerId};
use crate::task::scheduling::{TaskAssignment, TaskRegion};

/// Manages task queuing and assignment across the driver and worker slots.
pub struct TaskAssigner {
    options: TaskAssignerOptions,
    driver: DriverResource,
    workers: IndexMap<WorkerId, WorkerResource>,
    /// Downstream stages and retries can read shuffle output after a slot is freed.
    /// Retain each attempt's location until the whole job closes.
    task_assignments: HashMap<JobId, HashMap<TaskKey, TaskAssignment>>,
    /// Pending task regions waiting to be assigned to available driver or worker slots.
    task_queue: VecDeque<TaskRegion>,
}

impl TaskAssigner {
    pub fn new(options: TaskAssignerOptions) -> Self {
        Self {
            options,
            driver: DriverResource::default(),
            workers: IndexMap::new(),
            task_assignments: HashMap::new(),
            task_queue: VecDeque::new(),
        }
    }
}
