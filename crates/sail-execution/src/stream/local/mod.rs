// SPDX-License-Identifier: Apache-2.0

mod core;
pub(crate) mod memory;
mod options;
pub(crate) mod queue;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub use options::LocalStreamManagerOptions;
use sail_common::actor::ActorTimer;
use sail_common_datafusion::error::CommonErrorCause;

use crate::id::{JobId, TaskKey, TaskStreamKey};

pub struct LocalStreamManager {
    options: LocalStreamManagerOptions,
    /// The memory of the task streams of the process, along with the number of bytes
    /// that they can hold before tasks wait for the readers of their output.
    memory: Arc<queue::StreamMemory>,
    streams: HashMap<TaskStreamKey, LocalStreamState>,
    /// Admitted pipelined tasks that have not yet created their local streams,
    /// or that failed before creating them.
    tasks: HashMap<TaskKey, LocalTaskState>,
    /// The stages whose streams have been removed.
    cleaned: HashSet<(JobId, usize)>,
}

pub enum LocalStreamState {
    Pending {
        waiters: Vec<memory::MemoryStreamWaiter>,
        /// The number of probes that have been scheduled for the stream. Only the
        /// last one fails the stream if it is not created in time, so that the
        /// readers that arrive after all earlier readers have left wait for the
        /// whole creation timeout.
        probes: usize,
        timer: ActorTimer,
    },
    Created {
        stream: memory::MemoryStream,
    },
    Failed {
        cause: CommonErrorCause,
    },
}

enum LocalTaskState {
    Pending {
        channels: usize,
    },
    Failed {
        channels: usize,
        cause: CommonErrorCause,
    },
}
