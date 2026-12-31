// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use sail_common::actor::ActorTimer;
use tokio::time::Instant;

use crate::id::WorkerId;
use crate::worker::WorkerClientSet;

pub struct WorkerDescriptor {
    pub state: WorkerState,
    pub messages: Vec<String>,
    /// A list of peer workers known to the worker.
    /// The list may or may not cover all the running workers,
    /// but it does not affect the correctness of the cluster behavior.
    /// The list is only used by the driver to avoid redundant information
    /// when propagating worker locations when running tasks.
    pub peers: HashSet<WorkerId>,
    /// The highest version of session storage routes acknowledged by the worker.
    /// Used by the driver to avoid resending unchanged storage routes on every task batch.
    pub known_storage_routes_version: u64,
}

pub enum WorkerState {
    Pending {
        _launch_timer: ActorTimer,
    },
    Running {
        host: String,
        port: u16,
        updated_at: Instant,
        heartbeat_at: Instant,
        idle_timer: ActorTimer,
        heartbeat_timer: ActorTimer,
        /// Dropped on worker loss or shutdown to unblock outstanding cleanup RPCs.
        lifetime: tokio::sync::watch::Sender<()>,
        /// The gRPC client to communicate with the worker if the connection is established.
        client: Option<WorkerClientSet>,
    },
    Completed,
    Failed,
}

impl WorkerState {
    pub fn status(&self) -> &str {
        match self {
            WorkerState::Pending { .. } => "PENDING",
            WorkerState::Running { .. } => "RUNNING",
            WorkerState::Completed => "COMPLETED",
            WorkerState::Failed => "FAILED",
        }
    }
}
