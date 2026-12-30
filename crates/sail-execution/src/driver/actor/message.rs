// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use sail_celeborn::lifecycle::LifecycleManagerActor;
use sail_common::actor::ActorHandle;
use sail_common::telemetry::{SpanAssociation, SpanAttribute};
use sail_common_datafusion::catalog::TableAccessCleanup;
use sail_common_datafusion::error::CommonErrorCause;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::driver::r#gen;
use crate::driver::output::JobOutputOutcome;
use crate::driver::worker_scaler::WorkerRetryRequest;
use crate::error::ExecutionResult;
use crate::id::{JobId, TaskKey, TaskStreamKey, TaskStreamKeySet, WorkerId};
use crate::stream::reader::TaskStreamSource;

#[cfg(test)]
pub(crate) type DriverInspectCallback = Box<
    dyn FnOnce(
            &mut crate::driver::DriverActor,
            &mut sail_common::actor::ActorContext<crate::driver::DriverActor>,
        ) + Send,
>;

pub enum DriverMessage {
    Activate {
        result: oneshot::Sender<ExecutionResult<()>>,
    },
    RegisterWorker {
        worker_id: WorkerId,
        host: String,
        port: u16,
        result: oneshot::Sender<ExecutionResult<()>>,
    },
    WorkerHeartbeat {
        worker_id: WorkerId,
    },
    WorkerKnownPeers {
        worker_id: WorkerId,
        peer_worker_ids: Vec<WorkerId>,
    },
    WorkerKnownStorageRoutes {
        worker_id: WorkerId,
        version: u64,
    },
    ProbePendingWorker {
        worker_id: WorkerId,
    },
    WorkerFailedToStart {
        worker_id: WorkerId,
        message: String,
    },
    RetryWorkerDemand {
        request: WorkerRetryRequest,
    },
    ProbeIdleWorker {
        worker_id: WorkerId,
        instant: Instant,
    },
    ProbeLostWorker {
        worker_id: WorkerId,
        instant: Instant,
    },
    ExecuteJob {
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        access_cleanups: Vec<TableAccessCleanup>,
        result: oneshot::Sender<ExecutionResult<SendableRecordBatchStream>>,
    },
    CleanUpJob {
        job_id: JobId,
        outcome: JobOutputOutcome,
    },
    FinishWorkerWrites {
        job_id: JobId,
        worker_id: WorkerId,
        /// Present when the worker confirmed all its task monitors have exited.
        drained: Option<oneshot::Sender<()>>,
    },
    ExpireWorkerWrites {
        job_id: JobId,
        worker_id: WorkerId,
    },
    UpdateTask {
        key: TaskKey,
        status: TaskStatus,
        message: Option<String>,
        cause: Option<CommonErrorCause>,
        /// The sequence number from the worker,
        /// or [None] if it is a forced update within the driver.
        sequence: Option<u64>,
    },
    ProbePendingTask {
        key: TaskKey,
    },
    /// The number of partitions that the driver has read from the split points of a
    /// range shuffle.
    RangeSplitPointsRead {
        job_id: JobId,
        shuffle: usize,
        partitions: ExecutionResult<usize>,
    },
    FetchDriverStream {
        key: TaskStreamKey,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    FetchWorkerStreams {
        worker_id: WorkerId,
        keys: TaskStreamKeySet,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    CelebornGetLifecycleManager {
        result: oneshot::Sender<Option<ActorHandle<LifecycleManagerActor>>>,
    },
    Shutdown {
        result: Option<oneshot::Sender<()>>,
    },
    #[cfg(test)]
    Inspect {
        callback: DriverInspectCallback,
    },
}

/// The observed task status that drives the task state transition.
#[derive(Debug, Clone, Copy)]
pub enum TaskStatus {
    Running,
    Succeeded,
    Failed,
    Canceled,
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TaskStatus::Running => write!(f, "RUNNING"),
            TaskStatus::Succeeded => write!(f, "SUCCEEDED"),
            TaskStatus::Failed => write!(f, "FAILED"),
            TaskStatus::Canceled => write!(f, "CANCELED"),
        }
    }
}

impl From<r#gen::TaskStatus> for TaskStatus {
    fn from(value: r#gen::TaskStatus) -> Self {
        match value {
            r#gen::TaskStatus::Running => Self::Running,
            r#gen::TaskStatus::Succeeded => Self::Succeeded,
            r#gen::TaskStatus::Failed => Self::Failed,
            r#gen::TaskStatus::Canceled => Self::Canceled,
        }
    }
}

impl From<TaskStatus> for r#gen::TaskStatus {
    fn from(value: TaskStatus) -> Self {
        match value {
            TaskStatus::Running => r#gen::TaskStatus::Running,
            TaskStatus::Succeeded => r#gen::TaskStatus::Succeeded,
            TaskStatus::Failed => r#gen::TaskStatus::Failed,
            TaskStatus::Canceled => r#gen::TaskStatus::Canceled,
        }
    }
}

impl SpanAssociation for DriverMessage {
    fn name(&self) -> Cow<'static, str> {
        let name = match self {
            DriverMessage::Activate { .. } => "Activate",
            DriverMessage::RegisterWorker { .. } => "RegisterWorker",
            DriverMessage::WorkerHeartbeat { .. } => "WorkerHeartbeat",
            DriverMessage::WorkerKnownPeers { .. } => "WorkerKnownPeers",
            DriverMessage::WorkerKnownStorageRoutes { .. } => "WorkerKnownStorageRoutes",
            DriverMessage::ProbePendingWorker { .. } => "ProbePendingWorker",
            DriverMessage::WorkerFailedToStart { .. } => "WorkerFailedToStart",
            DriverMessage::RetryWorkerDemand { .. } => "RetryWorkerDemand",
            DriverMessage::ProbeIdleWorker { .. } => "ProbeIdleWorker",
            DriverMessage::ProbeLostWorker { .. } => "ProbeLostWorker",
            DriverMessage::ExecuteJob { .. } => "ExecuteJob",
            DriverMessage::CleanUpJob { .. } => "CleanUpJob",
            DriverMessage::FinishWorkerWrites { .. } => "FinishWorkerWrites",
            DriverMessage::ExpireWorkerWrites { .. } => "ExpireWorkerWrites",
            DriverMessage::UpdateTask { .. } => "UpdateTask",
            DriverMessage::ProbePendingTask { .. } => "ProbePendingTask",
            DriverMessage::RangeSplitPointsRead { .. } => "RangeSplitPointsRead",
            DriverMessage::FetchDriverStream { .. } => "FetchDriverStream",
            DriverMessage::FetchWorkerStreams { .. } => "FetchWorkerStreams",
            DriverMessage::CelebornGetLifecycleManager { .. } => "CelebornGetLifecycleManager",
            DriverMessage::Shutdown { .. } => "Shutdown",
            #[cfg(test)]
            DriverMessage::Inspect { .. } => "Inspect",
        };
        name.into()
    }

    fn properties(&self) -> impl IntoIterator<Item = (Cow<'static, str>, Cow<'static, str>)> {
        let mut p: Vec<(&'static str, String)> = vec![];
        match self {
            DriverMessage::Activate { result: _ } => {}
            DriverMessage::RegisterWorker {
                worker_id,
                host,
                port,
                result: _,
            } => {
                p.push((SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
                p.push((SpanAttribute::CLUSTER_WORKER_HOST, host.clone()));
                p.push((SpanAttribute::CLUSTER_WORKER_PORT, port.to_string()));
            }
            DriverMessage::WorkerHeartbeat { worker_id }
            | DriverMessage::WorkerKnownPeers {
                worker_id,
                peer_worker_ids: _,
            }
            | DriverMessage::WorkerKnownStorageRoutes {
                worker_id,
                version: _,
            }
            | DriverMessage::ProbePendingWorker { worker_id }
            | DriverMessage::WorkerFailedToStart {
                worker_id,
                message: _,
            }
            | DriverMessage::ProbeIdleWorker {
                worker_id,
                instant: _,
            }
            | DriverMessage::ProbeLostWorker {
                worker_id,
                instant: _,
            } => {
                p.push((SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
            }
            DriverMessage::RetryWorkerDemand { request } => {
                p.push((SpanAttribute::RETRY_ATTEMPT, request.attempt.to_string()));
            }
            DriverMessage::ExecuteJob {
                plan: _,
                context: _,
                access_cleanups: _,
                result: _,
            } => {}
            DriverMessage::CleanUpJob { job_id, .. } => {
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
            }
            DriverMessage::FinishWorkerWrites {
                job_id, worker_id, ..
            }
            | DriverMessage::ExpireWorkerWrites { job_id, worker_id } => {
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                p.push((SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
            }
            DriverMessage::UpdateTask {
                key:
                    TaskKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                    },
                status,
                message,
                cause,
                sequence: _,
            } => {
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                p.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                p.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                p.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
                p.push((SpanAttribute::EXECUTION_TASK_STATUS, status.to_string()));
                if let Some(message) = message {
                    p.push((SpanAttribute::EXECUTION_TASK_MESSAGE, message.clone()));
                }
                if let Some(cause) = cause {
                    p.push((
                        SpanAttribute::EXECUTION_TASK_ERROR_CAUSE,
                        format!("{cause:?}"),
                    ));
                }
            }
            DriverMessage::ProbePendingTask {
                key:
                    TaskKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                    },
            } => {
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                p.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                p.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                p.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
            }
            DriverMessage::RangeSplitPointsRead {
                job_id,
                shuffle: _,
                partitions: _,
            } => {
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
            }
            DriverMessage::FetchDriverStream {
                key:
                    TaskStreamKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                        channel,
                    },
                result: _,
            } => {
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                p.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                p.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                p.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
                p.push((SpanAttribute::EXECUTION_CHANNEL, channel.to_string()));
            }
            DriverMessage::FetchWorkerStreams {
                worker_id,
                keys: TaskStreamKeySet { job_id, stage, .. },
                schema: _,
                result: _,
            } => {
                p.push((SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
                p.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                p.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
            }
            DriverMessage::CelebornGetLifecycleManager { result: _ } => {}
            DriverMessage::Shutdown { .. } => {}
            #[cfg(test)]
            DriverMessage::Inspect { .. } => {}
        }
        p.into_iter().map(|(k, v)| (k.into(), v.into()))
    }
}
