// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::TaskContext;
use sail_common::telemetry::{SpanAssociation, SpanAttribute};
use sail_common_datafusion::error::CommonErrorCause;
use sail_object_store::StorageRoutes;
use tokio::sync::oneshot;

use crate::driver::TaskStatus;
use crate::error::ExecutionResult;
use crate::id::{JobId, TaskAttempt, TaskKey, TaskStreamKey, TaskStreamKeySet, WorkerId};
use crate::stream::reader::TaskStreamSource;
use crate::stream::writer::{TaskStreamChannelSink, TaskStreamSink};
use crate::task::definition::TaskDefinition;
use crate::worker::WorkerLocation;
use crate::worker::r#gen::JobSession;

/// Where the tasks of a batch get their task context from.
pub enum TaskBatchContext {
    /// The task context of the job, for tasks that run on the driver.
    Driver(Arc<TaskContext>),
    /// The driver session settings (and optional updated storage routes) of the job,
    /// from which the worker builds the task context of the job.
    Worker {
        session: Arc<JobSession>,
        storage_routes: Option<StorageRoutes>,
    },
}

pub enum TaskRunnerMessage {
    RunTaskBatch {
        job_id: JobId,
        stage: usize,
        tasks: Vec<TaskAttempt>,
        definition: Arc<TaskDefinition>,
        context: TaskBatchContext,
        peers: Vec<WorkerLocation>,
        result: oneshot::Sender<ExecutionResult<()>>,
    },
    StopTask {
        key: TaskKey,
    },
    ReportTaskStatus {
        key: TaskKey,
        status: TaskStatus,
        message: Option<String>,
        cause: Option<CommonErrorCause>,
    },
    /// Flushes any pending or in-flight worker `NotIssued` storage-route failure
    /// reports to the driver (bounded by `min(2s, task_stream_creation_timeout / 2)`)
    /// before failing a data-plane sink.
    FlushFailedStorageRoutes {
        reply: oneshot::Sender<()>,
    },
    /// Fails pending local stream waiters for a failed task after a bounded storage-route
    /// flush finishes.
    FailPendingLocalStream {
        key: TaskKey,
        cause: CommonErrorCause,
    },
    ProbePendingLocalStream {
        key: TaskStreamKey,
        /// The number of the probe among the probes of the stream.
        probe: usize,
    },
    CreateLocalStream {
        key: TaskKey,
        channels: usize,
        replicas: usize,
        bounded: bool,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<Box<dyn TaskStreamSink>>>,
    },
    CreateStorageStream {
        key: TaskStreamKey,
        schema: SchemaRef,
        context: Arc<TaskContext>,
        result: oneshot::Sender<ExecutionResult<Box<dyn TaskStreamChannelSink>>>,
    },
    CreateCelebornStream {
        key: TaskKey,
        mappers: usize,
        channels: usize,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<Box<dyn TaskStreamSink>>>,
    },
    FetchDriverStream {
        key: TaskStreamKey,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    /// Fetches the streams on a worker for a reader that reads them in arbitrary order.
    FetchWorkerStreams {
        worker_id: WorkerId,
        keys: TaskStreamKeySet,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    /// Fetches the local streams for a reader that reads them in arbitrary order.
    FetchLocalStreams {
        keys: TaskStreamKeySet,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    FetchStorageStream {
        key: TaskStreamKey,
        schema: SchemaRef,
        context: Arc<TaskContext>,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    FetchCelebornStream {
        job_id: JobId,
        stage: usize,
        channels: Vec<usize>,
        schema: SchemaRef,
        result: oneshot::Sender<ExecutionResult<TaskStreamSource>>,
    },
    CleanUpLocalStreams {
        job_id: JobId,
        stage: Option<usize>,
    },
    CleanUpStorageStreams {
        job_id: JobId,
        stage: Option<usize>,
        context: Arc<TaskContext>,
    },
    CleanUpCelebornStreams {
        job_id: JobId,
        stage: Option<usize>,
    },
    CloseJob {
        job_id: JobId,
        drained: oneshot::Sender<()>,
    },
    Shutdown,
}

impl SpanAssociation for TaskRunnerMessage {
    fn name(&self) -> Cow<'static, str> {
        match self {
            Self::RunTaskBatch { .. } => "RunTaskBatch",
            Self::CloseJob { .. } => "CloseJob",
            Self::StopTask { .. } => "StopTask",
            Self::ReportTaskStatus { .. } => "ReportTaskStatus",
            Self::FlushFailedStorageRoutes { .. } => "FlushFailedStorageRoutes",
            Self::FailPendingLocalStream { .. } => "FailPendingLocalStream",
            Self::ProbePendingLocalStream { .. } => "ProbePendingLocalStream",
            Self::CreateLocalStream { .. } => "CreateLocalStream",
            Self::CreateStorageStream { .. } => "CreateStorageStream",
            Self::CreateCelebornStream { .. } => "CreateCelebornStream",
            Self::FetchDriverStream { .. } => "FetchDriverStream",
            Self::FetchWorkerStreams { .. } => "FetchWorkerStreams",
            Self::FetchLocalStreams { .. } => "FetchLocalStreams",
            Self::FetchStorageStream { .. } => "FetchStorageStream",
            Self::FetchCelebornStream { .. } => "FetchCelebornStream",
            Self::CleanUpLocalStreams { .. } => "CleanUpLocalStreams",
            Self::CleanUpStorageStreams { .. } => "CleanUpStorageStreams",
            Self::CleanUpCelebornStreams { .. } => "CleanUpCelebornStreams",
            Self::Shutdown => "Shutdown",
        }
        .into()
    }

    fn properties(&self) -> impl IntoIterator<Item = (Cow<'static, str>, Cow<'static, str>)> {
        let mut properties: Vec<(&'static str, String)> = vec![];
        match self {
            Self::RunTaskBatch { job_id, stage, .. } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
            }
            Self::CloseJob { job_id, .. } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
            }
            Self::StopTask {
                key:
                    TaskKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                    },
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
            }
            Self::ReportTaskStatus {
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
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
                properties.push((SpanAttribute::EXECUTION_TASK_STATUS, status.to_string()));
                if let Some(message) = message {
                    properties.push((SpanAttribute::EXECUTION_TASK_MESSAGE, message.clone()));
                }
                if let Some(cause) = cause {
                    properties.push((
                        SpanAttribute::EXECUTION_TASK_ERROR_CAUSE,
                        format!("{cause:?}"),
                    ));
                }
            }
            Self::FlushFailedStorageRoutes { reply: _ } => {}
            Self::FailPendingLocalStream {
                key:
                    TaskKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                    },
                cause: _,
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
            }
            Self::ProbePendingLocalStream { key, .. } | Self::CreateStorageStream { key, .. } => {
                let TaskStreamKey {
                    job_id,
                    stage,
                    partition,
                    attempt,
                    channel,
                } = key;
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
                properties.push((SpanAttribute::EXECUTION_CHANNEL, channel.to_string()));
            }
            Self::CreateLocalStream {
                key:
                    TaskKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                    },
                ..
            }
            | Self::CreateCelebornStream {
                key:
                    TaskKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                    },
                ..
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
            }
            Self::FetchDriverStream {
                key:
                    TaskStreamKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                        channel,
                    },
                ..
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
                properties.push((SpanAttribute::EXECUTION_CHANNEL, channel.to_string()));
            }
            Self::FetchWorkerStreams {
                worker_id,
                keys: TaskStreamKeySet { job_id, stage, .. },
                ..
            } => {
                properties.push((SpanAttribute::CLUSTER_WORKER_ID, worker_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
            }
            Self::FetchLocalStreams {
                keys: TaskStreamKeySet { job_id, stage, .. },
                ..
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
            }
            Self::FetchStorageStream {
                key:
                    TaskStreamKey {
                        job_id,
                        stage,
                        partition,
                        attempt,
                        channel,
                    },
                ..
            } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                properties.push((SpanAttribute::EXECUTION_PARTITION, partition.to_string()));
                properties.push((SpanAttribute::EXECUTION_ATTEMPT, attempt.to_string()));
                properties.push((SpanAttribute::EXECUTION_CHANNEL, channel.to_string()));
            }
            Self::FetchCelebornStream { job_id, stage, .. } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
            }
            Self::CleanUpLocalStreams { job_id, stage }
            | Self::CleanUpStorageStreams { job_id, stage, .. }
            | Self::CleanUpCelebornStreams { job_id, stage } => {
                properties.push((SpanAttribute::EXECUTION_JOB_ID, job_id.to_string()));
                if let Some(stage) = stage {
                    properties.push((SpanAttribute::EXECUTION_STAGE, stage.to_string()));
                }
            }
            Self::Shutdown => {}
        }
        properties
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
    }
}
