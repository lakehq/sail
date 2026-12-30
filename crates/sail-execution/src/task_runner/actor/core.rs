// SPDX-License-Identifier: Apache-2.0

use sail_common::actor::{Actor, ActorAction, ActorContext};

use crate::task_runner::{
    TaskRunnerActor, TaskRunnerComponents, TaskRunnerMessage, TaskRunnerPlacement,
};
use crate::worker::WorkerStorageState;

impl Actor for TaskRunnerActor {
    type Message = TaskRunnerMessage;
    type Options = TaskRunnerComponents;

    fn name() -> &'static str {
        "TaskRunnerActor"
    }

    fn new(options: Self::Options) -> Self {
        let TaskRunnerComponents {
            session_id,
            runtime,
            extensions,
            placement,
        } = options;
        let storage_session = match &placement {
            TaskRunnerPlacement::Driver { .. } => None,
            TaskRunnerPlacement::Worker { driver, .. } => Some(WorkerStorageState::new(
                runtime.clone(),
                driver.core.clone(),
            )),
        };
        Self {
            session_id,
            runtime,
            running: Default::default(),
            deferred_running: Default::default(),
            tasks: Default::default(),
            job_contexts: Default::default(),
            storage_session,
            extensions,
            placement,
        }
    }

    async fn receive(
        &mut self,
        ctx: &mut ActorContext<Self>,
        message: Self::Message,
    ) -> ActorAction {
        match message {
            TaskRunnerMessage::RunTaskBatch {
                job_id,
                stage,
                tasks,
                definition,
                context,
                peers,
                result,
            } => {
                let output = self
                    .handle_run_task_batch(ctx, job_id, stage, tasks, definition, context, peers);
                let _ = result.send(output);
                ActorAction::Continue
            }
            TaskRunnerMessage::StopTask { key } => self.handle_stop_task(ctx, key),
            TaskRunnerMessage::ReportTaskStatus {
                key,
                status,
                message,
                cause,
            } => self.handle_report_task_status(ctx, key, status, message, cause),
            TaskRunnerMessage::FlushFailedStorageRoutes { reply } => {
                self.handle_flush_failed_storage_routes(ctx, reply)
            }
            TaskRunnerMessage::FailPendingLocalStream { key, cause } => {
                self.handle_fail_pending_local_stream(key, cause)
            }
            TaskRunnerMessage::ProbePendingLocalStream { key, probe } => {
                self.handle_probe_pending_local_stream(key, probe)
            }
            TaskRunnerMessage::CreateLocalStream {
                key,
                channels,
                replicas,
                bounded,
                schema,
                result,
            } => self
                .handle_create_local_stream(ctx, key, channels, replicas, bounded, schema, result),
            TaskRunnerMessage::CreateStorageStream {
                key,
                schema,
                context,
                result,
            } => self.handle_create_storage_stream(key, schema, context, result),
            TaskRunnerMessage::CreateCelebornStream {
                key,
                mappers,
                channels,
                schema,
                result,
            } => self.handle_create_celeborn_stream(ctx, key, mappers, channels, schema, result),
            TaskRunnerMessage::FetchDriverStream {
                key,
                schema,
                result,
            } => self.handle_fetch_driver_stream(ctx, key, schema, result),
            TaskRunnerMessage::FetchWorkerStreams {
                worker_id,
                keys,
                schema,
                result,
            } => self.handle_fetch_worker_streams(ctx, worker_id, keys, schema, result),
            TaskRunnerMessage::FetchLocalStreams { keys, result } => {
                self.handle_fetch_local_streams(ctx, keys, result)
            }
            TaskRunnerMessage::FetchStorageStream {
                key,
                schema,
                context,
                result,
            } => self.handle_fetch_storage_stream(key, schema, context, result),
            TaskRunnerMessage::FetchCelebornStream {
                job_id,
                stage,
                channels,
                schema,
                result,
            } => self.handle_fetch_celeborn_stream(ctx, job_id, stage, channels, schema, result),
            TaskRunnerMessage::CleanUpLocalStreams { job_id, stage } => {
                self.handle_clean_up_local_streams(job_id, stage)
            }
            TaskRunnerMessage::CleanUpStorageStreams {
                job_id,
                stage,
                context,
            } => self.handle_clean_up_storage_streams(ctx, job_id, stage, context),
            TaskRunnerMessage::CleanUpCelebornStreams { job_id, stage } => {
                self.handle_clean_up_celeborn_streams(ctx, job_id, stage)
            }
            TaskRunnerMessage::CloseJob { job_id, drained } => {
                // The cleanup RPC may be canceled while waiting for task monitors.
                if matches!(self.placement, TaskRunnerPlacement::Worker { .. }) {
                    self.handle_clean_up_celeborn_streams(ctx, job_id, None);
                }
                self.handle_close_job(job_id, drained)
            }
            TaskRunnerMessage::Shutdown => self.handle_shutdown(),
        }
    }

    async fn stop(self, _ctx: &mut ActorContext<Self>) {
        if let Some(streams) = self.extensions.celeborn_streams {
            streams.stop().await;
        }
    }
}
