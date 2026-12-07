// SPDX-License-Identifier: Apache-2.0

use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use sail_common::actor::ActorSystem;
use sail_common::runtime::RuntimeHandle;
use tokio_util::sync::CancellationToken;

use crate::error::ExecutionResult;
use crate::id::WorkerId;
use crate::worker::{WorkerActor, WorkerOptions};
use crate::worker_manager::{WorkerLaunchOptions, WorkerManager};

pub struct LocalWorkerManager {
    runtime: RuntimeHandle,
    session: SessionContext,
    shutdown: CancellationToken,
}

impl LocalWorkerManager {
    pub fn new(runtime: RuntimeHandle, session: SessionContext) -> Self {
        Self {
            runtime,
            session,
            shutdown: CancellationToken::new(),
        }
    }
}

#[tonic::async_trait]
impl WorkerManager for LocalWorkerManager {
    fn launch_worker(
        &self,
        system: &mut ActorSystem,
        id: WorkerId,
        options: WorkerLaunchOptions,
    ) -> BoxFuture<'static, ExecutionResult<()>> {
        let options = WorkerOptions::local(id, options, self.runtime.clone(), self.session.clone())
            .with_manager_shutdown(self.shutdown.clone());
        system.spawn::<WorkerActor>(options);
        Box::pin(std::future::ready(Ok(())))
    }

    async fn stop(&self) -> ExecutionResult<()> {
        // The driver joins the worker actors after this. Signal workers that are still registering
        // so their registration retries cannot delay shutdown.
        self.shutdown.cancel();
        Ok(())
    }
}
