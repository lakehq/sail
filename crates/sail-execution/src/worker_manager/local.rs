// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;
use sail_common::actor::ActorSystem;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::session::multipart::MultipartStoreProvider;
use sail_delta_lake::session_extension::DeltaTableCache;
use sail_object_store::{DynamicObjectStoreRegistry, VendedObjectStores, VendedRegistryTarget};

use crate::error::ExecutionResult;
use crate::id::WorkerId;
use crate::worker::{WorkerActor, WorkerOptions};
use crate::worker_manager::{WorkerLaunchOptions, WorkerManager};

type WorkerSessionFactoryFn = Box<dyn Fn() -> ExecutionResult<SessionContext> + Send + Sync>;

pub struct LocalWorkerManager {
    runtime: RuntimeHandle,
    session_factory: WorkerSessionFactoryFn,
}

impl LocalWorkerManager {
    /// Creates a local worker manager that derives an isolated per-worker session
    /// from `session`, sharing its memory pool, disk manager, and file caches while
    /// giving each worker its own [`DynamicObjectStoreRegistry`],
    /// [`MultipartStoreProvider`], and [`VendedObjectStores`].
    pub fn new(runtime: RuntimeHandle, session: SessionContext) -> Self {
        let worker_runtime = runtime.clone();
        Self::with_session_factory(runtime, move || {
            let state = session.state();
            let base_runtime = state.runtime_env();
            let registry = Arc::new(DynamicObjectStoreRegistry::new(worker_runtime.clone()));
            let multipart = {
                let registry = Arc::clone(&registry);
                Arc::new(MultipartStoreProvider::new_for_path(move |url, path| {
                    registry.multipart_store_for_path(url, path)
                }))
            };
            let vended = Arc::new(VendedObjectStores::new(
                worker_runtime.clone(),
                VendedRegistryTarget::Dynamic(Arc::clone(&registry)),
            ));
            let runtime_env = RuntimeEnvBuilder::from_runtime_env(base_runtime)
                .with_object_store_registry(registry)
                .build_arc()?;
            let mut config = state.config().clone();
            config.set_extension(Arc::new(worker_runtime.clone()));
            config.set_extension(multipart);
            config.set_extension(vended);
            if config.get_extension::<DeltaTableCache>().is_some() {
                config.set_extension(Arc::new(DeltaTableCache::default()));
            }
            let state = SessionStateBuilder::new_from_existing(state)
                .with_config(config)
                .with_runtime_env(runtime_env)
                .build();
            Ok(SessionContext::new_with_state(state))
        })
    }

    pub fn with_session_factory<F>(runtime: RuntimeHandle, session_factory: F) -> Self
    where
        F: Fn() -> ExecutionResult<SessionContext> + Send + Sync + 'static,
    {
        Self {
            runtime,
            session_factory: Box::new(session_factory),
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
        let session = match (self.session_factory)() {
            Ok(session) => session,
            Err(error) => return Box::pin(std::future::ready(Err(error))),
        };
        let options = WorkerOptions::local(id, options, self.runtime.clone(), session);
        system.spawn::<WorkerActor>(options);
        Box::pin(std::future::ready(Ok(())))
    }

    async fn stop(&self) -> ExecutionResult<()> {
        Ok(())
    }
}
