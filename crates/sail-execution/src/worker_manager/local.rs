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
use sail_object_store::{
    AmbientObjectStoreFallback, DynamicObjectStoreRegistry, VendedObjectStores,
    VendedRegistryTarget,
};
use tokio_util::sync::CancellationToken;

use crate::error::ExecutionResult;
use crate::id::WorkerId;
use crate::worker::{WorkerActor, WorkerOptions};
use crate::worker_manager::{WorkerLaunchOptions, WorkerManager};

type WorkerSessionFactoryFn = Box<dyn Fn() -> ExecutionResult<SessionContext> + Send + Sync>;

pub struct LocalWorkerManager {
    runtime: RuntimeHandle,
    session_factory: WorkerSessionFactoryFn,
    shutdown: CancellationToken,
}

impl LocalWorkerManager {
    /// Creates a local worker manager that derives an isolated per-worker session
    /// from `session`, sharing its memory pool, disk manager, and file caches while
    /// giving each worker its own [`DynamicObjectStoreRegistry`] (falling back to
    /// ambient stores pre-registered on `session`), [`MultipartStoreProvider`], and
    /// [`VendedObjectStores`].
    pub fn new(runtime: RuntimeHandle, session: SessionContext) -> Self {
        let worker_runtime = runtime.clone();
        Self::with_session_factory(runtime, move || {
            let state = session.state();
            let base_runtime = state.runtime_env();
            let base_config = state.config();
            let fallback = AmbientObjectStoreFallback::new(
                Arc::clone(&base_runtime.object_store_registry),
                base_config.get_extension::<MultipartStoreProvider>(),
                base_config.get_extension::<VendedObjectStores>(),
            );
            let registry = Arc::new(DynamicObjectStoreRegistry::with_fallback(
                worker_runtime.clone(),
                fallback,
            ));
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
            let mut config = base_config.clone();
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
        let session = match (self.session_factory)() {
            Ok(session) => session,
            Err(error) => return Box::pin(std::future::ready(Err(error))),
        };
        let options = WorkerOptions::local(id, options, self.runtime.clone(), session)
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

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::prelude::SessionContext;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use sail_common::runtime::RuntimeHandle;
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;
    use sail_object_store::VendedObjectStores;
    use url::Url;

    use super::LocalWorkerManager;

    #[tokio::test]
    async fn local_worker_inherits_pre_registered_stores_and_runtime_handle() {
        let session = SessionContext::new();

        let custom_memory = Arc::new(InMemory::new());
        custom_memory
            .put(&Path::from("data/file"), "from-memory".into())
            .await
            .unwrap();
        session.register_object_store(&Url::parse("memory://custom/").unwrap(), custom_memory);

        let custom_file = Arc::new(InMemory::new());
        custom_file
            .put(&Path::from("local/file"), "from-file".into())
            .await
            .unwrap();
        session.register_object_store(&Url::parse("file:///").unwrap(), custom_file);

        let manager = LocalWorkerManager::new(RuntimeHandle::current(), session);
        let worker = (manager.session_factory)().unwrap();

        assert!(
            worker
                .state()
                .config()
                .get_extension::<RuntimeHandle>()
                .is_some()
        );
        assert!(
            worker
                .state()
                .config()
                .get_extension::<MultipartStoreProvider>()
                .is_some()
        );
        assert!(
            worker
                .state()
                .config()
                .get_extension::<VendedObjectStores>()
                .is_some()
        );

        let memory_url = ObjectStoreUrl::parse("memory://custom/").unwrap();
        let memory_store = worker.runtime_env().object_store(&memory_url).unwrap();
        assert_eq!(
            memory_store
                .get(&Path::from("data/file"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"from-memory"
        );

        let file_store = worker
            .runtime_env()
            .object_store(ObjectStoreUrl::local_filesystem())
            .unwrap();
        assert_eq!(
            file_store
                .get(&Path::from("local/file"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"from-file"
        );
    }
}
