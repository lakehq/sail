// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use sail_cache::file_listing_cache::MokaFileListingCache;
use sail_cache::file_range_cache::MokaFileRangeCache;
use sail_cache::scope::ParquetMetadataSingleFlight;
use sail_common::config::AppConfig;
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::session::iceberg::IcebergStatisticsSessionConfig;
use sail_common_datafusion::session::multipart::MultipartStoreProvider;
use sail_common_datafusion::session::repartition::RepartitionBufferConfig;
use sail_common_datafusion::session::shuffle::ShuffleWriteConfig;
use sail_delta_lake::session_extension::DeltaTableCache;
use sail_iceberg::IcebergMetadataCache;
use sail_object_store::{DynamicObjectStoreRegistry, VendedObjectStores, VendedRegistryTarget};

use crate::runtime::{RegisteredSessionRuntime, RuntimeEnvFactory};
use crate::session_factory::SessionFactory;

pub struct WorkerSessionFactory {
    runtime_env: RuntimeEnvFactory,
    config: Arc<AppConfig>,
}

impl WorkerSessionFactory {
    pub fn new(config: Arc<AppConfig>, runtime: RuntimeHandle) -> Self {
        let runtime_env = RuntimeEnvFactory::new(Arc::clone(&config), runtime);
        Self {
            runtime_env,
            config,
        }
    }

    /// Creates an isolated per-worker session that shares the session's memory pool,
    /// disk manager, and file caches from `base_runtime` while isolating its
    /// [`DynamicObjectStoreRegistry`], [`MultipartStoreProvider`], [`VendedObjectStores`],
    /// and [`DeltaTableCache`].
    pub(crate) fn create_with_base_runtime(
        config: &AppConfig,
        runtime: &RuntimeHandle,
        base_runtime: &Arc<RuntimeEnv>,
        file_listing_cache: Option<Arc<MokaFileListingCache>>,
        file_metadata_single_flight: Arc<ParquetMetadataSingleFlight>,
        file_range_cache: Option<Arc<MokaFileRangeCache>>,
        iceberg_metadata_cache: Option<Arc<IcebergMetadataCache>>,
    ) -> Result<SessionContext> {
        let registry = Arc::new(DynamicObjectStoreRegistry::new(runtime.clone()));
        let multipart = {
            let registry = Arc::clone(&registry);
            Arc::new(MultipartStoreProvider::new_for_path(move |url, path| {
                registry.multipart_store_for_path(url, path)
            }))
        };
        let runtime_env = RuntimeEnvBuilder::from_runtime_env(base_runtime)
            .with_object_store_registry(Arc::clone(&registry) as Arc<dyn ObjectStoreRegistry>)
            .build_arc()?;
        Ok(Self::build_session(
            config,
            runtime,
            runtime_env,
            Some(multipart),
            file_listing_cache,
            file_metadata_single_flight,
            file_range_cache,
            iceberg_metadata_cache,
            VendedRegistryTarget::Dynamic(registry),
        ))
    }

    #[expect(clippy::too_many_arguments)]
    fn build_session(
        app_config: &AppConfig,
        runtime: &RuntimeHandle,
        runtime_env: Arc<RuntimeEnv>,
        multipart: Option<Arc<MultipartStoreProvider>>,
        file_listing_cache: Option<Arc<MokaFileListingCache>>,
        file_metadata_single_flight: Arc<ParquetMetadataSingleFlight>,
        file_range_cache: Option<Arc<MokaFileRangeCache>>,
        iceberg_metadata_cache: Option<Arc<IcebergMetadataCache>>,
        registry_target: VendedRegistryTarget,
    ) -> SessionContext {
        // We still add default features for the worker session
        // since we need built-in functions to be available for the codec
        // when decoding the execution plan.
        let mut config = SessionConfig::default()
            .with_extension(Arc::new(runtime.clone()))
            .with_extension(Arc::new(DeltaTableCache::default()))
            .with_extension(Arc::new(RepartitionBufferConfig::new(
                app_config.cluster.task_stream_buffer,
            )))
            .with_extension(Arc::new(ShuffleWriteConfig::new(
                app_config.cluster.shuffle_write_buffer_size,
            )))
            .with_extension(Arc::new(VendedObjectStores::new(
                runtime.clone(),
                registry_target,
            )))
            .with_extension(Arc::new(IcebergStatisticsSessionConfig::new(
                app_config.execution.iceberg_statistics.clone(),
            )));
        if let Some(multipart) = multipart {
            config.set_extension(multipart);
        }
        if let Some(cache) = file_listing_cache {
            config.set_extension(cache);
        }
        config.set_extension(file_metadata_single_flight);
        if let Some(cache) = file_range_cache {
            config.set_extension(cache);
        }
        if let Some(cache) = iceberg_metadata_cache {
            config.set_extension(cache);
        }
        // Tasks run with the options of the driver session, so only the options that stay
        // worker-local are set here (see `create_job_context_with_storage` in `sail-execution`).
        config.options_mut().execution.spill_compression =
            super::temporary_file_compression(app_config.runtime.temporary_files.compression);
        // Overwritten per job in `create_job_context_with_storage`, kept disabled here defensively.
        config
            .options_mut()
            .execution
            .enable_nlj_coordinated_fallback = false;
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime_env)
            .with_default_features()
            .build();
        SessionContext::new_with_state(state)
    }
}

impl SessionFactory<()> for WorkerSessionFactory {
    fn create(&mut self, _info: ()) -> Result<SessionContext> {
        let RegisteredSessionRuntime {
            runtime_env,
            multipart,
            file_listing_cache,
            file_metadata_single_flight,
            file_range_cache,
            delta_snapshot_cache: _,
            iceberg_metadata_cache,
            registry_target,
        } = self.runtime_env.create_with_registry(Ok)?;
        Ok(Self::build_session(
            &self.config,
            self.runtime_env.runtime(),
            runtime_env,
            multipart,
            file_listing_cache,
            file_metadata_single_flight,
            file_range_cache,
            iceberg_metadata_cache,
            registry_target,
        ))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::common::config::SpillCompression;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use sail_common::config::TemporaryFileCompression;
    use sail_common_datafusion::extension::SessionExtensionAccessor;
    use sail_common_datafusion::session::multipart::MultipartStoreProvider;

    use super::*;

    fn worker_session(config: AppConfig) -> Result<SessionContext> {
        WorkerSessionFactory::new(Arc::new(config), RuntimeHandle::current()).create(())
    }

    #[tokio::test]
    async fn worker_applies_shuffle_write_buffer_size() -> Result<(), Box<dyn std::error::Error>> {
        let mut config = AppConfig::load()?;
        config.cluster.shuffle_write_buffer_size = 1024;
        let session = worker_session(config)?;
        let context = session.task_ctx();
        let shuffle = context.extension::<ShuffleWriteConfig>()?;
        assert_eq!(shuffle.buffer_size(), 1024);
        Ok(())
    }

    #[tokio::test]
    async fn worker_has_multipart_store_provider() -> Result<(), Box<dyn std::error::Error>> {
        let session = worker_session(AppConfig::load()?)?;
        let context = session.task_ctx();
        let provider = context.extension::<MultipartStoreProvider>()?;
        let memory = ObjectStoreUrl::parse("memory://")?;
        assert!(provider.multipart_store(memory.as_ref())?.is_some());
        let file = ObjectStoreUrl::local_filesystem();
        assert!(provider.multipart_store(file.as_ref())?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn worker_has_iceberg_statistics_config() -> Result<(), Box<dyn std::error::Error>> {
        let mut config = AppConfig::load()?;
        config.execution.iceberg_statistics.collect_on_write = true;
        config
            .execution
            .iceberg_statistics
            .collect_on_write_min_rows = 42;
        let session = worker_session(config)?;
        let context = session.task_ctx();
        let stats = context.extension::<IcebergStatisticsSessionConfig>()?;
        assert!(stats.config().collect_on_write);
        assert_eq!(stats.config().collect_on_write_min_rows, 42);
        Ok(())
    }

    #[tokio::test]
    async fn worker_applies_temporary_file_compression() -> Result<(), Box<dyn std::error::Error>> {
        let mut config = AppConfig::load()?;
        config.runtime.temporary_files.compression = TemporaryFileCompression::Lz4Frame;
        let session = worker_session(config)?;
        let context = session.task_ctx();
        let execution = &context.session_config().options().execution;
        assert_eq!(execution.spill_compression, SpillCompression::Lz4Frame);
        Ok(())
    }
}
