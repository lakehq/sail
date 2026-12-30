// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::DiskManager;
use datafusion::execution::cache::cache_manager::{
    CacheManagerConfig, FileMetadataCache, FileStatisticsCache, ListFilesCache,
};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryPool, UnboundedMemoryPool,
};
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion_common::Result;
use log::debug;
use sail_cache::file_listing_cache::MokaFileListingCache;
use sail_cache::file_metadata_cache::MokaFileMetadataCache;
use sail_cache::file_range_cache::MokaFileRangeCache;
use sail_cache::file_statistics_cache::MokaFileStatisticsCache;
use sail_cache::scope::ParquetMetadataSingleFlight;
use sail_common::config::{
    AppConfig, CacheType, FairMemoryPoolConfig, GreedyMemoryPoolConfig, MemoryPoolConfig,
};
use sail_common::runtime::RuntimeHandle;
use sail_common_datafusion::session::multipart::MultipartStoreProvider;
use sail_delta_lake::DeltaSnapshotCache;
use sail_iceberg::IcebergMetadataCache;
use sail_object_store::{DynamicObjectStoreRegistry, VendedRegistryTarget};

pub struct SessionRuntime {
    pub runtime_env: Arc<RuntimeEnv>,
    pub multipart: Arc<MultipartStoreProvider>,
    pub file_listing_cache: Option<Arc<MokaFileListingCache>>,
    pub file_metadata_single_flight: Arc<ParquetMetadataSingleFlight>,
    pub file_range_cache: Option<Arc<MokaFileRangeCache>>,
    pub delta_snapshot_cache: Option<Arc<DeltaSnapshotCache>>,
    pub iceberg_metadata_cache: Option<Arc<IcebergMetadataCache>>,
}

pub(crate) struct RegisteredSessionRuntime {
    pub runtime_env: Arc<RuntimeEnv>,
    pub multipart: Option<Arc<MultipartStoreProvider>>,
    pub file_listing_cache: Option<Arc<MokaFileListingCache>>,
    pub file_metadata_single_flight: Arc<ParquetMetadataSingleFlight>,
    pub file_range_cache: Option<Arc<MokaFileRangeCache>>,
    pub delta_snapshot_cache: Option<Arc<DeltaSnapshotCache>>,
    pub iceberg_metadata_cache: Option<Arc<IcebergMetadataCache>>,
    pub registry_target: VendedRegistryTarget,
}

pub struct RuntimeEnvFactory {
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
    global_file_listing_cache: Option<Arc<MokaFileListingCache>>,
    global_file_statistics_cache: Option<Arc<MokaFileStatisticsCache>>,
    global_file_metadata_cache: Option<Arc<MokaFileMetadataCache>>,
    global_file_metadata_single_flight: Option<Arc<ParquetMetadataSingleFlight>>,
    global_file_range_cache: Option<Arc<MokaFileRangeCache>>,
    global_delta_snapshot_cache: Option<Arc<DeltaSnapshotCache>>,
    global_iceberg_metadata_cache: Option<Arc<IcebergMetadataCache>>,
}

impl RuntimeEnvFactory {
    pub fn new(config: Arc<AppConfig>, runtime: RuntimeHandle) -> Self {
        Self {
            config,
            runtime,
            global_file_listing_cache: None,
            global_file_statistics_cache: None,
            global_file_metadata_cache: None,
            global_file_metadata_single_flight: None,
            global_file_range_cache: None,
            global_delta_snapshot_cache: None,
            global_iceberg_metadata_cache: None,
        }
    }

    pub fn runtime(&self) -> &RuntimeHandle {
        &self.runtime
    }

    /// Creates the runtime environment of a session, the session extension
    /// that gives the multipart upload interface of the object stores of
    /// the runtime environment, and the concrete file listing cache extension
    /// when a file listing cache is enabled. A session that writes files or
    /// that completes a write must have these extensions.
    pub fn create<M>(&mut self, mutator: M) -> Result<SessionRuntime>
    where
        M: FnOnce(RuntimeEnvBuilder) -> Result<RuntimeEnvBuilder>,
    {
        let RegisteredSessionRuntime {
            runtime_env,
            multipart,
            file_listing_cache,
            file_metadata_single_flight,
            file_range_cache,
            delta_snapshot_cache,
            iceberg_metadata_cache,
            registry_target: _,
        } = self.create_with_registry(mutator)?;
        let multipart =
            multipart.unwrap_or_else(|| Arc::new(MultipartStoreProvider::new(|_| Ok(None))));
        Ok(SessionRuntime {
            runtime_env,
            multipart,
            file_listing_cache,
            file_metadata_single_flight,
            file_range_cache,
            delta_snapshot_cache,
            iceberg_metadata_cache,
        })
    }

    /// Creates the runtime environment, optional multipart store provider,
    /// optional file listing cache, and [`VendedRegistryTarget`] of a session
    /// so session extensions such as `VendedObjectStores` can register routing
    /// stores without losing multipart upload support. If `mutator` replaces
    /// the object store registry, the dynamic-registry multipart provider is
    /// omitted and `VendedRegistryTarget::Generic` is bound to the final
    /// registry instead.
    pub(crate) fn create_with_registry<M>(&mut self, mutator: M) -> Result<RegisteredSessionRuntime>
    where
        M: FnOnce(RuntimeEnvBuilder) -> Result<RuntimeEnvBuilder>,
    {
        let registry = Arc::new(DynamicObjectStoreRegistry::new(self.runtime.clone()));
        let dynamic_registry: Arc<dyn ObjectStoreRegistry> =
            Arc::clone(&registry) as Arc<dyn ObjectStoreRegistry>;
        let file_listing_cache = self.create_file_listing_cache();
        let (file_metadata_cache, file_metadata_single_flight) = self.create_file_metadata_cache();
        let file_range_cache = self.create_file_range_cache();
        let delta_snapshot_cache = self.create_delta_snapshot_cache();
        let iceberg_metadata_cache = self.create_iceberg_metadata_cache();
        let cache_config = CacheManagerConfig::default()
            .with_file_statistics_cache(self.create_file_statistics_cache())
            .with_list_files_cache(
                file_listing_cache
                    .clone()
                    .map(|cache| cache as Arc<ListFilesCache>),
            )
            .with_file_metadata_cache(Some(file_metadata_cache));
        let cache_config = match &self.config.parquet.file_statistics_cache.r#type {
            CacheType::None => cache_config.with_file_statistics_cache_limit(0),
            CacheType::Global | CacheType::Session => cache_config,
        };
        let cache_config = match &self.config.execution.file_listing_cache.r#type {
            CacheType::None => cache_config.with_list_files_cache_limit(0),
            CacheType::Global | CacheType::Session => cache_config,
        };
        let cache_config = match &self.config.parquet.file_metadata_cache.r#type {
            CacheType::None => cache_config.with_metadata_cache_limit(0),
            CacheType::Global | CacheType::Session => cache_config,
        };
        let builder = RuntimeEnvBuilder::default()
            .with_object_store_registry(Arc::clone(&dynamic_registry))
            .with_cache_manager(cache_config)
            .with_memory_pool(self.create_memory_pool())
            .with_disk_manager_builder(self.create_disk_manager_builder());
        let runtime_env = Arc::new(mutator(builder)?.build()?);
        let (multipart, registry_target) =
            if Arc::ptr_eq(&runtime_env.object_store_registry, &dynamic_registry) {
                let multipart = {
                    let registry = Arc::clone(&registry);
                    Arc::new(MultipartStoreProvider::new_for_path(move |url, path| {
                        registry.multipart_store_for_path(url, path)
                    }))
                };
                (Some(multipart), VendedRegistryTarget::Dynamic(registry))
            } else {
                let target =
                    VendedRegistryTarget::Generic(Arc::clone(&runtime_env.object_store_registry));
                (None, target)
            };
        Ok(RegisteredSessionRuntime {
            runtime_env,
            multipart,
            file_listing_cache,
            file_metadata_single_flight,
            file_range_cache,
            delta_snapshot_cache,
            iceberg_metadata_cache,
            registry_target,
        })
    }

    fn create_memory_pool(&self) -> Arc<dyn MemoryPool> {
        match self.config.runtime.memory_pool {
            MemoryPoolConfig::Unbounded => Arc::new(UnboundedMemoryPool::default()),
            MemoryPoolConfig::Greedy(GreedyMemoryPoolConfig { max_size }) => {
                Arc::new(GreedyMemoryPool::new(max_size))
            }
            MemoryPoolConfig::Fair(FairMemoryPoolConfig { max_size }) => {
                Arc::new(FairSpillPool::new(max_size))
            }
        }
    }

    fn create_disk_manager_builder(&self) -> DiskManagerBuilder {
        let max_size = self.config.runtime.temporary_files.max_size;
        let paths = self.config.runtime.temporary_files.paths.as_slice();

        let mut builder = DiskManager::builder();
        builder.set_max_temp_directory_size(max_size as u64);
        if max_size == 0 {
            builder.set_mode(DiskManagerMode::Disabled);
        } else if paths.is_empty() {
            builder.set_mode(DiskManagerMode::OsTmpDirectory);
        } else {
            let paths = paths.iter().map(|x| x.into()).collect();
            builder.set_mode(DiskManagerMode::Directories(paths));
        }
        builder
    }

    fn create_file_statistics_cache(&mut self) -> Option<Arc<FileStatisticsCache>> {
        let ttl = self.config.parquet.file_statistics_cache.ttl;
        let max_entries = self.config.parquet.file_statistics_cache.max_entries;
        match &self.config.parquet.file_statistics_cache.r#type {
            CacheType::None => {
                debug!("Not using file statistics cache");
                None
            }
            CacheType::Global => {
                debug!("Using global file statistics cache");
                Some(
                    self.global_file_statistics_cache
                        .get_or_insert_with(|| {
                            Arc::new(MokaFileStatisticsCache::new(ttl, max_entries))
                        })
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session file statistics cache");
                Some(Arc::new(MokaFileStatisticsCache::new(ttl, max_entries)))
            }
        }
    }

    fn create_file_listing_cache(&mut self) -> Option<Arc<MokaFileListingCache>> {
        let ttl = self.config.execution.file_listing_cache.ttl;
        let max_entries = self.config.execution.file_listing_cache.max_entries;
        match &self.config.execution.file_listing_cache.r#type {
            CacheType::None => {
                debug!("Not using file listing cache");
                None
            }
            CacheType::Global => {
                debug!("Using global file listing cache");
                Some(
                    self.global_file_listing_cache
                        .get_or_insert_with(|| {
                            Arc::new(MokaFileListingCache::new(ttl, max_entries))
                        })
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session file listing cache");
                Some(Arc::new(MokaFileListingCache::new(ttl, max_entries)))
            }
        }
    }

    fn create_file_metadata_cache(
        &mut self,
    ) -> (Arc<FileMetadataCache>, Arc<ParquetMetadataSingleFlight>) {
        let ttl = self.config.parquet.file_metadata_cache.ttl;
        let size_limit = self.config.parquet.file_metadata_cache.size_limit;
        match self.config.parquet.file_metadata_cache.r#type {
            CacheType::None => {
                debug!("Not using file metadata cache");
                (
                    Arc::new(MokaFileMetadataCache::new(ttl, Some(0))),
                    Arc::new(ParquetMetadataSingleFlight::default()),
                )
            }
            CacheType::Global => {
                debug!("Using global file metadata cache");
                let cache = self
                    .global_file_metadata_cache
                    .get_or_insert_with(|| Arc::new(MokaFileMetadataCache::new(ttl, size_limit)))
                    .clone();
                let single_flight = self
                    .global_file_metadata_single_flight
                    .get_or_insert_with(|| Arc::new(ParquetMetadataSingleFlight::default()))
                    .clone();
                (cache, single_flight)
            }
            CacheType::Session => {
                debug!("Using session file metadata cache");
                (
                    Arc::new(MokaFileMetadataCache::new(ttl, size_limit)),
                    Arc::new(ParquetMetadataSingleFlight::default()),
                )
            }
        }
    }

    fn create_file_range_cache(&mut self) -> Option<Arc<MokaFileRangeCache>> {
        let ttl = self.config.parquet.file_range_cache.ttl;
        let size_limit = self.config.parquet.file_range_cache.size_limit;
        let max_entry_size = self.config.parquet.file_range_cache.max_entry_size;
        match &self.config.parquet.file_range_cache.r#type {
            CacheType::None => {
                debug!("Not using file range cache");
                None
            }
            CacheType::Global => {
                debug!("Using global file range cache");
                Some(
                    self.global_file_range_cache
                        .get_or_insert_with(|| {
                            Arc::new(MokaFileRangeCache::new(ttl, size_limit, max_entry_size))
                        })
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session file range cache");
                Some(Arc::new(MokaFileRangeCache::new(
                    ttl,
                    size_limit,
                    max_entry_size,
                )))
            }
        }
    }

    fn create_delta_snapshot_cache(&mut self) -> Option<Arc<DeltaSnapshotCache>> {
        let ttl = self.config.execution.delta_snapshot_cache.ttl;
        let max_entries = self.config.execution.delta_snapshot_cache.max_entries;
        match &self.config.execution.delta_snapshot_cache.r#type {
            CacheType::None => {
                debug!("Not using Delta snapshot cache");
                None
            }
            CacheType::Global => {
                debug!("Using global Delta snapshot cache");
                Some(
                    self.global_delta_snapshot_cache
                        .get_or_insert_with(|| Arc::new(DeltaSnapshotCache::new(ttl, max_entries)))
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session Delta snapshot cache");
                Some(Arc::new(DeltaSnapshotCache::new(ttl, max_entries)))
            }
        }
    }

    fn create_iceberg_metadata_cache(&mut self) -> Option<Arc<IcebergMetadataCache>> {
        let ttl = self.config.execution.iceberg_metadata_cache.ttl;
        let max_entries = self.config.execution.iceberg_metadata_cache.max_entries;
        match &self.config.execution.iceberg_metadata_cache.r#type {
            CacheType::None => {
                debug!("Not using Iceberg metadata cache");
                None
            }
            CacheType::Global => {
                debug!("Using global Iceberg metadata cache");
                Some(
                    self.global_iceberg_metadata_cache
                        .get_or_insert_with(|| {
                            Arc::new(IcebergMetadataCache::new(ttl, max_entries))
                        })
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session Iceberg metadata cache");
                Some(Arc::new(IcebergMetadataCache::new(ttl, max_entries)))
            }
        }
    }
}
