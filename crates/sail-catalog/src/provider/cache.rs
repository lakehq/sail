// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::arrow::datatypes::{Field, SchemaRef};
use moka::future::Cache;
use moka::ops::compute::Op;
use moka::policy::EvictionPolicy;
use sail_common::config::CatalogCacheConfig;
use sail_common_datafusion::catalog::delta::{DeltaCatalogCommit, DeltaCatalogMetadataSync};
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus, TableStorageCredentials};

use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    BeginTableAccessRequest, DeltaCommitOutcome, DeltaInPlaceReplacePlan,
    DeltaInPlaceReplaceRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseCreatePlan,
    LakehouseCreateRequest, LakehouseResolvedTable, LakehouseScanPlanningRequest,
    LakehouseScanPlanningResponse, PublishIcebergTableRequest, RegisterStagedDeltaTableRequest,
    ResolveLakehouseTableRequest, StagedTableReplacement, TableAccessSession,
    TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
};
use crate::provider::{
    AlterDatabaseOptions, AlterTableOptions, CatalogProvider, CreateDatabaseOptions,
    CreateTableMetadataRequirement, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, Namespace, RegisteredIcebergSnapshot, StageTableOptions,
    UnregisteredIcebergTable,
};

// Group possible case aliases for invalidation, but always check the exact canonical
// namespace on reads. Some servers distinguish schemas differing only by case.
type ListingCache = Cache<Namespace, (Namespace, Vec<TableStatus>)>;

#[derive(Clone)]
pub struct CatalogCacheBundle {
    pub database_cache: Option<Cache<Option<Namespace>, Vec<DatabaseStatus>>>,
    pub table_cache: Option<ListingCache>,
    pub view_cache: Option<ListingCache>,
}

pub struct CatalogCacheManager {
    caches: RwLock<HashMap<String, Arc<CatalogCacheBundle>>>,
}

impl Default for CatalogCacheManager {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogCacheManager {
    pub fn new() -> Self {
        Self {
            caches: RwLock::new(HashMap::new()),
        }
    }

    pub fn get_cache(&self, name: &str) -> CatalogResult<Option<Arc<CatalogCacheBundle>>> {
        let caches = self
            .caches
            .read()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        Ok(caches.get(name).cloned())
    }

    pub fn set_cache(&self, name: String, bundle: Arc<CatalogCacheBundle>) -> CatalogResult<()> {
        let mut caches = self
            .caches
            .write()
            .map_err(|e| CatalogError::Internal(e.to_string()))?;
        caches.insert(name, bundle);
        Ok(())
    }
}

pub struct CachingCatalogProvider<P: CatalogProvider + ?Sized> {
    inner: Arc<P>,
    database_cache: Option<Cache<Option<Namespace>, Vec<DatabaseStatus>>>,
    table_cache: Option<ListingCache>,
    view_cache: Option<ListingCache>,
}

impl<P: CatalogProvider + ?Sized> CachingCatalogProvider<P> {
    pub fn new(
        inner: Arc<P>,
        config: CatalogCacheConfig,
        global_bundle: Option<Arc<CatalogCacheBundle>>,
    ) -> Self {
        let database_cache = match config.database_cache_type {
            sail_common::config::CacheType::None => None,
            sail_common::config::CacheType::Global => global_bundle
                .as_ref()
                .and_then(|b| b.database_cache.clone()),
            sail_common::config::CacheType::Session => {
                let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
                if let Some(size) = config.database_cache_size.filter(|&s| s > 0) {
                    builder = builder.max_capacity(size as u64);
                }
                if let Some(ttl) = config.database_cache_ttl_secs.filter(|&t| t > 0) {
                    builder = builder.time_to_live(Duration::from_secs(ttl));
                }
                Some(builder.build())
            }
        };

        let table_cache = match config.table_cache_type {
            sail_common::config::CacheType::None => None,
            sail_common::config::CacheType::Global => {
                global_bundle.as_ref().and_then(|b| b.table_cache.clone())
            }
            sail_common::config::CacheType::Session => {
                let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
                if let Some(size) = config.table_cache_size.filter(|&s| s > 0) {
                    builder = builder.max_capacity(size as u64);
                }
                if let Some(ttl) = config.table_cache_ttl_secs.filter(|&t| t > 0) {
                    builder = builder.time_to_live(Duration::from_secs(ttl));
                }
                Some(builder.build())
            }
        };

        let view_cache = match config.view_cache_type {
            sail_common::config::CacheType::None => None,
            sail_common::config::CacheType::Global => {
                global_bundle.as_ref().and_then(|b| b.view_cache.clone())
            }
            sail_common::config::CacheType::Session => {
                let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
                if let Some(size) = config.view_cache_size.filter(|&s| s > 0) {
                    builder = builder.max_capacity(size as u64);
                }
                if let Some(ttl) = config.view_cache_ttl_secs.filter(|&t| t > 0) {
                    builder = builder.time_to_live(Duration::from_secs(ttl));
                }
                Some(builder.build())
            }
        };

        Self {
            inner,
            database_cache,
            table_cache,
            view_cache,
        }
    }

    pub fn get_cache_bundle(&self) -> Arc<CatalogCacheBundle> {
        Arc::new(CatalogCacheBundle {
            database_cache: self.database_cache.clone(),
            table_cache: self.table_cache.clone(),
            view_cache: self.view_cache.clone(),
        })
    }

    fn namespace_cache_key(&self, database: &Namespace) -> Namespace {
        let canonical = self.inner.canonical_namespace(database);
        if self.inner.case_insensitive_identifiers() {
            Namespace {
                head: Arc::from(canonical.head.to_ascii_lowercase()),
                tail: canonical
                    .tail
                    .iter()
                    .map(|part| Arc::from(part.to_ascii_lowercase()))
                    .collect(),
            }
        } else {
            canonical
        }
    }
}

impl CatalogCacheBundle {
    pub fn new(config: &CatalogCacheConfig) -> Self {
        let database_cache = if matches!(
            config.database_cache_type,
            sail_common::config::CacheType::Global
        ) {
            let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
            if let Some(size) = config.database_cache_size.filter(|&s| s > 0) {
                builder = builder.max_capacity(size as u64);
            }
            if let Some(ttl) = config.database_cache_ttl_secs.filter(|&t| t > 0) {
                builder = builder.time_to_live(Duration::from_secs(ttl));
            }
            Some(builder.build())
        } else {
            None
        };

        let table_cache = if matches!(
            config.table_cache_type,
            sail_common::config::CacheType::Global
        ) {
            let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
            if let Some(size) = config.table_cache_size.filter(|&s| s > 0) {
                builder = builder.max_capacity(size as u64);
            }
            if let Some(ttl) = config.table_cache_ttl_secs.filter(|&t| t > 0) {
                builder = builder.time_to_live(Duration::from_secs(ttl));
            }
            Some(builder.build())
        } else {
            None
        };

        let view_cache = if matches!(
            config.view_cache_type,
            sail_common::config::CacheType::Global
        ) {
            let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
            if let Some(size) = config.view_cache_size.filter(|&s| s > 0) {
                builder = builder.max_capacity(size as u64);
            }
            if let Some(ttl) = config.view_cache_ttl_secs.filter(|&t| t > 0) {
                builder = builder.time_to_live(Duration::from_secs(ttl));
            }
            Some(builder.build())
        } else {
            None
        };

        Self {
            database_cache,
            table_cache,
            view_cache,
        }
    }
}

#[async_trait::async_trait]
impl<P: CatalogProvider + ?Sized + 'static> CatalogProvider for CachingCatalogProvider<P> {
    fn get_name(&self) -> &str {
        self.inner.get_name()
    }

    fn default_namespace(&self) -> Namespace {
        self.inner.default_namespace()
    }

    fn canonical_namespace(&self, database: &Namespace) -> Namespace {
        self.inner.canonical_namespace(database)
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let status = self.inner.create_database(database, options).await?;
        if let Some(c) = self.database_cache.as_ref() {
            let c: &Cache<Option<Namespace>, Vec<DatabaseStatus>> = c;
            c.invalidate_all();
        }
        Ok(status)
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        self.inner.get_database(database).await
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        if let Some(c) = self.database_cache.as_ref() {
            let c: &Cache<Option<Namespace>, Vec<DatabaseStatus>> = c;
            let key = prefix.cloned();
            log::debug!("CachingCatalogProvider::list_databases(prefix={:?})", key);
            if let Some(v) = c.get(&key).await {
                return Ok(v);
            }
            let v = self.inner.list_databases(prefix).await?;
            c.insert(key, v.clone()).await;
            Ok(v)
        } else {
            self.inner.list_databases(prefix).await
        }
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let cascade = options.cascade;
        self.inner.drop_database(database, options).await?;
        if let Some(c) = self.database_cache.as_ref() {
            let c: &Cache<Option<Namespace>, Vec<DatabaseStatus>> = c;
            c.invalidate_all();
        }
        let key = self.namespace_cache_key(database);
        if let Some(c) = self.table_cache.as_ref() {
            if cascade {
                c.invalidate_all();
            } else {
                c.invalidate(&key).await;
            }
        }
        if let Some(c) = self.view_cache.as_ref() {
            if cascade {
                c.invalidate_all();
            } else {
                c.invalidate(&key).await;
            }
        }
        Ok(())
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.database_cache.clone();
        let database = database.clone();
        tokio::spawn(async move {
            let result = inner.alter_database(&database, options).await;
            // A strict UNSET can return `InvalidArgument` after removing some keys if a
            // concurrent writer deleted another requested key between pre-validation and POST.
            if matches!(
                result,
                Ok(())
                    | Err(CatalogError::CommitStateUnknown(_))
                    | Err(CatalogError::External(_))
                    | Err(CatalogError::InvalidArgument(_))
            ) && let Some(cache) = cache
            {
                cache.invalidate_all();
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner.create_table(&database, &table, options).await;
            if matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn create_table_with_credentials(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner
                .create_table_with_credentials(&database, &table, options)
                .await;
            if matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn publish_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        request: PublishIcebergTableRequest,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner
                .publish_iceberg_table(&database, &table, request)
                .await;
            if let Some(cache) = cache {
                cache.invalidate(&cache_key).await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn register_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
        metadata_file: &str,
    ) -> CatalogResult<Option<RegisteredIcebergSnapshot>> {
        let result = self
            .inner
            .register_iceberg_table(database, table, metadata_file)
            .await;
        if let Some(cache) = &self.table_cache {
            cache.invalidate(&self.namespace_cache_key(database)).await;
        }
        result
    }

    async fn unregister_iceberg_table(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<UnregisteredIcebergTable> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner.unregister_iceberg_table(&database, &table).await;
            if matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn register_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let result = self
            .inner
            .register_staged_delta_table(database, table, request)
            .await;
        if let Some(cache) = &self.table_cache {
            cache.invalidate(&self.namespace_cache_key(database)).await;
        }
        result
    }

    async fn prepare_delta_in_place_replace(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        self.inner
            .prepare_delta_in_place_replace(database, table, request)
            .await
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        self.inner
            .stage_table_replacement(database, table, options)
            .await
    }

    async fn publish_table_replacement(
        &self,
        replacement: sail_common_datafusion::catalog::TableReplacement,
        publication: crate::provider::TablePublication,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        // Cache invalidation is part of cancellation-safe finalization too.
        tokio::spawn(async move {
            let result = inner
                .publish_table_replacement(replacement, publication)
                .await;
            if let Some(cache) = cache {
                cache.invalidate_all();
            }
            result
        })
        .await
        .map_err(|error| CatalogError::Internal(error.to_string()))?
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        self.inner.create_table_metadata_requirement(options)
    }

    fn is_session_local(&self) -> bool {
        self.inner.is_session_local()
    }

    async fn reserve_managed_table_location(
        &self,
        database: &Namespace,
        table: &str,
        location: &str,
        local_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<sail_common_datafusion::catalog::ManagedLocationReservation>> {
        self.inner
            .reserve_managed_table_location(database, table, location, local_dir, reserve)
            .await
    }

    fn case_insensitive_identifiers(&self) -> bool {
        self.inner.case_insensitive_identifiers()
    }

    fn vended_credentials_enabled(&self) -> bool {
        self.inner.vended_credentials_enabled()
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        self.inner.lakehouse_capabilities()
    }

    async fn get_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
        self.inner
            .get_lakehouse_table(database, table, request)
            .await
    }

    async fn resolve_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        status: &TableStatus,
        request: ResolveLakehouseTableRequest,
    ) -> CatalogResult<LakehouseResolvedTable> {
        self.inner
            .resolve_lakehouse_table(database, table, status, request)
            .await
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        self.inner
            .plan_lakehouse_create(database, table, request)
            .await
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        self.inner
            .begin_table_access(database, table, request)
            .await
    }

    async fn get_table_storage_credentials(
        &self,
        database: &Namespace,
        table: &str,
        request: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        self.inner
            .get_table_storage_credentials(database, table, request)
            .await
    }

    async fn plan_lakehouse_scan(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseScanPlanningRequest,
    ) -> CatalogResult<LakehouseScanPlanningResponse> {
        self.inner
            .plan_lakehouse_scan(database, table, request)
            .await
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let outcome = inner
                .commit_lakehouse_table(&database, &table, request)
                .await;
            // Unknown outcomes may also have changed the authoritative table.
            if let Some(cache) = cache {
                cache.invalidate(&cache_key).await;
            }
            outcome
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn commit_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        commit: DeltaCatalogCommit,
    ) -> CatalogResult<DeltaCommitOutcome> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let outcome = inner.commit_delta_table(&database, &table, commit).await;
            // Unknown outcomes may also have changed the authoritative table.
            if let Some(cache) = cache {
                cache.invalidate(&cache_key).await;
            }
            outcome
        })
        .await
        .unwrap_or_else(|error| Ok(DeltaCommitOutcome::Unknown(error.to_string())))
    }

    async fn get_delta_ratified_commits(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaRatifiedCommitRequest,
    ) -> CatalogResult<DeltaRatifiedCommitResponse> {
        self.inner
            .get_delta_ratified_commits(database, table, request)
            .await
    }

    async fn sync_delta_table_metadata(
        &self,
        database: &Namespace,
        table: &str,
        sync: DeltaCatalogMetadataSync,
    ) -> CatalogResult<bool> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner
                .sync_delta_table_metadata(&database, &table, sync)
                .await;
            if let Some(cache) = cache {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| {
            CatalogError::External(format!(
                "Failed to execute sync_delta_table_metadata: {error}"
            ))
        })?
    }

    fn tracks_file_partitions(&self) -> bool {
        self.inner.tracks_file_partitions()
    }

    async fn list_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<super::CatalogFilePartition>>> {
        self.inner
            .list_file_partitions(database, table, partition_values)
            .await
    }

    async fn list_file_partition_values(
        &self,
        database: &Namespace,
        table: &str,
        partition_columns: &[Field],
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<Vec<String>>>> {
        self.inner
            .list_file_partition_values(database, table, partition_columns, partition_values)
            .await
    }

    async fn create_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<super::CreateFilePartitionOptions>,
        if_not_exists: bool,
        expected_table: Option<CreateTableOptions>,
    ) -> CatalogResult<()> {
        self.inner
            .create_file_partitions(database, table, partitions, if_not_exists, expected_table)
            .await
    }

    async fn drop_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        self.inner
            .drop_file_partitions(database, table, partition_values, if_exists)
            .await
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.inner.get_table(database, table).await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        if let Some(c) = self.table_cache.as_ref() {
            let key = self.namespace_cache_key(database);
            let exact = self.inner.canonical_namespace(database);
            if let Some((namespace, v)) = c.get(&key).await
                && namespace == exact
            {
                return Ok(v);
            }
            // Serialize cache fills with rename invalidation for this namespace. An
            // in-flight listing must not repopulate the cache after the rename returns.
            c.entry(key)
                .and_try_compute_with(|entry| async move {
                    if entry.is_some_and(|e| e.value().0 == exact) {
                        Ok(Op::Nop)
                    } else {
                        self.inner
                            .list_tables(database)
                            .await
                            .map(|v| Op::Put((exact, v)))
                    }
                })
                .await?
                .into_entry()
                .map(|entry| entry.into_value().1)
                .ok_or_else(|| {
                    CatalogError::Internal("missing table listing after cache fill".into())
                })
        } else {
            self.inner.list_tables(database).await
        }
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner.drop_table(&database, &table, options).await;
            if matches!(result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    fn validate_alter_table(
        &self,
        format: Option<&str>,
        options: &AlterTableOptions,
    ) -> CatalogResult<()> {
        self.inner.validate_alter_table(format, options)
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let source_key = self.namespace_cache_key(database);
        let destination_key = self.namespace_cache_key(destination_database);
        let database = database.clone();
        let table = table.to_string();
        let destination_database = destination_database.clone();
        let destination_table = destination_table.to_string();
        tokio::spawn(async move {
            let result = inner
                .rename_table(&database, &table, &destination_database, &destination_table)
                .await;
            // A multi-step rename can temporarily expose both names even if the
            // provider subsequently rolls back and returns a definitive error.
            if !matches!(
                result,
                Err(CatalogError::AlreadyExists(..) | CatalogError::NotSupported(_))
            ) && let Some(cache) = cache
            {
                let destination = (destination_key != source_key).then_some(destination_key);
                for key in std::iter::once(source_key).chain(destination) {
                    cache
                        .entry(key)
                        .and_compute_with(|_| async { Op::Remove })
                        .await;
                }
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner.alter_table(&database, &table, options).await;
            if let Some(cache) = cache {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner
                .alter_table_with_schema(&database, &table, options, schema)
                .await;
            if let Some(cache) = cache {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.table_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let table = table.to_string();
        tokio::spawn(async move {
            let result = inner
                .alter_table_atomically(&database, &table, options)
                .await;
            if let Some(cache) = cache {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let cache = self.view_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let view = view.to_string();
        tokio::spawn(async move {
            let result = inner.create_view(&database, &view, options).await;
            if matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        self.inner.get_view(database, view).await
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        if let Some(c) = self.view_cache.as_ref() {
            let key = self.namespace_cache_key(database);
            let exact = self.inner.canonical_namespace(database);
            if let Some((namespace, v)) = c.get(&key).await
                && namespace == exact
            {
                return Ok(v);
            }
            c.entry(key)
                .and_try_compute_with(|entry| async move {
                    if entry.is_some_and(|e| e.value().0 == exact) {
                        Ok(Op::Nop)
                    } else {
                        self.inner
                            .list_views(database)
                            .await
                            .map(|v| Op::Put((exact, v)))
                    }
                })
                .await?
                .into_entry()
                .map(|entry| entry.into_value().1)
                .ok_or_else(|| {
                    CatalogError::Internal("missing view listing after cache fill".into())
                })
        } else {
            self.inner.list_views(database).await
        }
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.view_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let view = view.to_string();
        tokio::spawn(async move {
            let result = inner.drop_view(&database, &view, options).await;
            if matches!(result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn rename_view(
        &self,
        database: &Namespace,
        view: &str,
        destination_database: &Namespace,
        destination_view: &str,
    ) -> CatalogResult<()> {
        let inner = self.inner.clone();
        let cache = self.view_cache.clone();
        let source_key = self.namespace_cache_key(database);
        let destination_key = self.namespace_cache_key(destination_database);
        let database = database.clone();
        let view = view.to_string();
        let destination_database = destination_database.clone();
        let destination_view = destination_view.to_string();
        tokio::spawn(async move {
            let result = inner
                .rename_view(&database, &view, &destination_database, &destination_view)
                .await;
            if matches!(result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                let destination = (destination_key != source_key).then_some(destination_key);
                for key in std::iter::once(source_key).chain(destination) {
                    cache
                        .entry(key)
                        .and_compute_with(|_| async { Op::Remove })
                        .await;
                }
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }

    async fn register_iceberg_view(
        &self,
        database: &Namespace,
        view: &str,
        metadata_file: &str,
    ) -> CatalogResult<TableStatus> {
        let inner = self.inner.clone();
        let cache = self.view_cache.clone();
        let cache_key = self.namespace_cache_key(database);
        let database = database.clone();
        let view = view.to_string();
        let metadata_file = metadata_file.to_string();
        tokio::spawn(async move {
            let result = inner
                .register_iceberg_view(&database, &view, &metadata_file)
                .await;
            if matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)))
                && let Some(cache) = cache
            {
                cache
                    .entry(cache_key)
                    .and_compute_with(|_| async { Op::Remove })
                    .await;
            }
            result
        })
        .await
        .map_err(|error| CatalogError::CommitStateUnknown(error.to_string().into()))?
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus,
        LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
        MetadataPointerAuthority, ScanAuthority, TableKind, TableLifecycle, TableStatus,
    };
    use tokio::sync::Notify;

    use super::*;
    use crate::lakehouse::TableAccessPurpose;
    use crate::provider::{CreateDatabaseOptions, CreateTableOptions, Namespace};

    struct MockProvider {
        db_calls: AtomicUsize,
        table_calls: AtomicUsize,
        view_calls: AtomicUsize,
        access_calls: AtomicUsize,
        scan_calls: AtomicUsize,
        commit_calls: AtomicUsize,
        delta_commit_calls: AtomicUsize,
        delta_metadata_sync_calls: AtomicUsize,
        delta_metadata_sync_gate: Mutex<
            Option<(
                tokio::sync::oneshot::Sender<()>,
                tokio::sync::oneshot::Receiver<()>,
            )>,
        >,
        last_commit_format: Mutex<Option<String>>,
        create_with_creds_error: Mutex<Option<CatalogError>>,
        rename_error: Mutex<Option<CatalogError>>,
        listing_race: Option<(Notify, Notify)>,
        mutation_gate: Option<(Notify, Notify)>,
        alter_database_error: Mutex<Option<CatalogError>>,
        rename_view_error: Mutex<Option<CatalogError>>,
        register_view_error: Mutex<Option<CatalogError>>,
        unregister_table_error: Mutex<Option<CatalogError>>,
        blocking_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
        vended_credentials: bool,
        case_insensitive: bool,
        default_catalog_prefix: Option<String>,
    }

    impl MockProvider {
        fn new() -> Self {
            Self {
                db_calls: AtomicUsize::new(0),
                table_calls: AtomicUsize::new(0),
                view_calls: AtomicUsize::new(0),
                access_calls: AtomicUsize::new(0),
                scan_calls: AtomicUsize::new(0),
                commit_calls: AtomicUsize::new(0),
                delta_commit_calls: AtomicUsize::new(0),
                delta_metadata_sync_calls: AtomicUsize::new(0),
                delta_metadata_sync_gate: Mutex::new(None),
                last_commit_format: Mutex::new(None),
                create_with_creds_error: Mutex::new(None),
                rename_error: Mutex::new(None),
                listing_race: None,
                mutation_gate: None,
                alter_database_error: Mutex::new(None),
                rename_view_error: Mutex::new(None),
                register_view_error: Mutex::new(None),
                unregister_table_error: Mutex::new(None),
                blocking_gate: Mutex::new(None),
                vended_credentials: false,
                case_insensitive: false,
                default_catalog_prefix: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl CatalogProvider for MockProvider {
        fn get_name(&self) -> &str {
            "mock"
        }

        fn canonical_namespace(&self, database: &Namespace) -> Namespace {
            if let Some(prefix) = &self.default_catalog_prefix
                && database.tail.is_empty()
            {
                Namespace {
                    head: Arc::from(prefix.as_str()),
                    tail: vec![Arc::clone(&database.head)],
                }
            } else {
                database.clone()
            }
        }

        fn case_insensitive_identifiers(&self) -> bool {
            self.case_insensitive
        }

        fn vended_credentials_enabled(&self) -> bool {
            self.vended_credentials
        }

        fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
            vec![
                LakehouseCapability::TableAccessSessions,
                LakehouseCapability::CatalogCommit,
                LakehouseCapability::DeltaRatifiedCommits,
            ]
        }

        async fn create_database(
            &self,
            database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            Ok(DatabaseStatus {
                catalog: "cat".to_string(),
                database: database.clone().into(),
                comment: None,
                location: None,
                properties: vec![],
            })
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            Ok(DatabaseStatus {
                catalog: "cat".to_string(),
                database: database.clone().into(),
                comment: None,
                location: None,
                properties: vec![],
            })
        }

        async fn list_databases(
            &self,
            _prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            self.db_calls.fetch_add(1, Ordering::SeqCst);
            Ok(vec![DatabaseStatus {
                catalog: "cat".to_string(),
                database: vec!["db1".to_string()],
                comment: None,
                location: None,
                properties: vec![],
            }])
        }

        async fn drop_database(
            &self,
            _database: &Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            Ok(())
        }

        async fn alter_database(
            &self,
            _database: &Namespace,
            _options: AlterDatabaseOptions,
        ) -> CatalogResult<()> {
            let gate = self.blocking_gate.lock().unwrap().clone();
            if let Some((started, proceed)) = gate {
                started.notify_one();
                proceed.notified().await;
            }
            if let Some(err) = self.alter_database_error.lock().unwrap().take() {
                return Err(err);
            }
            Ok(())
        }

        async fn create_table(
            &self,
            database: &Namespace,
            table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            if let Some((entered, release)) = &self.mutation_gate {
                entered.notify_one();
                release.notified().await;
            }
            Ok(TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "parquet".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
                catalog_metadata: vec![],
            })
        }

        async fn create_table_with_credentials(
            &self,
            database: &Namespace,
            table: &str,
            options: CreateTableOptions,
        ) -> CatalogResult<(TableStatus, TableStorageCredentialsUpdate)> {
            if let Some(err) = self.create_with_creds_error.lock().unwrap().take() {
                return Err(err);
            }
            let status = self.create_table(database, table, options).await?;
            Ok((status, TableStorageCredentialsUpdate::NotLoaded))
        }

        async fn begin_table_access(
            &self,
            _database: &Namespace,
            _table: &str,
            request: BeginTableAccessRequest,
        ) -> CatalogResult<TableAccessSession> {
            self.access_calls.fetch_add(1, Ordering::SeqCst);
            Ok(TableAccessSession {
                reference: sail_common_datafusion::catalog::TableAccessSessionRef {
                    fingerprint: format!("{:?}", request.purpose),
                },
                capability_fingerprint: request.context.capability_fingerprint.clone(),
                context: request.context,
                expires_at_ms: Some(123),
                credential_scope: Some("test-scope".to_string()),
                initial_credentials: TableStorageCredentialsUpdate::NotLoaded,
            })
        }

        async fn plan_lakehouse_scan(
            &self,
            _database: &Namespace,
            _table: &str,
            request: LakehouseScanPlanningRequest,
        ) -> CatalogResult<LakehouseScanPlanningResponse> {
            self.scan_calls.fetch_add(1, Ordering::SeqCst);
            Ok(LakehouseScanPlanningResponse {
                authority: request.context.scan,
                files: Some(request.filters),
                residual_filter: None,
                payload: Some(serde_json::json!({
                    "projection": request.projection,
                    "limit": request.limit,
                })),
            })
        }

        async fn commit_lakehouse_table(
            &self,
            _database: &Namespace,
            _table: &str,
            request: LakehouseCommitRequest,
        ) -> CatalogResult<LakehouseCommitOutcome> {
            self.commit_calls.fetch_add(1, Ordering::SeqCst);
            *self.last_commit_format.lock().unwrap() = Some(request.format.clone());
            Ok(LakehouseCommitOutcome::Committed {
                context: request.context,
                payload: request.payload,
            })
        }

        async fn get_delta_ratified_commits(
            &self,
            _database: &Namespace,
            _table: &str,
            request: DeltaRatifiedCommitRequest,
        ) -> CatalogResult<DeltaRatifiedCommitResponse> {
            self.delta_commit_calls.fetch_add(1, Ordering::SeqCst);
            Ok(DeltaRatifiedCommitResponse {
                latest_table_version: request.start_version,
                commits: vec![],
            })
        }

        async fn sync_delta_table_metadata(
            &self,
            _database: &Namespace,
            _table: &str,
            _sync: DeltaCatalogMetadataSync,
        ) -> CatalogResult<bool> {
            let gate = self.delta_metadata_sync_gate.lock().unwrap().take();
            if let Some((started_tx, release_rx)) = gate {
                let _ = started_tx.send(());
                let _ = release_rx.await;
            }
            self.delta_metadata_sync_calls
                .fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }

        async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
            Ok(TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: table.to_string(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "parquet".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
                catalog_metadata: vec![],
            })
        }

        async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            if self.table_calls.fetch_add(1, Ordering::SeqCst) == 0
                && let Some((listing_started, renamed)) = &self.listing_race
            {
                listing_started.notify_one();
                renamed.notified().await;
            }
            Ok(vec![TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: "t1".to_string(),
                kind: TableKind::Table {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: None,
                    format: "parquet".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    properties: vec![],
                    is_external: false,
                },
                catalog_metadata: vec![],
            }])
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            if let Some((entered, release)) = &self.mutation_gate {
                entered.notify_one();
                release.notified().await;
            }
            Ok(())
        }

        async fn rename_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _destination_database: &Namespace,
            _destination_table: &str,
        ) -> CatalogResult<()> {
            if let Some((_, renamed)) = &self.listing_race {
                renamed.notify_one();
            }
            if let Some(err) = self.rename_error.lock().unwrap().take() {
                return Err(err);
            }
            Ok(())
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            if let Some((entered, release)) = &self.mutation_gate {
                entered.notify_one();
                release.notified().await;
            }
            Ok(())
        }

        async fn create_view(
            &self,
            database: &Namespace,
            view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            if let Some((entered, release)) = &self.mutation_gate {
                entered.notify_one();
                release.notified().await;
            }
            Ok(TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: view.to_string(),
                kind: TableKind::View {
                    resolution_context: None,
                    definition: "SELECT 1".to_string(),
                    columns: vec![],
                    comment: None,
                    properties: vec![],
                },
                catalog_metadata: vec![],
            })
        }

        async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
            Ok(TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: view.to_string(),
                kind: TableKind::View {
                    resolution_context: None,
                    definition: "SELECT 1".to_string(),
                    columns: vec![],
                    comment: None,
                    properties: vec![],
                },
                catalog_metadata: vec![],
            })
        }

        async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            self.view_calls.fetch_add(1, Ordering::SeqCst);
            Ok(vec![TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: "v1".to_string(),
                kind: TableKind::View {
                    resolution_context: None,
                    definition: "SELECT 1".to_string(),
                    columns: vec![],
                    comment: None,
                    properties: vec![],
                },
                catalog_metadata: vec![],
            }])
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            if let Some((entered, release)) = &self.mutation_gate {
                entered.notify_one();
                release.notified().await;
            }
            Ok(())
        }

        async fn rename_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _destination_database: &Namespace,
            _destination_view: &str,
        ) -> CatalogResult<()> {
            let gate = self.blocking_gate.lock().unwrap().clone();
            if let Some((started, proceed)) = gate {
                started.notify_one();
                proceed.notified().await;
            }
            if let Some(err) = self.rename_view_error.lock().unwrap().take() {
                return Err(err);
            }
            Ok(())
        }

        async fn register_iceberg_view(
            &self,
            database: &Namespace,
            view: &str,
            _metadata_file: &str,
        ) -> CatalogResult<TableStatus> {
            let gate = self.blocking_gate.lock().unwrap().clone();
            if let Some((started, proceed)) = gate {
                started.notify_one();
                proceed.notified().await;
            }
            if let Some(err) = self.register_view_error.lock().unwrap().take() {
                return Err(err);
            }
            Ok(TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: view.to_string(),
                kind: TableKind::View {
                    resolution_context: None,
                    definition: "SELECT 1".to_string(),
                    columns: vec![],
                    comment: None,
                    properties: vec![],
                },
                catalog_metadata: vec![],
            })
        }

        async fn unregister_iceberg_table(
            &self,
            _database: &Namespace,
            _table: &str,
        ) -> CatalogResult<UnregisteredIcebergTable> {
            let gate = self.blocking_gate.lock().unwrap().clone();
            if let Some((started, proceed)) = gate {
                started.notify_one();
                proceed.notified().await;
            }
            if let Some(err) = self.unregister_table_error.lock().unwrap().take() {
                return Err(err);
            }
            Ok(UnregisteredIcebergTable {
                metadata_location: "s3://bucket/meta.json".to_string(),
                current_snapshot_id: Some(1),
            })
        }
    }

    fn mock_provider() -> Arc<MockProvider> {
        Arc::new(MockProvider::new())
    }

    fn test_lakehouse_context() -> LakehouseExecutionContext {
        LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("mock".to_string()),
            vec!["cat".to_string(), "db1".to_string(), "t1".to_string()],
            CatalogTableIdentity {
                table_id: Some("table-id".to_string()),
                table_uri: Some("file:///tmp/table".to_string()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            },
            ScanAuthority::ClientLakeSource,
        )
    }

    #[tokio::test]
    async fn test_caching_behavior() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            database_cache_type: sail_common::config::CacheType::Session,
            database_cache_size: Some(10),
            database_cache_ttl_secs: Some(60),
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            view_cache_type: sail_common::config::CacheType::Session,
            view_cache_size: Some(10),
            view_cache_ttl_secs: Some(60),
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);

        // First call - should hit mock
        let dbs = provider.list_databases(None).await.unwrap();
        assert_eq!(dbs.len(), 1);
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 1);

        // Second call - should hit cache
        let dbs = provider.list_databases(None).await.unwrap();
        assert_eq!(dbs.len(), 1);
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 1);

        // First table call - should hit mock
        let ns = Namespace::try_from(vec!["db1"]).unwrap();
        let tables = provider.list_tables(&ns).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        // Second table call - should hit cache
        let tables = provider.list_tables(&ns).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        // First view call - should hit mock
        let views = provider.list_views(&ns).await.unwrap();
        assert_eq!(views.len(), 1);
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 1);

        // Second view call - should hit cache
        let views = provider.list_views(&ns).await.unwrap();
        assert_eq!(views.len(), 1);
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 1);

        // Invalidate cache via create_table
        let options = CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: crate::provider::CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };
        provider.create_table(&ns, "t2", options).await.unwrap();

        // Third table call - should hit mock again
        let tables = provider.list_tables(&ns).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);

        // Invalidate view cache via create_view
        let view_options = CreateViewOptions {
            resolution_context: None,
            columns: vec![],
            definition: "SELECT 1".to_string(),
            if_not_exists: false,
            replace: false,
            comment: None,
            properties: vec![],
        };
        provider.create_view(&ns, "v2", view_options).await.unwrap();

        // Third view call - should hit mock again
        let views = provider.list_views(&ns).await.unwrap();
        assert_eq!(views.len(), 1);
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 2);

        // Test get methods (direct pass-through)
        provider.get_database(&ns).await.unwrap();
        // Call get_table and get_view as well to exercise the wrapper pass-through paths.
        let _ = provider.get_table(&ns, "t1").await;
        let _ = provider.get_view(&ns, "v1").await;

        // Test alter table invalidation
        provider
            .alter_table(
                &ns,
                "t1",
                AlterTableOptions::SetTableProperties { properties: vec![] },
            )
            .await
            .unwrap();
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 3);

        // Test drop table invalidation
        provider
            .drop_table(
                &ns,
                "t1",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await
            .unwrap();
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 4);

        // Test drop view invalidation
        provider
            .drop_view(&ns, "v1", DropViewOptions { if_exists: false })
            .await
            .unwrap();
        let _ = provider.list_views(&ns).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 3);

        // Test drop database invalidation (invalidates all)
        provider
            .drop_database(
                &ns,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: false,
                },
            )
            .await
            .unwrap();
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 2);
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 5);
        let _ = provider.list_views(&ns).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn test_catalog_cache_manager() {
        let manager = CatalogCacheManager::new();
        let name = "test_catalog".to_string();

        // Initially no cache
        assert!(manager.get_cache(&name).unwrap().is_none());

        let config = CatalogCacheConfig {
            database_cache_type: sail_common::config::CacheType::Session,
            table_cache_type: sail_common::config::CacheType::Session,
            ..Default::default()
        };
        // Use a dummy provider to get a bundle
        let mock = mock_provider();
        let provider = CachingCatalogProvider::new(mock, config, None);
        let bundle = provider.get_cache_bundle();

        manager.set_cache(name.clone(), bundle).unwrap();

        // Now cache should exist
        let retrieved = manager.get_cache(&name).unwrap();
        assert!(retrieved.is_some());
        let bundle = retrieved.unwrap();
        assert!(bundle.database_cache.is_some());
        assert!(bundle.table_cache.is_some());
    }
    #[tokio::test]
    async fn test_cache_config_normalization() {
        let mock = mock_provider();
        // Config with 0 values - should be treated as unbounded
        let config = CatalogCacheConfig {
            database_cache_type: sail_common::config::CacheType::Session,
            database_cache_size: Some(0),
            database_cache_ttl_secs: Some(0),
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(0),
            table_cache_ttl_secs: Some(0),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);

        // Verification: if it was treated as max_capacity(0), it wouldn't cache anything.
        // We can't easily inspect the internal Moka cache settings, but we can verify behavior.

        // First call
        provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 1);

        // Second call - should hit cache (meaning max_capacity(0) was NOT applied)
        provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_lakehouse_methods_forward_and_commit_invalidates_table_cache() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        assert!(!provider.vended_credentials_enabled());
        let enabled_provider = CachingCatalogProvider::new(
            Arc::new(MockProvider {
                vended_credentials: true,
                ..MockProvider::new()
            }),
            CatalogCacheConfig::default(),
            None,
        );
        assert!(enabled_provider.vended_credentials_enabled());
        let ns = Namespace::try_from(vec!["db1"]).unwrap();
        let context = test_lakehouse_context();

        let tables = provider.list_tables(&ns).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        let access = provider
            .begin_table_access(
                &ns,
                "t1",
                BeginTableAccessRequest {
                    context: context.clone(),
                    purpose: TableAccessPurpose::DataRead,
                },
            )
            .await
            .unwrap();
        assert_eq!(access.context, context);
        assert_eq!(access.reference.fingerprint, "DataRead");
        assert_eq!(mock.access_calls.load(Ordering::SeqCst), 1);

        let scan = provider
            .plan_lakehouse_scan(
                &ns,
                "t1",
                LakehouseScanPlanningRequest {
                    context: context.clone(),
                    filters: vec![serde_json::json!({"op": "always_true"})],
                    projection: Some(vec!["id".to_string()]),
                    limit: Some(5),
                },
            )
            .await
            .unwrap();
        assert_eq!(scan.authority, ScanAuthority::ClientLakeSource);
        assert_eq!(mock.scan_calls.load(Ordering::SeqCst), 1);

        let delta_commits = provider
            .get_delta_ratified_commits(
                &ns,
                "t1",
                DeltaRatifiedCommitRequest {
                    context: context.clone(),
                    start_version: 7,
                    end_version: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(delta_commits.latest_table_version, 7);
        assert_eq!(mock.delta_commit_calls.load(Ordering::SeqCst), 1);

        let outcome = provider
            .commit_lakehouse_table(
                &ns,
                "t1",
                LakehouseCommitRequest {
                    context: context.clone(),
                    format: "delta".to_string(),
                    requirements: vec![],
                    updates: vec![],
                    payload: Some(serde_json::json!({"ok": true})),
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, LakehouseCommitOutcome::Committed { .. }));
        assert_eq!(mock.commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            mock.last_commit_format.lock().unwrap().as_deref(),
            Some("delta")
        );

        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_create_table_with_credentials_invalidates_only_on_ok_or_unknown() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db1"]).unwrap();
        let options = CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: crate::provider::CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };

        // Prime cache
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        // Definitive rejection (AlreadyExists) must NOT invalidate cache
        *mock.create_with_creds_error.lock().unwrap() = Some(CatalogError::AlreadyExists(
            crate::error::CatalogObject::Table,
            "t1".to_string(),
        ));
        let err = provider
            .create_table_with_credentials(&ns, "t1", options.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::AlreadyExists(_, _)));
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        // Indeterminate outcome (CommitStateUnknown) MUST invalidate cache
        *mock.create_with_creds_error.lock().unwrap() = Some(CatalogError::CommitStateUnknown(
            "timeout".to_string().into(),
        ));
        let err = provider
            .create_table_with_credentials(&ns, "t1", options.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);

        // Success MUST invalidate cache
        provider
            .create_table_with_credentials(&ns, "t2", options)
            .await
            .unwrap();
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_sync_delta_table_metadata_invalidates_table_cache() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db1"]).unwrap();

        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        let handled = provider
            .sync_delta_table_metadata(&ns, "t1", DeltaCatalogMetadataSync::default())
            .await
            .unwrap();
        assert!(handled);
        assert_eq!(mock.delta_metadata_sync_calls.load(Ordering::SeqCst), 1);

        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_sync_delta_table_metadata_invalidates_table_cache_when_cancelled() {
        let mock = mock_provider();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *mock.delta_metadata_sync_gate.lock().unwrap() = Some((started_tx, release_rx));
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = Arc::new(CachingCatalogProvider::new(mock.clone(), config, None));
        let ns = Namespace::try_from(vec!["db1"]).unwrap();

        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        let caller = {
            let provider = Arc::clone(&provider);
            let ns = ns.clone();
            tokio::spawn(async move {
                provider
                    .sync_delta_table_metadata(&ns, "t1", DeltaCatalogMetadataSync::default())
                    .await
            })
        };
        started_rx.await.unwrap();
        caller.abort();
        let _ = caller.await;

        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while provider
                .table_cache
                .as_ref()
                .unwrap()
                .get(&provider.namespace_cache_key(&ns))
                .await
                .is_some()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        assert_eq!(mock.delta_metadata_sync_calls.load(Ordering::SeqCst), 1);
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn rename_waits_for_in_flight_listing_before_invalidating() {
        let mock = Arc::new(MockProvider {
            listing_race: Some((Notify::new(), Notify::new())),
            ..MockProvider::new()
        });
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db"]).unwrap();

        let (listing, rename) = tokio::join!(provider.list_tables(&ns), async {
            let (listing_started, _) = mock.listing_race.as_ref().unwrap();
            listing_started.notified().await;
            provider.rename_table(&ns, "t1", &ns, "t2").await
        });
        listing.unwrap();
        rename.unwrap();
        provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_rename_table_invalidates_canonical_case_insensitive_cache() {
        let mock = Arc::new(MockProvider {
            case_insensitive: true,
            default_catalog_prefix: Some("main".to_string()),
            ..MockProvider::new()
        });
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let short_ns = Namespace::try_from(vec!["db1"]).unwrap();
        let canonical_upper_ns = Namespace::try_from(vec!["MAIN", "DB1"]).unwrap();

        // Distinct case variants must not share results, even if mutations evict both.
        let upper = provider.list_tables(&canonical_upper_ns).await.unwrap();
        let lower = provider.list_tables(&short_ns).await.unwrap();
        assert_eq!(upper[0].database, ["MAIN", "DB1"]);
        assert_eq!(lower[0].database, ["db1"]);
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);

        // Definitive failure (AlreadyExists) preserves cached table listing.
        *mock.rename_error.lock().unwrap() = Some(CatalogError::AlreadyExists(
            crate::error::CatalogObject::Table,
            "t2".to_string(),
        ));
        let err = provider
            .rename_table(&canonical_upper_ns, "t1", &canonical_upper_ns, "t2")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::AlreadyExists(_, _)));
        let _ = provider.list_tables(&short_ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);

        // CommitStateUnknown invalidates cache across short/canonical namespace aliases.
        *mock.rename_error.lock().unwrap() = Some(CatalogError::CommitStateUnknown(
            "lost reply".to_string().into(),
        ));
        let err = provider
            .rename_table(&canonical_upper_ns, "t1", &canonical_upper_ns, "t2")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_tables(&short_ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 3);

        // A listing populated during a failed multi-step rename can contain
        // the destination that the provider subsequently rolls back.
        *mock.rename_error.lock().unwrap() =
            Some(CatalogError::Forbidden("source deletion denied".into()));
        let err = provider
            .rename_table(&canonical_upper_ns, "t1", &canonical_upper_ns, "t2")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Forbidden(_)));
        let _ = provider.list_tables(&short_ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 4);

        // Success invalidates cache across aliases.
        provider
            .rename_table(&canonical_upper_ns, "t1", &canonical_upper_ns, "t2")
            .await
            .unwrap();
        let _ = provider.list_tables(&short_ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn cancelled_table_and_view_mutations_still_invalidate_caches() {
        let mock = Arc::new(MockProvider {
            mutation_gate: Some((Notify::new(), Notify::new())),
            ..MockProvider::new()
        });
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            view_cache_type: sail_common::config::CacheType::Session,
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db"]).unwrap();

        // Helper to warm table_cache, start a mutation, cancel it at the gate, release, and
        // verify table_cache is invalidated once the spawned task completes.
        let mut expected_table_calls = 0usize;
        let create_opts = CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: None,
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: crate::provider::CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };

        for op in ["drop_table", "create_table", "alter_table"] {
            provider.list_tables(&ns).await.unwrap();
            expected_table_calls += 1;
            assert_eq!(
                mock.table_calls.load(Ordering::SeqCst),
                expected_table_calls
            );

            {
                let (entered, _) = mock.mutation_gate.as_ref().unwrap();
                match op {
                    "drop_table" => {
                        let fut = provider.drop_table(
                            &ns,
                            "t1",
                            DropTableOptions {
                                if_exists: false,
                                purge: false,
                            },
                        );
                        tokio::pin!(fut);
                        tokio::select! {
                            res = &mut fut => panic!("drop_table should wait at gate: {res:?}"),
                            _ = entered.notified() => {}
                        }
                    }
                    "create_table" => {
                        let fut = provider.create_table(&ns, "t2", create_opts.clone());
                        tokio::pin!(fut);
                        tokio::select! {
                            res = &mut fut => panic!("create_table should wait at gate: {res:?}"),
                            _ = entered.notified() => {}
                        }
                    }
                    "alter_table" => {
                        let fut = provider.alter_table(
                            &ns,
                            "t1",
                            AlterTableOptions::SetTableProperties { properties: vec![] },
                        );
                        tokio::pin!(fut);
                        tokio::select! {
                            res = &mut fut => panic!("alter_table should wait at gate: {res:?}"),
                            _ = entered.notified() => {}
                        }
                    }
                    _ => unreachable!(),
                }
            }

            let (_, release) = mock.mutation_gate.as_ref().unwrap();
            release.notify_one();
            // Yield until the spawned invalidation completes and clears the cached listing.
            let mut invalidated = false;
            for _ in 0..50 {
                tokio::task::yield_now().await;
                if provider
                    .table_cache
                    .as_ref()
                    .unwrap()
                    .get(&provider.namespace_cache_key(&ns))
                    .await
                    .is_none()
                {
                    invalidated = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert!(
                invalidated,
                "{op} must invalidate table_cache after cancellation"
            );
        }

        // Verify cancelled create_view and drop_view invalidate view_cache.
        let mut expected_view_calls = 0usize;
        for op in ["create_view", "drop_view"] {
            provider.list_views(&ns).await.unwrap();
            expected_view_calls += 1;
            assert_eq!(mock.view_calls.load(Ordering::SeqCst), expected_view_calls);

            {
                let (entered, _) = mock.mutation_gate.as_ref().unwrap();
                match op {
                    "create_view" => {
                        let fut = provider.create_view(
                            &ns,
                            "v2",
                            CreateViewOptions {
                                resolution_context: None,
                                columns: vec![],
                                definition: "SELECT 1".to_string(),
                                if_not_exists: false,
                                replace: false,
                                comment: None,
                                properties: vec![],
                            },
                        );
                        tokio::pin!(fut);
                        tokio::select! {
                            res = &mut fut => panic!("create_view should wait at gate: {res:?}"),
                            _ = entered.notified() => {}
                        }
                    }
                    "drop_view" => {
                        let fut =
                            provider.drop_view(&ns, "v1", DropViewOptions { if_exists: false });
                        tokio::pin!(fut);
                        tokio::select! {
                            res = &mut fut => panic!("drop_view should wait at gate: {res:?}"),
                            _ = entered.notified() => {}
                        }
                    }
                    _ => unreachable!(),
                }
            }

            let (_, release) = mock.mutation_gate.as_ref().unwrap();
            release.notify_one();
            let mut invalidated = false;
            for _ in 0..50 {
                tokio::task::yield_now().await;
                if provider
                    .view_cache
                    .as_ref()
                    .unwrap()
                    .get(&provider.namespace_cache_key(&ns))
                    .await
                    .is_none()
                {
                    invalidated = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert!(
                invalidated,
                "{op} must invalidate view_cache after cancellation"
            );
        }
    }

    #[tokio::test]
    async fn test_rename_view_invalidates_both_namespaces_on_ok_unknown_and_cancel() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            view_cache_type: sail_common::config::CacheType::Session,
            view_cache_size: Some(10),
            view_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let src = Namespace::try_from(vec!["db1"]).unwrap();
        let dst = Namespace::try_from(vec!["db2"]).unwrap();

        // Prime both caches.
        let _ = provider.list_views(&src).await.unwrap();
        let _ = provider.list_views(&dst).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 2);

        // Definitive error (NotFound) must NOT invalidate either cache.
        *mock.rename_view_error.lock().unwrap() = Some(CatalogError::NotFound(
            crate::error::CatalogObject::View,
            "db1.v1".to_string(),
        ));
        let err = provider
            .rename_view(&src, "v1", &dst, "v2")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotFound(_, _)));
        let _ = provider.list_views(&src).await.unwrap();
        let _ = provider.list_views(&dst).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 2);

        // CommitStateUnknown MUST invalidate both source and destination caches.
        *mock.rename_view_error.lock().unwrap() = Some(CatalogError::CommitStateUnknown(
            "HTTP 503".to_string().into(),
        ));
        let err = provider
            .rename_view(&src, "v1", &dst, "v2")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_views(&src).await.unwrap();
        let _ = provider.list_views(&dst).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 4);

        // Ok(()) MUST invalidate both source and destination caches.
        provider.rename_view(&src, "v1", &dst, "v2").await.unwrap();
        let _ = provider.list_views(&src).await.unwrap();
        let _ = provider.list_views(&dst).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 6);

        // Cancellation mid-flight MUST still invalidate both caches when the spawned task finishes.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        *mock.blocking_gate.lock().unwrap() = Some((Arc::clone(&started), Arc::clone(&proceed)));
        let mut fut = Box::pin(provider.rename_view(&src, "v1", &dst, "v2"));
        tokio::select! {
            _ = &mut fut => panic!("unexpected early completion"),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        // Wait briefly for the spawned task to finish invalidating both caches.
        let baseline = mock.view_calls.load(Ordering::SeqCst);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let _ = provider.list_views(&src).await.unwrap();
                    let _ = provider.list_views(&dst).await.unwrap();
                    if mock.view_calls.load(Ordering::SeqCst) >= baseline + 2 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok(),
            "rename_view cancellation should still invalidate both view caches"
        );
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), baseline + 2);
    }

    #[tokio::test]
    async fn test_unregister_iceberg_table_invalidates_on_ok_unknown_and_cancel() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db1"]).unwrap();

        // Prime cache.
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        // Definitive error must NOT invalidate cache.
        *mock.unregister_table_error.lock().unwrap() = Some(CatalogError::NotFound(
            crate::error::CatalogObject::Table,
            "db1.t1".to_string(),
        ));
        let err = provider
            .unregister_iceberg_table(&ns, "t1")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotFound(_, _)));
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        // CommitStateUnknown MUST invalidate cache.
        *mock.unregister_table_error.lock().unwrap() = Some(CatalogError::CommitStateUnknown(
            "timeout".to_string().into(),
        ));
        let err = provider
            .unregister_iceberg_table(&ns, "t1")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);

        // Cancellation mid-flight MUST still invalidate table_cache once inner completes.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        *mock.blocking_gate.lock().unwrap() = Some((Arc::clone(&started), Arc::clone(&proceed)));
        let mut fut = Box::pin(provider.unregister_iceberg_table(&ns, "t1"));
        tokio::select! {
            _ = &mut fut => panic!("unexpected early completion"),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let before = mock.table_calls.load(Ordering::SeqCst);
                    let _ = provider.list_tables(&ns).await.unwrap();
                    if mock.table_calls.load(Ordering::SeqCst) == before + 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok(),
            "unregister_iceberg_table cancellation should still invalidate table cache"
        );
    }

    #[tokio::test]
    async fn test_register_iceberg_view_invalidates_on_ok_unknown_and_cancel() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            view_cache_type: sail_common::config::CacheType::Session,
            view_cache_size: Some(10),
            view_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db1"]).unwrap();

        // Prime cache.
        let _ = provider.list_views(&ns).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 1);

        // Definitive error (AlreadyExists) must NOT invalidate cache.
        *mock.register_view_error.lock().unwrap() = Some(CatalogError::AlreadyExists(
            crate::error::CatalogObject::View,
            "db1.v1".to_string(),
        ));
        let err = provider
            .register_iceberg_view(&ns, "v1", "s3://bucket/v1.metadata.json")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::AlreadyExists(_, _)));
        let _ = provider.list_views(&ns).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 1);

        // CommitStateUnknown MUST invalidate cache.
        *mock.register_view_error.lock().unwrap() = Some(CatalogError::CommitStateUnknown(
            "HTTP 503".to_string().into(),
        ));
        let err = provider
            .register_iceberg_view(&ns, "v1", "s3://bucket/v1.metadata.json")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_views(&ns).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 2);

        // Ok(_) MUST invalidate cache.
        provider
            .register_iceberg_view(&ns, "v2", "s3://bucket/v2.metadata.json")
            .await
            .unwrap();
        let _ = provider.list_views(&ns).await.unwrap();
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 3);

        // Cancellation mid-flight MUST still invalidate view_cache once inner completes.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        *mock.blocking_gate.lock().unwrap() = Some((Arc::clone(&started), Arc::clone(&proceed)));
        let mut fut =
            Box::pin(provider.register_iceberg_view(&ns, "v3", "s3://bucket/v3.metadata.json"));
        tokio::select! {
            _ = &mut fut => panic!("unexpected early completion"),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let before = mock.view_calls.load(Ordering::SeqCst);
                    let _ = provider.list_views(&ns).await.unwrap();
                    if mock.view_calls.load(Ordering::SeqCst) == before + 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok(),
            "register_iceberg_view cancellation should still invalidate view cache"
        );
    }

    #[tokio::test]
    async fn test_alter_database_invalidates_on_ok_unknown_and_cancel() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            database_cache_type: sail_common::config::CacheType::Session,
            database_cache_size: Some(10),
            database_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let ns = Namespace::try_from(vec!["db1"]).unwrap();

        // Prime cache.
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 1);

        // Definitive error (NotFound) must NOT invalidate cache.
        *mock.alter_database_error.lock().unwrap() = Some(CatalogError::NotFound(
            crate::error::CatalogObject::Namespace,
            "db1".to_string(),
        ));
        let err = provider
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotFound(_, _)));
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 1);

        // InvalidArgument MUST invalidate cache because a strict UNSET can fail after
        // partially removing properties on a concurrent modification.
        *mock.alter_database_error.lock().unwrap() = Some(CatalogError::InvalidArgument(
            "missing property".to_string(),
        ));
        let err = provider
            .alter_database(
                &ns,
                AlterDatabaseOptions::UnsetProperties {
                    keys: vec!["missing".to_string()],
                    if_exists: false,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::InvalidArgument(_)));
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 2);

        // CommitStateUnknown MUST invalidate cache.
        *mock.alter_database_error.lock().unwrap() = Some(CatalogError::CommitStateUnknown(
            "HTTP 503".to_string().into(),
        ));
        let err = provider
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 3);

        // External (uncertain backend failure) MUST invalidate cache.
        *mock.alter_database_error.lock().unwrap() =
            Some(CatalogError::External("gateway timeout".to_string()));
        let err = provider
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::External(_)));
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 4);

        // Ok(()) MUST invalidate cache.
        provider
            .alter_database(
                &ns,
                AlterDatabaseOptions::SetProperties {
                    properties: vec![("k".to_string(), "v".to_string())],
                },
            )
            .await
            .unwrap();
        let _ = provider.list_databases(None).await.unwrap();
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), 5);

        // Cancellation mid-flight MUST still invalidate database_cache once inner completes.
        let started = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        *mock.blocking_gate.lock().unwrap() = Some((Arc::clone(&started), Arc::clone(&proceed)));
        let mut fut = Box::pin(provider.alter_database(
            &ns,
            AlterDatabaseOptions::SetProperties {
                properties: vec![("k".to_string(), "v2".to_string())],
            },
        ));
        tokio::select! {
            _ = &mut fut => panic!("unexpected early completion"),
            () = started.notified() => {}
        }
        drop(fut);
        proceed.notify_one();
        let baseline = mock.db_calls.load(Ordering::SeqCst);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let _ = provider.list_databases(None).await.unwrap();
                    if mock.db_calls.load(Ordering::SeqCst) > baseline {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok(),
            "alter_database cancellation should still invalidate database cache"
        );
        assert_eq!(mock.db_calls.load(Ordering::SeqCst), baseline + 1);
    }

    #[tokio::test]
    async fn test_drop_database_cascade_invalidates_nested_namespace_caches() {
        let mock = mock_provider();
        let config = CatalogCacheConfig {
            table_cache_type: sail_common::config::CacheType::Session,
            table_cache_size: Some(10),
            table_cache_ttl_secs: Some(60),
            view_cache_type: sail_common::config::CacheType::Session,
            view_cache_size: Some(10),
            view_cache_ttl_secs: Some(60),
            ..Default::default()
        };
        let provider = CachingCatalogProvider::new(mock.clone(), config, None);
        let parent = Namespace::try_from(vec!["org"]).unwrap();
        let child = Namespace::try_from(vec!["org", "team", "sub"]).unwrap();

        // Prime both table and view caches for a nested descendant namespace.
        let _ = provider.list_tables(&child).await.unwrap();
        let _ = provider.list_views(&child).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 1);

        // Non-cascade drop of parent only invalidates parent itself.
        provider
            .drop_database(
                &parent,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: false,
                },
            )
            .await
            .unwrap();
        let _ = provider.list_tables(&child).await.unwrap();
        let _ = provider.list_views(&child).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 1);

        // Cascade drop of parent invalidates nested descendant caches as well.
        provider
            .drop_database(
                &parent,
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            )
            .await
            .unwrap();
        let _ = provider.list_tables(&child).await.unwrap();
        let _ = provider.list_views(&child).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);
        assert_eq!(mock.view_calls.load(Ordering::SeqCst), 2);
    }
}
