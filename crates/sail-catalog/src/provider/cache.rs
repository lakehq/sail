// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use moka::future::Cache;
use moka::policy::EvictionPolicy;
use sail_common::config::CatalogCacheConfig;
use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};

use crate::error::{CatalogError, CatalogResult};
use crate::provider::{
    AlterTableOptions, CatalogCacheInvalidator, CatalogPorts, CatalogProvider,
    CreateDatabaseOptions, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropViewOptions, Namespace,
};

#[derive(Clone)]
pub struct CatalogCacheBundle {
    pub database_cache: Option<Cache<Option<Namespace>, Vec<DatabaseStatus>>>,
    pub table_cache: Option<Cache<Namespace, Vec<TableStatus>>>,
    pub view_cache: Option<Cache<Namespace, Vec<TableStatus>>>,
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
    table_cache: Option<Cache<Namespace, Vec<TableStatus>>>,
    view_cache: Option<Cache<Namespace, Vec<TableStatus>>>,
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

    fn is_session_local(&self) -> bool {
        self.inner.is_session_local()
    }

    fn case_insensitive_identifiers(&self) -> bool {
        self.inner.case_insensitive_identifiers()
    }

    fn ports(&self) -> CatalogPorts<'_> {
        self.inner.ports()
    }

    fn execution_runtime(&self) -> Option<&tokio::runtime::Handle> {
        self.inner.execution_runtime()
    }

    fn cache_invalidator(&self) -> Option<CatalogCacheInvalidator> {
        let own = CatalogCacheInvalidator::from_table_cache(self.table_cache.clone());
        let inner = self.inner.cache_invalidator();
        match (own, inner) {
            (Some(a), Some(b)) => Some(a.chain(Some(b))),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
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
        self.inner.drop_database(database, options).await?;
        if let Some(c) = self.database_cache.as_ref() {
            let c: &Cache<Option<Namespace>, Vec<DatabaseStatus>> = c;
            c.invalidate_all();
        }
        if let Some(c) = self.table_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        if let Some(c) = self.view_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        Ok(())
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let result = self.inner.create_table(database, table, options).await;
        if matches!(result, Ok(_) | Err(CatalogError::CommitStateUnknown(_)))
            && let Some(c) = self.table_cache.as_ref()
        {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        result
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.inner.get_table(database, table).await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        if let Some(c) = self.table_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            let key = database.clone();
            if let Some(v) = c.get(&key).await {
                return Ok(v);
            }
            let v = self.inner.list_tables(database).await?;
            c.insert(key, v.clone()).await;
            Ok(v)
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
        self.inner.drop_table(database, table, options).await?;
        if let Some(c) = self.table_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        Ok(())
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        self.inner
            .rename_table(database, table, destination_database, destination_table)
            .await?;
        if let Some(cache) = &self.table_cache {
            cache.invalidate(database).await;
            cache.invalidate(destination_database).await;
        }
        Ok(())
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        let result = self.inner.alter_table(database, table, options).await;
        if let Some(c) = self.table_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        result
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let status = self.inner.create_view(database, view, options).await?;
        if let Some(c) = self.view_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        Ok(status)
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        self.inner.get_view(database, view).await
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        if let Some(c) = self.view_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            let key = database.clone();
            if let Some(v) = c.get(&key).await {
                return Ok(v);
            }
            let v = self.inner.list_views(database).await?;
            c.insert(key, v.clone()).await;
            Ok(v)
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
        self.inner.drop_view(database, view, options).await?;
        if let Some(c) = self.view_cache.as_ref() {
            let c: &Cache<Namespace, Vec<TableStatus>> = c;
            c.invalidate(database).await;
        }
        Ok(())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sail_common_datafusion::catalog::{
        CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus,
        LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
        MetadataPointerAuthority, ScanAuthority, TableKind, TableLifecycle, TableStatus,
        TableStorageCredentials,
    };

    use super::*;
    use crate::lakehouse::{
        BeginTableAccessRequest, DeltaRatifiedCommitRequest, DeltaRatifiedCommitResponse,
        LakehouseCommitOutcome, LakehouseCommitRequest, LakehouseScanPlanningRequest,
        LakehouseScanPlanningResponse, TableAccessPurpose, TableAccessSession,
        TableStorageCredentialsRequest, TableStorageCredentialsUpdate,
    };
    use crate::provider::{
        CatalogProviderPortExt, CreateDatabaseOptions, CreateTableOptions, CredentialVendorPort,
        DeltaRatifiedPort, IcebergRestPort, Namespace,
    };

    struct MockProvider {
        db_calls: AtomicUsize,
        table_calls: AtomicUsize,
        view_calls: AtomicUsize,
        access_calls: AtomicUsize,
        scan_calls: AtomicUsize,
        commit_calls: AtomicUsize,
        delta_commit_calls: AtomicUsize,
        last_commit_format: Mutex<Option<String>>,
        create_with_creds_error: Mutex<Option<CatalogError>>,
        vended_credentials: bool,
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
                last_commit_format: Mutex::new(None),
                create_with_creds_error: Mutex::new(None),
                vended_credentials: false,
            }
        }
    }

    #[async_trait::async_trait]
    impl CredentialVendorPort for MockProvider {
        fn vended_credentials_enabled(&self) -> bool {
            self.vended_credentials
        }

        async fn get_table_storage_credentials(
            &self,
            _database: &Namespace,
            _table: &str,
            _request: TableStorageCredentialsRequest,
        ) -> CatalogResult<Option<TableStorageCredentials>> {
            Ok(None)
        }

        async fn create_table_with_credentials(
            &self,
            database: &Namespace,
            table: &str,
            options: CreateTableOptions,
        ) -> CatalogResult<Option<(TableStatus, TableStorageCredentialsUpdate)>> {
            if let Some(err) = self.create_with_creds_error.lock().unwrap().take() {
                return Err(err);
            }
            let status = self.create_table(database, table, options).await?;
            Ok(Some((status, TableStorageCredentialsUpdate::NotLoaded)))
        }
    }

    #[async_trait::async_trait]
    impl IcebergRestPort for MockProvider {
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
    }

    #[async_trait::async_trait]
    impl DeltaRatifiedPort for MockProvider {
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
    }

    #[async_trait::async_trait]
    impl CatalogProvider for MockProvider {
        fn get_name(&self) -> &str {
            "mock"
        }

        fn ports(&self) -> CatalogPorts<'_> {
            CatalogPorts {
                delta_ratified: Some(self),
                iceberg_rest: Some(self),
                credential_vendor: Some(self),
                ..Default::default()
            }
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

        async fn create_table(
            &self,
            database: &Namespace,
            table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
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
            self.table_calls.fetch_add(1, Ordering::SeqCst);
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
            Ok(())
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            Ok(())
        }

        async fn create_view(
            &self,
            database: &Namespace,
            view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            Ok(TableStatus {
                catalog: Some("cat".to_string()),
                database: database.clone().into(),
                name: view.to_string(),
                kind: TableKind::View {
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
            Ok(())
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
        let provider = Arc::new(CachingCatalogProvider::new(mock.clone(), config, None));
        assert!(!provider.ports().vended_credentials_enabled());
        let enabled_provider = CachingCatalogProvider::new(
            Arc::new(MockProvider {
                vended_credentials: true,
                ..MockProvider::new()
            }),
            CatalogCacheConfig::default(),
            None,
        );
        assert!(enabled_provider.ports().vended_credentials_enabled());
        let ns = Namespace::try_from(vec!["db1"]).unwrap();
        let context = test_lakehouse_context();

        let tables = provider.list_tables(&ns).await.unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 1);

        let access = provider
            .begin_table_access_via_port(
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
            .plan_lakehouse_scan_via_port(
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
            .get_delta_ratified_commits_via_port(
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
            .commit_lakehouse_table_via_port(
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
        let provider = Arc::new(CachingCatalogProvider::new(mock.clone(), config, None));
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
            .create_table_with_credentials_via_port(&ns, "t1", options.clone())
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
            .create_table_with_credentials_via_port(&ns, "t1", options.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::CommitStateUnknown(_)));
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 2);

        // Success MUST invalidate cache
        provider
            .create_table_with_credentials_via_port(&ns, "t2", options)
            .await
            .unwrap();
        let _ = provider.list_tables(&ns).await.unwrap();
        assert_eq!(mock.table_calls.load(Ordering::SeqCst), 3);
    }
}
