// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sail_common_datafusion::catalog::{
    CatalogProviderId, CatalogTableIdentity, CommitAuthority, DatabaseStatus, LakehouseAuthority,
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, MetadataPointerAuthority,
    ScanAuthority, TableKind, TableLifecycle, TableStatus, TableStorageCredentials,
};
use tokio::sync::Notify;

use super::*;
use crate::error::{CatalogError, CatalogResult};
use crate::lakehouse::{
    LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest,
    TableStorageCredentialsRequest,
};
use crate::mirror::{
    MetadataMirrorCapabilities, MetadataMirrorPort, MirrorRevision, MirrorTableCreate,
    MirrorTableEntry, MirrorTableUpdate, MirrorWriteResult,
};
use crate::provider::{
    AlterTableOptions, CachingCatalogProvider, CatalogProvider, CreateDatabaseOptions,
    CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    Namespace, RuntimeAwareCatalogProvider,
};

struct DummyPortImpl {
    mirror_caps: MetadataMirrorCapabilities,
    staged_create: bool,
    vended_enabled: bool,
}

#[async_trait::async_trait]
impl MetadataMirrorPort for DummyPortImpl {
    fn mirror_capabilities(&self) -> MetadataMirrorCapabilities {
        self.mirror_caps
    }
    async fn load_mirror_entry(
        &self,
        _: &Namespace,
        _: &str,
    ) -> CatalogResult<Option<MirrorTableEntry>> {
        Ok(None)
    }
    async fn cas_update_mirror_entry(
        &self,
        _: &Namespace,
        _: &str,
        _: &MirrorRevision,
        _: MirrorTableUpdate,
    ) -> CatalogResult<MirrorWriteResult> {
        Ok(MirrorWriteResult::Applied)
    }
    async fn create_mirror_entry(
        &self,
        _: &Namespace,
        _: &str,
        _: MirrorTableCreate,
    ) -> CatalogResult<MirrorWriteResult> {
        Ok(MirrorWriteResult::Applied)
    }
    async fn delete_mirror_entry_if_revision(
        &self,
        _: &Namespace,
        _: &str,
        _: &MirrorRevision,
    ) -> CatalogResult<bool> {
        Ok(true)
    }
}

#[async_trait::async_trait]
impl DeltaRatifiedPort for DummyPortImpl {}

#[async_trait::async_trait]
impl IcebergRestPort for DummyPortImpl {
    fn supports_staged_create(&self) -> bool {
        self.staged_create
    }
}

#[async_trait::async_trait]
impl CredentialVendorPort for DummyPortImpl {
    fn vended_credentials_enabled(&self) -> bool {
        self.vended_enabled
    }
    async fn get_table_storage_credentials(
        &self,
        _: &Namespace,
        _: &str,
        _: TableStorageCredentialsRequest,
    ) -> CatalogResult<Option<TableStorageCredentials>> {
        Ok(None)
    }
}

#[test]
fn test_catalog_ports_capability_derivation_across_profiles() {
    // 1. Read-only / System catalog: all ports None -> empty capabilities.
    let system = CatalogPorts::default();
    assert!(system.capabilities().is_empty());
    assert!(!system.has_delta_ratified());
    assert!(!system.has_iceberg_rest());
    assert!(!system.vended_credentials_enabled());

    // 2. Hybrid Unity Catalog (MetadataMirror External + DeltaRatified Managed + CredentialVendor).
    let unity_impl = DummyPortImpl {
        mirror_caps: MetadataMirrorCapabilities::default(),
        staged_create: false,
        vended_enabled: true,
    };
    let unity = CatalogPorts {
        metadata_mirror: Some(&unity_impl),
        delta_ratified: Some(&unity_impl),
        credential_vendor: Some(&unity_impl),
        ..Default::default()
    };
    let unity_caps = unity.capabilities();
    assert!(unity_caps.contains(&LakehouseCapability::DeltaRatifiedCommits));
    assert!(unity_caps.contains(&LakehouseCapability::CredentialVending));
    assert!(!unity_caps.contains(&LakehouseCapability::IcebergRestCommit));
    assert!(unity.vended_credentials_enabled());

    // 3. Iceberg REST catalog with staged create.
    let rest_impl = DummyPortImpl {
        mirror_caps: MetadataMirrorCapabilities::default(),
        staged_create: true,
        vended_enabled: true,
    };
    let rest = CatalogPorts {
        iceberg_rest: Some(&rest_impl),
        credential_vendor: Some(&rest_impl),
        ..Default::default()
    };
    let rest_caps = rest.capabilities();
    assert!(rest_caps.contains(&LakehouseCapability::IcebergRestCommit));
    assert!(rest_caps.contains(&LakehouseCapability::TableAccessSessions));
    assert!(rest_caps.contains(&LakehouseCapability::CatalogManagedCreate));
    assert!(rest_caps.contains(&LakehouseCapability::CredentialVending));

    // 4. Glue mirror profile (display + pointer GC + catalog-managed create + import registration).
    let glue_impl = DummyPortImpl {
        mirror_caps: MetadataMirrorCapabilities {
            catalog_managed_create: true,
            iceberg_table_display: true,
            iceberg_snapshot_properties: false,
            iceberg_pointer_gc: true,
            iceberg_import_registration: true,
        },
        staged_create: false,
        vended_enabled: false,
    };
    let glue = CatalogPorts {
        metadata_mirror: Some(&glue_impl),
        credential_vendor: Some(&glue_impl),
        ..Default::default()
    };
    let glue_caps = glue.capabilities();
    assert!(glue_caps.contains(&LakehouseCapability::CatalogManagedCreate));
    assert!(glue_caps.contains(&LakehouseCapability::IcebergTableDisplay));
    assert!(glue_caps.contains(&LakehouseCapability::IcebergPointerGarbageCollection));
    assert!(glue_caps.contains(&LakehouseCapability::IcebergImportRegistration));
    assert!(!glue_caps.contains(&LakehouseCapability::IcebergSnapshotProperties));
}

struct StackedTestProvider {
    list_calls: AtomicUsize,
    commit_started: Notify,
    commit_release: Notify,
    commit_completed: AtomicUsize,
    expected_runtime_id: tokio::runtime::Id,
    port_read_runtime_matched: AtomicUsize,
}

#[async_trait::async_trait]
impl IcebergRestPort for StackedTestProvider {
    async fn commit_lakehouse_table(
        &self,
        _database: &Namespace,
        _table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        if tokio::runtime::Handle::current().id() == self.expected_runtime_id {
            self.port_read_runtime_matched
                .fetch_add(1, Ordering::SeqCst);
        }
        self.commit_started.notify_one();
        self.commit_release.notified().await;
        self.commit_completed.fetch_add(1, Ordering::SeqCst);
        Ok(LakehouseCommitOutcome::Committed {
            context: request.context,
            payload: None,
        })
    }
}

#[async_trait::async_trait]
impl CatalogProvider for StackedTestProvider {
    fn get_name(&self) -> &str {
        "stacked"
    }

    fn ports(&self) -> CatalogPorts<'_> {
        CatalogPorts {
            iceberg_rest: Some(self),
            ..Default::default()
        }
    }

    async fn create_database(
        &self,
        _: &Namespace,
        _: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        Err(CatalogError::NotSupported("unused".into()))
    }
    async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
        Err(CatalogError::NotSupported("unused".into()))
    }
    async fn list_databases(&self, _: Option<&Namespace>) -> CatalogResult<Vec<DatabaseStatus>> {
        Ok(vec![])
    }
    async fn drop_database(&self, _: &Namespace, _: DropDatabaseOptions) -> CatalogResult<()> {
        Ok(())
    }
    async fn create_table(
        &self,
        _: &Namespace,
        _: &str,
        _: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported("unused".into()))
    }
    async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported("unused".into()))
    }
    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![TableStatus {
            catalog: Some("stacked".into()),
            database: database.clone().into(),
            name: "t".into(),
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                location: Some("s3://bucket/t".into()),
                format: "iceberg".into(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: false,
            },
            catalog_metadata: vec![],
        }])
    }
    async fn drop_table(&self, _: &Namespace, _: &str, _: DropTableOptions) -> CatalogResult<()> {
        Ok(())
    }
    async fn alter_table(&self, _: &Namespace, _: &str, _: AlterTableOptions) -> CatalogResult<()> {
        Ok(())
    }
    async fn create_view(
        &self,
        _: &Namespace,
        _: &str,
        _: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported("unused".into()))
    }
    async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
        Err(CatalogError::NotSupported("unused".into()))
    }
    async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        Ok(vec![])
    }
    async fn drop_view(&self, _: &Namespace, _: &str, _: DropViewOptions) -> CatalogResult<()> {
        Ok(())
    }
}

#[test]
fn test_stacked_cache_and_runtime_proxies_detach_port_commits_and_invalidate_cache() {
    let io_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let caller_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let inner = Arc::new(StackedTestProvider {
        list_calls: AtomicUsize::new(0),
        commit_started: Notify::new(),
        commit_release: Notify::new(),
        commit_completed: AtomicUsize::new(0),
        expected_runtime_id: io_rt.handle().id(),
        port_read_runtime_matched: AtomicUsize::new(0),
    });

    let cache_config = sail_common::config::CatalogCacheConfig {
        database_cache_type: sail_common::config::CacheType::Session,
        database_cache_size: Some(100),
        database_cache_ttl_secs: Some(60),
        table_cache_type: sail_common::config::CacheType::Session,
        table_cache_size: Some(100),
        table_cache_ttl_secs: Some(60),
        view_cache_type: sail_common::config::CacheType::Session,
        view_cache_size: Some(100),
        view_cache_ttl_secs: Some(60),
    };
    let cached = CachingCatalogProvider::new(
        inner.clone() as Arc<dyn CatalogProvider>,
        cache_config,
        None,
    );
    let stacked: Arc<dyn CatalogProvider> = Arc::new(
        RuntimeAwareCatalogProvider::try_new(move || Ok(cached), io_rt.handle().clone()).unwrap(),
    );

    caller_rt.block_on(async {
        let db = Namespace::try_from(vec!["db"]).unwrap();

        // Prime table cache.
        let _ = stacked.list_tables(&db).await.unwrap();
        let _ = stacked.list_tables(&db).await.unwrap();
        assert_eq!(inner.list_calls.load(Ordering::SeqCst), 1);

        let context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("stacked".into()),
            vec!["stacked".into(), "db".into(), "t".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: Some("s3://bucket/t".into()),
            },
            LakehouseOperation::Write,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );

        // Launch a port commit and abort the caller task mid-flight:
        // detached execution on `io_rt` must still finish AND invalidate the cache!
        let stacked_clone = Arc::clone(&stacked);
        let db_clone = db.clone();
        let caller = tokio::spawn(async move {
            stacked_clone
                .commit_lakehouse_table_via_port(
                    &db_clone,
                    "t",
                    LakehouseCommitRequest {
                        context,
                        format: "iceberg".into(),
                        requirements: vec![],
                        updates: vec![],
                        payload: None,
                    },
                )
                .await
        });

        inner.commit_started.notified().await;
        caller.abort();
        let _ = caller.await;

        // Release the in-flight commit on `io_rt` and wait for completion + cache invalidation.
        inner.commit_release.notify_one();
        for _ in 0..50 {
            if inner.commit_completed.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(inner.commit_completed.load(Ordering::SeqCst), 1);
        assert_eq!(inner.port_read_runtime_matched.load(Ordering::SeqCst), 1);

        // Give the post-commit cache invalidation a moment to run, then verify cache miss.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = stacked.list_tables(&db).await.unwrap();
        assert_eq!(
            inner.list_calls.load(Ordering::SeqCst),
            2,
            "detached port commit must invalidate stacked CachingCatalogProvider"
        );
    });
}

#[tokio::test]
async fn test_port_commit_detaches_without_runtime_or_cache() {
    let provider = Arc::new(StackedTestProvider {
        list_calls: AtomicUsize::new(0),
        commit_started: Notify::new(),
        commit_release: Notify::new(),
        commit_completed: AtomicUsize::new(0),
        expected_runtime_id: tokio::runtime::Handle::current().id(),
        port_read_runtime_matched: AtomicUsize::new(0),
    });
    assert!(provider.execution_runtime().is_none());
    assert!(provider.cache_invalidator().is_none());

    let db = Namespace::try_from(vec!["db"]).unwrap();
    let context = LakehouseExecutionContext::catalog_table_context(
        CatalogProviderId("stacked".into()),
        vec!["stacked".into(), "db".into(), "t".into()],
        CatalogTableIdentity {
            table_id: None,
            table_uri: Some("s3://bucket/t".into()),
        },
        LakehouseOperation::Write,
        LakehouseFormat::Iceberg,
        LakehouseAuthority::CatalogAuthoritative {
            lifecycle: TableLifecycle::Managed,
            pointer: MetadataPointerAuthority::IcebergRest,
            commit: CommitAuthority::IcebergRestCommit,
        },
        ScanAuthority::ClientLakeSource,
    );

    let provider_clone = Arc::clone(&provider);
    let db_clone = db.clone();
    let caller = tokio::spawn(async move {
        provider_clone
            .commit_lakehouse_table_via_port(
                &db_clone,
                "t",
                LakehouseCommitRequest {
                    context,
                    format: "iceberg".into(),
                    requirements: vec![],
                    updates: vec![],
                    payload: None,
                },
            )
            .await
    });

    provider.commit_started.notified().await;
    caller.abort();
    let _ = caller.await;

    provider.commit_release.notify_one();
    for _ in 0..50 {
        if provider.commit_completed.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        provider.commit_completed.load(Ordering::SeqCst),
        1,
        "detached port commit must complete even without execution runtime or cache"
    );
}
