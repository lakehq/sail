// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result};
use moka::future::Cache as FutureCache;
use sail_cache::scope::{
    RouteCachePolicy, RouteCacheScope, can_cache_after_policy_check,
    vended_table_cache_scope_with_version,
};
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use url::Url;

use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::snapshot::DeltaSnapshotConfig;
use crate::table::{
    DeltaSnapshot, DeltaTable, catalog_managed_commit_context, create_logstore_with_object_store,
    load_catalog_managed_commits_for_snapshot,
};

const DEFAULT_MAX_ENTRIES: u64 = 1024;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct TableCacheKey {
    pub(crate) table_url: String,
    pub(crate) version: i64,
    pub(crate) lakehouse_table: Option<LakehouseExecutionContext>,
    pub(crate) vended_scope: Option<RouteCacheScope>,
}

impl TableCacheKey {
    fn new(
        table_url: &Url,
        version: i64,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        vended_scope: Option<RouteCacheScope>,
    ) -> Self {
        Self {
            table_url: table_url.to_string(),
            version,
            lakehouse_table: lakehouse_table.cloned(),
            vended_scope,
        }
    }
}

pub(crate) struct CachedTable {
    pub(crate) snapshot: Arc<DeltaSnapshot>,
    pub(crate) log_store: crate::delta_log::LogStoreRef,
}

enum DeltaCacheInitError {
    PolicyChanged,
    Load(Arc<DataFusionError>),
}

pub struct DeltaTableCache {
    cache: FutureCache<TableCacheKey, Arc<CachedTable>>,
}

impl DeltaTableCache {
    pub fn new(max_entries: u64) -> Self {
        let cache = FutureCache::builder().max_capacity(max_entries).build();
        Self { cache }
    }

    pub(crate) async fn get(
        &self,
        context: &TaskContext,
        table_url: &Url,
        version: i64,
        lakehouse_table: Option<&LakehouseExecutionContext>,
    ) -> Result<Arc<CachedTable>> {
        let lakehouse_table = catalog_managed_commit_context(lakehouse_table);
        self.get_with(
            table_url,
            version,
            lakehouse_table,
            || vended_table_cache_scope_with_version(context.session_config(), table_url),
            || load_table_uncached(context, table_url, version, lakehouse_table),
        )
        .await
    }

    async fn get_with<P, L, Fut>(
        &self,
        table_url: &Url,
        version: i64,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        sample_policy: P,
        load: L,
    ) -> Result<Arc<CachedTable>>
    where
        P: Fn() -> (u64, RouteCachePolicy),
        L: Fn() -> Fut,
        Fut: Future<Output = Result<Arc<CachedTable>>>,
    {
        let (pre_version, pre_policy) = sample_policy();
        let key = match &pre_policy {
            RouteCachePolicy::Ambient => {
                TableCacheKey::new(table_url, version, lakehouse_table, None)
            }
            RouteCachePolicy::Scoped(scope) => {
                TableCacheKey::new(table_url, version, lakehouse_table, Some(scope.clone()))
            }
            RouteCachePolicy::Bypass => return load().await,
        };

        let mut leader_result: Option<Result<Arc<CachedTable>>> = None;
        let cache_result = self
            .cache
            .try_get_with(key, async {
                let loaded = load().await;
                let (post_version, post_policy) = sample_policy();
                if can_cache_after_policy_check(
                    pre_version,
                    &pre_policy,
                    post_version,
                    &post_policy,
                ) {
                    loaded.map_err(|e| DeltaCacheInitError::Load(Arc::new(e)))
                } else {
                    leader_result = Some(loaded);
                    Err(DeltaCacheInitError::PolicyChanged)
                }
            })
            .await;

        match cache_result {
            Ok(cached) => Ok(cached),
            Err(err) => {
                match err.as_ref() {
                    DeltaCacheInitError::Load(load_err) => {
                        return Err(DataFusionError::from(load_err));
                    }
                    DeltaCacheInitError::PolicyChanged => {}
                }
                drop(err);
                match leader_result {
                    Some(result) => result,
                    None => load().await,
                }
            }
        }
    }
}

impl Default for DeltaTableCache {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ENTRIES)
    }
}

impl sail_common_datafusion::extension::SessionExtension for DeltaTableCache {
    fn name() -> &'static str {
        "delta_table_cache"
    }
}

pub(crate) async fn load_table_uncached(
    context: &TaskContext,
    table_url: &Url,
    version: i64,
    lakehouse_table: Option<&LakehouseExecutionContext>,
) -> Result<Arc<CachedTable>> {
    let object_store = context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let log_store =
        create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut table_config = DeltaSnapshotConfig {
        require_files: false,
        ..Default::default()
    };
    if let Some(lakehouse_table) = catalog_managed_commit_context(lakehouse_table) {
        table_config.catalog_managed_commits = load_catalog_managed_commits_for_snapshot(
            context,
            lakehouse_table,
            table_url,
            log_store.clone(),
            Some(version),
        )
        .await?;
    }
    load_table_from_log_store(version, log_store, table_config).await
}

pub(crate) async fn load_table_with_config(
    context: &TaskContext,
    table_url: &Url,
    version: i64,
    table_config: DeltaSnapshotConfig,
) -> Result<Arc<CachedTable>> {
    let object_store = context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let log_store =
        create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    load_table_from_log_store(version, log_store, table_config).await
}

async fn load_table_from_log_store(
    version: i64,
    log_store: LogStoreRef,
    table_config: DeltaSnapshotConfig,
) -> Result<Arc<CachedTable>> {
    let mut table = DeltaTable::new(log_store.clone(), table_config);
    table
        .load_version(version)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let snapshot_state = table
        .snapshot()
        .map_err(|e| DataFusionError::External(Box::new(e)))?
        .clone();
    Ok(Arc::new(CachedTable {
        snapshot: snapshot_state,
        log_store: table.log_store(),
    }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use sail_common_datafusion::catalog::{
        CapabilityFingerprint, CatalogProviderId, CatalogTableIdentity, CommitAuthority,
        LakehouseAuthority, LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
        MetadataPointerAuthority, ScanAuthority, TableAccessSessionRef, TableLifecycle,
    };
    use sail_common_datafusion::error::{
        CommonErrorCause, PythonErrorCause, PythonErrorCauseExtractor,
    };
    use tokio::sync::Notify;

    use super::*;
    use crate::delta_log::default_logstore;
    use crate::spec::{DataType, Metadata, Protocol, StructField, StructType};

    struct NoPythonError;

    impl PythonErrorCauseExtractor for NoPythonError {
        fn extract(_: &(dyn std::error::Error + 'static)) -> Option<PythonErrorCause> {
            None
        }
    }

    fn test_cached_table(url: &Url, version: i64) -> Arc<CachedTable> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let log_store = default_logstore(Arc::clone(&store), store, url, &StorageConfig);
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DataType::LONG)]).unwrap(),
            Vec::new(),
            0,
            HashMap::new(),
        )
        .unwrap();
        let snapshot = DeltaSnapshot::from_metadata_only_parts(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            version,
            Protocol::new(1, 2, None, None),
            metadata,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )
        .unwrap();
        Arc::new(CachedTable {
            snapshot: Arc::new(snapshot),
            log_store,
        })
    }

    fn lakehouse_context(session_fingerprint: &str) -> LakehouseExecutionContext {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("unity".to_string()),
            vec![
                "unity".to_string(),
                "schema".to_string(),
                "table".to_string(),
            ],
            CatalogTableIdentity {
                table_id: Some("table-id".to_string()),
                table_uri: Some("file:///tmp/table".to_string()),
            },
            LakehouseOperation::Read,
            LakehouseFormat::Delta,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::Managed,
                pointer: MetadataPointerAuthority::DeltaRatifiedCommits,
                commit: CommitAuthority::DeltaRatifiedCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        context.access_session = Some(TableAccessSessionRef {
            fingerprint: session_fingerprint.to_string(),
        });
        context.capability_fingerprint =
            CapabilityFingerprint(format!("unity:schema.table:{session_fingerprint}"));
        context
    }

    #[test]
    fn table_cache_key_is_stable_without_lakehouse_context() {
        let url = Url::parse("file:///tmp/table").unwrap();

        assert_eq!(
            TableCacheKey::new(&url, 7, None, None),
            TableCacheKey::new(&url, 7, None, None)
        );
    }

    #[test]
    fn table_cache_key_separates_access_sessions() {
        let url = Url::parse("file:///tmp/table").unwrap();
        let session_a = lakehouse_context("session-a");
        let session_b = lakehouse_context("session-b");

        assert_ne!(
            TableCacheKey::new(&url, 7, Some(&session_a), None),
            TableCacheKey::new(&url, 7, Some(&session_b), None)
        );
    }

    #[tokio::test]
    async fn delta_table_cache_coalesces_concurrent_cold_loads() {
        let cache = DeltaTableCache::default();
        let url = Url::parse("memory:///table").unwrap();
        let table = test_cached_table(&url, 1);
        let bypass_table = test_cached_table(&url, 1);
        let table_ref = &table;
        let bypass_table_ref = &bypass_table;
        let loads = AtomicUsize::new(0);
        let loads_ref = &loads;
        let release = Notify::new();
        let release_ref = &release;

        let leader = cache.get_with(
            &url,
            1,
            None,
            || (0, RouteCachePolicy::Ambient),
            || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                release_ref.notified().await;
                Ok(Arc::clone(table_ref))
            },
        );
        tokio::pin!(leader);
        assert!(futures::poll!(&mut leader).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let waiter = cache.get_with(
            &url,
            1,
            None,
            || (0, RouteCachePolicy::Ambient),
            || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::clone(bypass_table_ref))
            },
        );
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        release.notify_one();
        let (a, b) = tokio::join!(leader, waiter);
        let a = a.unwrap();
        let b = b.unwrap();
        assert!(Arc::ptr_eq(&a, &table));
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let cached = cache
            .get_with(
                &url,
                1,
                None,
                || (0, RouteCachePolicy::Ambient),
                || async move {
                    loads_ref.fetch_add(1, Ordering::SeqCst);
                    Ok(Arc::clone(bypass_table_ref))
                },
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&cached, &table));
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let bypassed = cache
            .get_with(
                &url,
                1,
                None,
                || (0, RouteCachePolicy::Bypass),
                || async move {
                    loads_ref.fetch_add(1, Ordering::SeqCst);
                    Ok(Arc::clone(bypass_table_ref))
                },
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&bypassed, &bypass_table));
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn delta_table_cache_policy_change_does_not_leak_to_coalesced_waiter() {
        let cache = DeltaTableCache::default();
        let url = Url::parse("memory:///table").unwrap();
        let leader_table = test_cached_table(&url, 1);
        let waiter_table = test_cached_table(&url, 2);
        let leader_table_ref = &leader_table;
        let waiter_table_ref = &waiter_table;
        let policy_version = AtomicU64::new(0);
        let policy_version_ref = &policy_version;
        let sample = || {
            (
                policy_version_ref.load(Ordering::SeqCst),
                RouteCachePolicy::Ambient,
            )
        };
        let loads = AtomicUsize::new(0);
        let loads_ref = &loads;
        let release = Notify::new();
        let release_ref = &release;

        let leader = cache.get_with(&url, 1, None, sample, || async move {
            loads_ref.fetch_add(1, Ordering::SeqCst);
            release_ref.notified().await;
            Ok(Arc::clone(leader_table_ref))
        });
        tokio::pin!(leader);
        assert!(futures::poll!(&mut leader).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let waiter = cache.get_with(&url, 1, None, sample, || async move {
            loads_ref.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::clone(waiter_table_ref))
        });
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        policy_version.store(2, Ordering::SeqCst);
        release.notify_one();
        let (a, b) = tokio::join!(leader, waiter);
        let a = a.unwrap();
        let b = b.unwrap();
        assert!(Arc::ptr_eq(&a, &leader_table));
        assert!(Arc::ptr_eq(&b, &waiter_table));
        assert!(!Arc::ptr_eq(&a, &b));
        assert_eq!(loads.load(Ordering::SeqCst), 2);

        policy_version.store(0, Ordering::SeqCst);
        let reloaded = cache
            .get_with(&url, 1, None, sample, || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::clone(waiter_table_ref))
            })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&reloaded, &waiter_table));
        assert_eq!(loads.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn delta_table_cache_load_error_preserves_cause_and_shares_coalesced() {
        let cache = DeltaTableCache::default();
        let url = Url::parse("memory:///table").unwrap();
        let loads = AtomicUsize::new(0);
        let loads_ref = &loads;

        let single_err = cache
            .get_with(
                &url,
                1,
                None,
                || (0, RouteCachePolicy::Ambient),
                || async move {
                    loads_ref.fetch_add(1, Ordering::SeqCst);
                    Err(DataFusionError::Plan("missing log".to_string()))
                },
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(
            &single_err,
            DataFusionError::Shared(inner)
                if matches!(inner.as_ref(), DataFusionError::Plan(msg) if msg == "missing log")
        ));
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&single_err),
            CommonErrorCause::Plan(msg) if msg == "missing log"
        ));
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let release = Notify::new();
        let release_ref = &release;
        let leader = cache.get_with(
            &url,
            1,
            None,
            || (0, RouteCachePolicy::Ambient),
            || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                release_ref.notified().await;
                Err(DataFusionError::Plan("boom".to_string()))
            },
        );
        tokio::pin!(leader);
        assert!(futures::poll!(&mut leader).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 2);

        let waiter = cache.get_with(
            &url,
            1,
            None,
            || (0, RouteCachePolicy::Ambient),
            || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                Err(DataFusionError::Plan("unexpected".to_string()))
            },
        );
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 2);

        release.notify_one();
        let (a, b) = tokio::join!(leader, waiter);
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        let err_a = a.err().unwrap();
        let err_b = b.err().unwrap();
        let (DataFusionError::Shared(shared_a), DataFusionError::Shared(shared_b)) =
            (&err_a, &err_b)
        else {
            assert!(matches!(&err_a, DataFusionError::Shared(_)));
            assert!(matches!(&err_b, DataFusionError::Shared(_)));
            return;
        };
        assert!(Arc::ptr_eq(shared_a, shared_b));
        assert!(matches!(
            shared_a.as_ref(),
            DataFusionError::Plan(msg) if msg == "boom"
        ));
        assert!(matches!(
            CommonErrorCause::new::<NoPythonError>(&err_a),
            CommonErrorCause::Plan(msg) if msg == "boom"
        ));
    }

    #[tokio::test]
    async fn delta_table_cache_leader_cancellation_elects_waiter() {
        let cache = DeltaTableCache::default();
        let url = Url::parse("memory:///table").unwrap();
        let waiter_table = test_cached_table(&url, 2);
        let waiter_table_ref = &waiter_table;
        let loads = AtomicUsize::new(0);
        let loads_ref = &loads;
        let release = Notify::new();
        let release_ref = &release;

        let mut leader = Box::pin(cache.get_with(
            &url,
            2,
            None,
            || (0, RouteCachePolicy::Ambient),
            || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                release_ref.notified().await;
                Err(DataFusionError::Plan("cancelled".to_string()))
            },
        ));
        assert!(futures::poll!(leader.as_mut()).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let waiter = cache.get_with(
            &url,
            2,
            None,
            || (0, RouteCachePolicy::Ambient),
            || async move {
                loads_ref.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::clone(waiter_table_ref))
            },
        );
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        drop(leader);
        let loaded = waiter.await.unwrap();
        assert!(Arc::ptr_eq(&loaded, &waiter_table));
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }
}
