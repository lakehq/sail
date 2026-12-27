// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::TaskContext;
use datafusion::prelude::SessionConfig;
use datafusion_common::{DataFusionError, Result};
use moka::future::Cache as FutureCache;
use moka::sync::Cache as SyncCache;
use object_store::path::Path;
use sail_cache::scope::{
    RouteCachePolicy, RouteCacheScope, can_cache_after_policy_check,
    vended_table_cache_scope_with_version,
};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;
use url::Url;

use crate::delta_log::{LogStoreRef, StorageConfig};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshotConfig};
use crate::table::{DeltaSnapshot, DeltaTable, create_logstore_with_object_store};

const DEFAULT_MAX_ENTRIES: u64 = 1024;
const PUBLISHED_RATIFIED_COMMIT_CAPACITY: u64 = 4096;

/// The key of a table that is loaded at a version. Including the planner-observed Delta table UUID
/// (`table_id`) prevents serving a stale cached snapshot if a table is dropped and recreated at the
/// same URL and version (including when old JSON commit files have expired) without issuing a
/// storage `HEAD` on cache lookups. A version of a catalog-managed table is loaded with catalog
/// commits, which are identified by their versions and their files. What a catalog tells about the
/// latest version of the table is not part of the key, since it changes with every commit to the
/// table while the version stays the same.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct TableCacheKey {
    pub(crate) table_url: String,
    pub(crate) table_id: String,
    pub(crate) version: i64,
    pub(crate) catalog_managed_commits: Option<Vec<(i64, String)>>,
    pub(crate) vended_scope: Option<RouteCacheScope>,
}

impl TableCacheKey {
    fn new(
        table_url: &Url,
        table_id: &str,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
        vended_scope: Option<RouteCacheScope>,
    ) -> Self {
        Self {
            table_url: table_url.to_string(),
            table_id: table_id.to_string(),
            version,
            catalog_managed_commits: catalog_managed_commits.map(|commits| {
                commits
                    .commits
                    .iter()
                    .filter(|commit| commit.version <= version)
                    .map(|commit| (commit.version, commit.file_name.clone()))
                    .collect()
            }),
            vended_scope,
        }
    }
}

pub(crate) struct PublishedRatifiedCommitTarget<'a> {
    pub(crate) table_id: &'a str,
    pub(crate) table_url: &'a Url,
    pub(crate) published_path: &'a Path,
    pub(crate) ratified_staged_path: &'a Path,
}

pub(crate) struct PublishedRatifiedCommitGuard {
    pre_version: u64,
    pre_policy: RouteCachePolicy,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct PublishedRatifiedCommitKey {
    pub(crate) vended_scope: Option<RouteCacheScope>,
    pub(crate) table_id: String,
    pub(crate) table_url: String,
    pub(crate) published_path: String,
    pub(crate) ratified_staged_path: String,
}

impl PublishedRatifiedCommitKey {
    fn new(
        vended_scope: Option<RouteCacheScope>,
        target: &PublishedRatifiedCommitTarget<'_>,
    ) -> Self {
        Self {
            vended_scope,
            table_id: target.table_id.to_string(),
            table_url: target.table_url.to_string(),
            published_path: target.published_path.to_string(),
            ratified_staged_path: target.ratified_staged_path.to_string(),
        }
    }
}

enum DeltaCacheInitError {
    PolicyChanged,
    Load(Arc<DataFusionError>),
}

pub struct DeltaTableCache {
    cache: FutureCache<TableCacheKey, Arc<DeltaSnapshot>>,
    published_ratified_commits: SyncCache<PublishedRatifiedCommitKey, String>,
}

impl DeltaTableCache {
    pub fn new(max_entries: u64) -> Self {
        let cache = FutureCache::builder().max_capacity(max_entries).build();
        let published_ratified_commits = SyncCache::new(PUBLISHED_RATIFIED_COMMIT_CAPACITY);
        Self {
            cache,
            published_ratified_commits,
        }
    }

    /// Returns whether the published commit at `target.published_path` with `e_tag` has already
    /// been verified in this session against `target.ratified_staged_path` under the active cache
    /// policy.
    pub(crate) fn is_known_published_ratified_commit(
        &self,
        config: &SessionConfig,
        target: &PublishedRatifiedCommitTarget<'_>,
        e_tag: Option<&str>,
    ) -> bool {
        let Some(e_tag) = e_tag else {
            return false;
        };
        let (policy_version, policy) =
            vended_table_cache_scope_with_version(config, target.table_url);
        if (policy_version & 1) != 0 {
            return false;
        }
        let vended_scope = match policy {
            RouteCachePolicy::Ambient => None,
            RouteCachePolicy::Scoped(scope) => Some(scope),
            RouteCachePolicy::Bypass => return false,
        };
        self.published_ratified_commits
            .get(&PublishedRatifiedCommitKey::new(vended_scope, target))
            .is_some_and(|known| known == e_tag)
    }

    /// Captures `(policy_version, RouteCachePolicy)` before object-store I/O so that
    /// [`Self::remember_published_ratified_commit`] can enforce the `Route`-only policy guard.
    pub(crate) fn begin_published_ratified_commit_guard(
        &self,
        config: &SessionConfig,
        table_url: &Url,
    ) -> PublishedRatifiedCommitGuard {
        let (pre_version, pre_policy) = vended_table_cache_scope_with_version(config, table_url);
        PublishedRatifiedCommitGuard {
            pre_version,
            pre_policy,
        }
    }

    /// Remembers the verified entity tag of a published ratified commit when the vended route
    /// cache policy remained valid across the verification/publish I/O.
    pub(crate) fn remember_published_ratified_commit(
        &self,
        config: &SessionConfig,
        guard: &PublishedRatifiedCommitGuard,
        target: &PublishedRatifiedCommitTarget<'_>,
        e_tag: Option<String>,
    ) {
        let Some(e_tag) = e_tag else {
            return;
        };
        let (post_version, post_policy) =
            vended_table_cache_scope_with_version(config, target.table_url);
        if !can_cache_after_policy_check(
            guard.pre_version,
            &guard.pre_policy,
            post_version,
            &post_policy,
        ) {
            return;
        }
        let vended_scope = match &guard.pre_policy {
            RouteCachePolicy::Ambient => None,
            RouteCachePolicy::Scoped(scope) => Some(scope.clone()),
            RouteCachePolicy::Bypass => return,
        };
        self.published_ratified_commits
            .insert(PublishedRatifiedCommitKey::new(vended_scope, target), e_tag);
    }

    /// Returns the snapshot at the version, which is loaded with the catalog commits for a
    /// catalog-managed table. The catalog is not asked.
    pub(crate) async fn get(
        &self,
        context: &TaskContext,
        table_url: &Url,
        table_id: &str,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
    ) -> Result<Arc<DeltaSnapshot>> {
        let session_tz = session_spark_time_zone(context.session_config().options());
        if table_id.is_empty() {
            return load_table_uncached(
                context,
                table_url,
                table_id,
                version,
                catalog_managed_commits.cloned(),
            )
            .await;
        }
        let snapshot = self
            .get_with(
                table_url,
                table_id,
                version,
                catalog_managed_commits,
                || vended_table_cache_scope_with_version(context.session_config(), table_url),
                || {
                    load_table_uncached_utc(
                        context,
                        table_url,
                        table_id,
                        version,
                        catalog_managed_commits.cloned(),
                    )
                },
            )
            .await?;
        Ok(snapshot.with_session_tz(session_tz))
    }

    async fn get_with<P, L, Fut>(
        &self,
        table_url: &Url,
        table_id: &str,
        version: i64,
        catalog_managed_commits: Option<&CatalogManagedCommitSet>,
        sample_policy: P,
        load: L,
    ) -> Result<Arc<DeltaSnapshot>>
    where
        P: Fn() -> (u64, RouteCachePolicy),
        L: Fn() -> Fut,
        Fut: Future<Output = Result<Arc<DeltaSnapshot>>>,
    {
        let (pre_version, pre_policy) = sample_policy();
        let key = match &pre_policy {
            RouteCachePolicy::Ambient => {
                TableCacheKey::new(table_url, table_id, version, catalog_managed_commits, None)
            }
            RouteCachePolicy::Scoped(scope) => TableCacheKey::new(
                table_url,
                table_id,
                version,
                catalog_managed_commits,
                Some(scope.clone()),
            ),
            RouteCachePolicy::Bypass => {
                let snapshot = load().await?;
                verify_snapshot_table_id(&snapshot, table_url, table_id, version)?;
                return Ok(snapshot);
            }
        };

        let mut leader_result: Option<Result<Arc<DeltaSnapshot>>> = None;
        let cache_result = self
            .cache
            .try_get_with(key, async {
                let loaded = match load().await {
                    Ok(snapshot) => {
                        verify_snapshot_table_id(&snapshot, table_url, table_id, version)
                            .map(|()| snapshot)
                    }
                    Err(e) => Err(e),
                };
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
                    None => {
                        let snapshot = load().await?;
                        verify_snapshot_table_id(&snapshot, table_url, table_id, version)?;
                        Ok(snapshot)
                    }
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

fn verify_snapshot_table_id(
    snapshot: &DeltaSnapshot,
    table_url: &Url,
    table_id: &str,
    version: i64,
) -> Result<()> {
    if !table_id.is_empty() && snapshot.metadata().id() != table_id {
        return Err(DataFusionError::Execution(format!(
            "Delta table at {table_url} version {version} has table id `{}`, \
             expected planned table id `{table_id}`; the table may have been replaced concurrently",
            snapshot.metadata().id()
        )));
    }
    Ok(())
}

pub(crate) fn create_task_log_store(context: &TaskContext, table_url: &Url) -> Result<LogStoreRef> {
    let object_store = context
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
        .map_err(DataFusionError::from)
}

async fn load_table_with_log_store(
    log_store: LogStoreRef,
    table_url: &Url,
    table_id: &str,
    version: i64,
    catalog_managed_commits: Option<CatalogManagedCommitSet>,
) -> Result<Arc<DeltaSnapshot>> {
    let table_config = DeltaSnapshotConfig {
        require_files: false,
        catalog_managed_commits,
        ..Default::default()
    };
    let mut table = DeltaTable::new(log_store, table_config);
    table
        .load_version(version)
        .await
        .map_err(DataFusionError::from)?;
    let snapshot = table.snapshot().map_err(DataFusionError::from)?.clone();
    verify_snapshot_table_id(&snapshot, table_url, table_id, version)?;
    Ok(snapshot)
}

async fn load_table_uncached_utc(
    context: &TaskContext,
    table_url: &Url,
    table_id: &str,
    version: i64,
    catalog_managed_commits: Option<CatalogManagedCommitSet>,
) -> Result<Arc<DeltaSnapshot>> {
    let log_store = create_task_log_store(context, table_url)?;
    load_table_with_log_store(
        log_store,
        table_url,
        table_id,
        version,
        catalog_managed_commits,
    )
    .await
}

pub(crate) async fn load_table_uncached(
    context: &TaskContext,
    table_url: &Url,
    table_id: &str,
    version: i64,
    catalog_managed_commits: Option<CatalogManagedCommitSet>,
) -> Result<Arc<DeltaSnapshot>> {
    let session_tz = session_spark_time_zone(context.session_config().options());
    let snapshot = load_table_uncached_utc(
        context,
        table_url,
        table_id,
        version,
        catalog_managed_commits,
    )
    .await?;
    Ok(snapshot.with_session_tz(session_tz))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use object_store::ObjectStore;
    use object_store::memory::InMemory;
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

    fn test_cached_table(url: &Url, version: i64) -> Arc<DeltaSnapshot> {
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
        .unwrap()
        .with_table_id("table-a".to_string());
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
        Arc::new(snapshot)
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
            "table-a",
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
            "table-a",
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
                "table-a",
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
                "table-a",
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

        let leader = cache.get_with(&url, "table-a", 1, None, sample, || async move {
            loads_ref.fetch_add(1, Ordering::SeqCst);
            release_ref.notified().await;
            Ok(Arc::clone(leader_table_ref))
        });
        tokio::pin!(leader);
        assert!(futures::poll!(&mut leader).is_pending());
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        let waiter = cache.get_with(&url, "table-a", 1, None, sample, || async move {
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
            .get_with(&url, "table-a", 1, None, sample, || async move {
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
                "table-a",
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
            "table-a",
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
            "table-a",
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
            "table-a",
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
            "table-a",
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
