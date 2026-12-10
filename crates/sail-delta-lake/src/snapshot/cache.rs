// SPDX-License-Identifier: Apache-2.0

//! Cross-query Delta Lake snapshot cache with strict version validation.
//!
//! Avoids repeatedly re-reading `_last_checkpoint`, checkpoint Parquet files, and commit JSON
//! logs across queries when a table's version has not advanced.
//!
//! Cache keys are isolated through [`sail_cache::scope::try_scoped_path_with_policy`] so
//! sessions holding distinct vended storage credentials or in-memory object stores never
//! share entries, and entries are validated before reuse:
//! - For catalog-managed tables, validation compares the exact catalog-ratified
//!   [`CatalogManagedCommitSet`] and target version (zero object store I/O on hit).
//! - For filesystem-discovered tables, validation issues a single
//!   `list_with_offset(cached_version)` and verifies that no newer commit exists and that
//!   the cached version's commit file metadata `(size, last_modified, e_tag)` is unchanged.

use std::sync::Arc;
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreUrl;
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::{ObjectMeta, ObjectStoreExt};
use sail_cache::scope::{
    RouteCachePolicy, SessionExtensionCacheScope, can_cache_after_policy_check,
    try_scoped_table_path_with_policy, vended_table_cache_scope_with_version,
};
use sail_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use url::Url;

use crate::delta_log::{
    LogStoreRef, complete_checkpoint_file_sets, list_delta_log_entries_from,
    parse_checkpoint_version_from_location, parse_commit_version_from_location,
    parse_compacted_json_versions_from_location,
};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::{DeltaResult, commit_path};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DeltaSnapshotCacheKey {
    scoped_path: String,
    catalog_managed: bool,
    table_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CommitFileFingerprint {
    size: u64,
    last_modified_nanos: i64,
    e_tag: Option<String>,
}

impl CommitFileFingerprint {
    fn from_meta(meta: &ObjectMeta) -> Self {
        Self {
            size: meta.size,
            last_modified_nanos: meta.last_modified.timestamp_nanos_opt().unwrap_or_else(|| {
                meta.last_modified
                    .timestamp_millis()
                    .saturating_mul(1_000_000)
            }),
            e_tag: meta.e_tag.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SnapshotValidator {
    CatalogManaged(CatalogManagedCommitSet),
    Filesystem {
        version: i64,
        commit_fingerprint: CommitFileFingerprint,
    },
}

#[derive(Clone)]
struct CachedDeltaSnapshot {
    snapshot: Arc<DeltaSnapshot>,
    authoritative: bool,
    validator: SnapshotValidator,
}

#[derive(Debug)]
pub struct DeltaSnapshotCache {
    cache: Cache<DeltaSnapshotCacheKey, CachedDeltaSnapshot>,
}

impl std::fmt::Debug for CachedDeltaSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedDeltaSnapshot")
            .field("snapshot", &self.snapshot)
            .field("authoritative", &self.authoritative)
            .field("validator", &self.validator)
            .finish()
    }
}

impl SessionExtension for DeltaSnapshotCache {
    fn name() -> &'static str {
        "delta snapshot cache"
    }
}

impl DeltaSnapshotCache {
    const NAME: &'static str = "DeltaSnapshotCache";

    pub fn new(ttl: Option<u64>, max_entries: Option<u64>) -> Self {
        let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());

        if let Some(ttl) = ttl.map(Duration::from_secs) {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
            builder = builder.time_to_live(ttl);
        }
        if let Some(max_entries) = max_entries {
            debug!(
                "Setting maximum number of entries for {} to {max_entries}",
                Self::NAME
            );
            builder = builder.max_capacity(max_entries);
        } else {
            debug!("No maximum number of entries set for {}", Self::NAME);
        }

        Self {
            cache: builder.build(),
        }
    }
}

struct CacheScopeGuard {
    key: DeltaSnapshotCacheKey,
    pre_version: u64,
    pre_policy: RouteCachePolicy,
}

fn object_store_url_for_table(table_url: &Url) -> Option<ObjectStoreUrl> {
    let base = format!("{}://{}/", table_url.scheme(), table_url.authority());
    ObjectStoreUrl::parse(base).ok()
}

fn compute_cache_scope<C>(
    ctx: &C,
    table_url: &Url,
    catalog_managed: bool,
    table_id: Option<&str>,
) -> Option<CacheScopeGuard>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let object_store_url = object_store_url_for_table(table_url)?;
    let scope_ctx = SessionExtensionCacheScope(ctx);
    let (pre_version, pre_policy, scoped_path) =
        try_scoped_table_path_with_policy(&object_store_url, &scope_ctx, table_url);
    let scoped_path = scoped_path?;
    Some(CacheScopeGuard {
        key: DeltaSnapshotCacheKey {
            scoped_path: scoped_path.to_string(),
            catalog_managed,
            table_id: table_id.map(str::to_string),
        },
        pre_version,
        pre_policy,
    })
}

fn satisfies_requirements(
    cached: &CachedDeltaSnapshot,
    config: &DeltaSnapshotConfig,
    authoritative: bool,
) -> bool {
    if authoritative && !cached.authoritative {
        return false;
    }
    let cached_cfg = cached.snapshot.load_config();
    if config.require_files && !cached_cfg.require_files {
        return false;
    }
    if config.require_transactions && !cached_cfg.require_transactions {
        return false;
    }
    true
}

/// Attempts to reuse a validated cached [`DeltaSnapshot`], or loads a fresh one and caches it.
pub(crate) async fn load_cached_delta_snapshot<C>(
    ctx: &C,
    log_store: &LogStoreRef,
    config: &DeltaSnapshotConfig,
    version: Option<i64>,
    authoritative: bool,
    table_id: Option<&str>,
) -> DeltaResult<Arc<DeltaSnapshot>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    let cache = ctx.session_config().get_extension::<DeltaSnapshotCache>();
    let Some(cache) = cache else {
        let snapshot = if authoritative {
            DeltaSnapshot::try_new_authoritative(log_store.as_ref(), config.clone(), version)
                .await?
        } else {
            DeltaSnapshot::try_new(log_store.as_ref(), config.clone(), version, None).await?
        };
        return Ok(Arc::new(snapshot));
    };

    let table_url = &log_store.config().location;
    let catalog_managed = config.catalog_managed_commits.is_some();
    let scope_guard = compute_cache_scope(ctx, table_url, catalog_managed, table_id);

    if let Some(guard) = scope_guard.as_ref()
        && let Some(cached) = cache.cache.get(&guard.key)
        && satisfies_requirements(&cached, config, authoritative)
    {
        if let Some(commits) = config.catalog_managed_commits.as_ref() {
            let target_version = version.or_else(|| commits.latest_replay_version());
            if target_version == Some(cached.snapshot.version())
                && matches!(
                    &cached.validator,
                    SnapshotValidator::CatalogManaged(cached_commits) if cached_commits == commits
                )
            {
                debug!(
                    "Delta snapshot cache HIT (catalog-managed) for {} at version {}",
                    table_url,
                    cached.snapshot.version()
                );
                return Ok(Arc::clone(&cached.snapshot));
            }
        } else if let SnapshotValidator::Filesystem {
            version: cached_version,
            commit_fingerprint: cached_fp,
        } = &cached.validator
            && version.is_none_or(|v| v == *cached_version)
        {
            let store = log_store.object_store(None);
            if let Ok(entries) = list_delta_log_entries_from(store, *cached_version).await {
                let session_config = ctx.session_config();
                let (post_version, post_policy) =
                    vended_table_cache_scope_with_version(&session_config, table_url);
                if can_cache_after_policy_check(
                    guard.pre_version,
                    &guard.pre_policy,
                    post_version,
                    &post_policy,
                ) {
                    let mut max_version: Option<i64> = None;
                    let mut cached_version_meta: Option<ObjectMeta> = None;
                    let mut checkpoint_candidates: Vec<ObjectMeta> = Vec::new();
                    for meta in entries {
                        if let Some(v) = parse_commit_version_from_location(&meta.location) {
                            max_version = Some(max_version.map_or(v, |prev| prev.max(v)));
                            if v == *cached_version {
                                cached_version_meta = Some(meta);
                            }
                        } else if parse_checkpoint_version_from_location(&meta.location).is_some() {
                            checkpoint_candidates.push(meta);
                        } else if let Some((_, end)) =
                            parse_compacted_json_versions_from_location(&meta.location)
                        {
                            max_version = Some(max_version.map_or(end, |prev| prev.max(end)));
                        }
                    }
                    if let Some(checkpoint_version) =
                        complete_checkpoint_file_sets(checkpoint_candidates)
                            .into_iter()
                            .map(|set| set.version())
                            .max()
                    {
                        max_version = Some(
                            max_version
                                .map_or(checkpoint_version, |prev| prev.max(checkpoint_version)),
                        );
                    }
                    let version_unchanged = match version {
                        None => max_version == Some(*cached_version),
                        Some(_) => cached_version_meta.is_some(),
                    };
                    if version_unchanged
                        && cached_version_meta.as_ref().is_some_and(|meta| {
                            CommitFileFingerprint::from_meta(meta) == *cached_fp
                        })
                    {
                        debug!(
                            "Delta snapshot cache HIT (filesystem) for {} at version {}",
                            table_url, cached_version
                        );
                        return Ok(Arc::clone(&cached.snapshot));
                    }
                }
            }
        }
    }

    let snapshot = if authoritative {
        DeltaSnapshot::try_new_authoritative(log_store.as_ref(), config.clone(), version).await?
    } else {
        DeltaSnapshot::try_new(log_store.as_ref(), config.clone(), version, None).await?
    };
    let snapshot = Arc::new(snapshot);

    if let Some(guard) = scope_guard {
        let validator = if let Some(commits) = config.catalog_managed_commits.as_ref() {
            Some(SnapshotValidator::CatalogManaged(commits.clone()))
        } else {
            let store = log_store.object_store(None);
            let path = commit_path(snapshot.version());
            store
                .head(&path)
                .await
                .ok()
                .map(|meta| SnapshotValidator::Filesystem {
                    version: snapshot.version(),
                    commit_fingerprint: CommitFileFingerprint::from_meta(&meta),
                })
        };

        if let Some(validator) = validator {
            let session_config = ctx.session_config();
            let (post_version, post_policy) =
                vended_table_cache_scope_with_version(&session_config, table_url);
            if can_cache_after_policy_check(
                guard.pre_version,
                &guard.pre_policy,
                post_version,
                &post_policy,
            ) {
                let should_insert = cache.cache.get(&guard.key).is_none_or(|existing| {
                    snapshot.version() > existing.snapshot.version()
                        || (snapshot.version() == existing.snapshot.version()
                            && (config.require_files
                                || !existing.snapshot.load_config().require_files)
                            && (authoritative || !existing.authoritative))
                });
                if should_insert {
                    cache.cache.insert(
                        guard.key,
                        CachedDeltaSnapshot {
                            snapshot: Arc::clone(&snapshot),
                            authoritative,
                            validator,
                        },
                    );
                }
            }
        }
    }

    Ok(snapshot)
}
