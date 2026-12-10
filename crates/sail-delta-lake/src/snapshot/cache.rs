// SPDX-License-Identifier: Apache-2.0

//! Cross-query Delta Lake snapshot cache with strict version validation.
//!
//! Avoids repeatedly re-reading `_last_checkpoint`, checkpoint Parquet files, and commit JSON
//! logs across queries when a table's version has not advanced.
//!
//! Cache keys are isolated through [`sail_cache::scope::try_scoped_table_path_with_policy`] so
//! sessions holding distinct vended storage credentials or in-memory object stores never
//! share entries, and entries are validated before reuse:
//! - For catalog-managed tables, validation compares the exact catalog-ratified
//!   [`CatalogManagedCommitSet`] and target version (zero object store I/O on hit).
//! - For filesystem-discovered tables, validation performs a bounded `_delta_log` listing
//!   anchored at `_last_checkpoint` (capturing commits, complete checkpoints, and overlapping
//!   compactions), verifies that the cached version is still current and its commit or
//!   checkpoint file fingerprint is unchanged, and rechecks the vended route policy after listing.

use std::sync::Arc;
use std::time::Duration;

use datafusion::execution::object_store::ObjectStoreUrl;
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::{ObjectMeta, ObjectStore};
use sail_cache::scope::{
    RouteCachePolicy, SessionExtensionCacheScope, can_cache_after_policy_check,
    try_scoped_table_path_with_policy, vended_table_cache_scope_with_version,
};
use sail_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use url::Url;

use crate::delta_log::{
    LogStoreRef, complete_checkpoint_file_sets, list_delta_log_entries_from,
    parse_checkpoint_version_from_location, parse_commit_version_from_location,
    parse_compacted_json_versions_from_location, read_last_checkpoint_hint_from_store,
};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::DeltaResult;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DeltaSnapshotCacheKey {
    scoped_path: String,
    catalog_managed: bool,
    table_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileFingerprint {
    size: u64,
    last_modified_secs: i64,
    last_modified_subsec_nanos: u32,
    e_tag: Option<String>,
}

impl FileFingerprint {
    fn from_meta(meta: &ObjectMeta) -> Self {
        Self {
            size: meta.size,
            last_modified_secs: meta.last_modified.timestamp(),
            last_modified_subsec_nanos: meta.last_modified.timestamp_subsec_nanos(),
            e_tag: meta
                .e_tag
                .as_deref()
                .map(|tag| tag.trim_matches('"').to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum VersionFingerprint {
    Commit(FileFingerprint),
    Checkpoint(Vec<(String, FileFingerprint)>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SnapshotValidator {
    CatalogManaged(CatalogManagedCommitSet),
    Filesystem {
        version: i64,
        fingerprint: VersionFingerprint,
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

#[derive(Debug, Clone)]
struct ListedLogSummary {
    max_version: Option<i64>,
    commit_fingerprints: Vec<(i64, FileFingerprint)>,
    checkpoint_fingerprints: Vec<(i64, Vec<(String, FileFingerprint)>)>,
}

impl ListedLogSummary {
    fn from_entries(entries: Vec<ObjectMeta>) -> Self {
        let mut max_version: Option<i64> = None;
        let mut commit_fingerprints: Vec<(i64, FileFingerprint)> = Vec::new();
        let mut checkpoint_candidates: Vec<ObjectMeta> = Vec::new();
        for meta in entries {
            if let Some(v) = parse_commit_version_from_location(&meta.location) {
                max_version = Some(max_version.map_or(v, |prev| prev.max(v)));
                commit_fingerprints.push((v, FileFingerprint::from_meta(&meta)));
            } else if parse_checkpoint_version_from_location(&meta.location).is_some() {
                checkpoint_candidates.push(meta);
            } else if let Some((_, end)) =
                parse_compacted_json_versions_from_location(&meta.location)
            {
                max_version = Some(max_version.map_or(end, |prev| prev.max(end)));
            }
        }
        let mut checkpoint_fingerprints: Vec<(i64, Vec<(String, FileFingerprint)>)> = Vec::new();
        for set in complete_checkpoint_file_sets(checkpoint_candidates) {
            let version = set.version();
            max_version = Some(max_version.map_or(version, |prev| prev.max(version)));
            let mut files: Vec<(String, FileFingerprint)> = set
                .into_files()
                .into_iter()
                .map(|meta| (meta.location.to_string(), FileFingerprint::from_meta(&meta)))
                .collect();
            files.sort_by(|a, b| a.0.cmp(&b.0));
            checkpoint_fingerprints.push((version, files));
        }
        Self {
            max_version,
            commit_fingerprints,
            checkpoint_fingerprints,
        }
    }

    fn version_fingerprint(&self, version: i64) -> Option<VersionFingerprint> {
        if let Some((_, fp)) = self.commit_fingerprints.iter().find(|(v, _)| *v == version) {
            return Some(VersionFingerprint::Commit(fp.clone()));
        }
        self.checkpoint_fingerprints
            .iter()
            .rev()
            .find(|(v, _)| *v == version)
            .map(|(_, files)| VersionFingerprint::Checkpoint(files.clone()))
    }

    fn matches_cached(
        &self,
        requested_version: Option<i64>,
        cached_version: i64,
        cached_fp: &VersionFingerprint,
    ) -> bool {
        let version_unchanged = match requested_version {
            None => self.max_version == Some(cached_version),
            Some(v) => v == cached_version,
        };
        version_unchanged
            && self
                .version_fingerprint(cached_version)
                .is_some_and(|fp| fp == *cached_fp)
    }
}

/// Lists `_delta_log` entries starting from a bounded offset anchored at `_last_checkpoint`
/// (matching `latest_version_from_listing`), falling back to offset `0` if the bounded listing
/// finds no versions (e.g., after a table is recreated at a lower version).
async fn list_bounded_log_summary(
    store: Arc<dyn ObjectStore>,
    requested_version: Option<i64>,
) -> Option<ListedLogSummary> {
    let checkpoint_offset = read_last_checkpoint_hint_from_store(store.clone())
        .await
        .map(|hint| hint.version.saturating_sub(1).max(0))
        .unwrap_or(0);
    let offset_version = match requested_version {
        Some(v) if v >= 0 => checkpoint_offset.min(v),
        _ => checkpoint_offset,
    };
    let entries = list_delta_log_entries_from(store.clone(), offset_version)
        .await
        .ok()?;
    let summary = ListedLogSummary::from_entries(entries);
    if summary.max_version.is_none() && offset_version > 0 {
        let entries = list_delta_log_entries_from(store, 0).await.ok()?;
        return Some(ListedLogSummary::from_entries(entries));
    }
    Some(summary)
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

fn should_replace_cached(
    existing: Option<&CachedDeltaSnapshot>,
    requested_version: Option<i64>,
    invalidated_stale: bool,
    new_version: i64,
    require_files: bool,
    authoritative: bool,
) -> bool {
    let Some(existing) = existing else {
        return true;
    };
    if invalidated_stale && requested_version.is_none() {
        return true;
    }
    if requested_version.is_some() && new_version < existing.snapshot.version() {
        return false;
    }
    new_version > existing.snapshot.version()
        || (new_version == existing.snapshot.version()
            && (require_files || !existing.snapshot.load_config().require_files)
            && (authoritative || !existing.authoritative))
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

    let mut pre_replay_summary: Option<ListedLogSummary> = None;
    let mut invalidated_stale = false;

    if let Some(guard) = scope_guard.as_ref() {
        let cached = cache.cache.get(&guard.key);
        if let Some(cached) = cached.as_ref() {
            if let Some(commits) = config.catalog_managed_commits.as_ref() {
                let target_version = version.or_else(|| commits.latest_replay_version());
                let validator_matches = target_version == Some(cached.snapshot.version())
                    && matches!(
                        &cached.validator,
                        SnapshotValidator::CatalogManaged(cached_commits) if cached_commits == commits
                    );
                if validator_matches && satisfies_requirements(cached, config, authoritative) {
                    debug!(
                        "Delta snapshot cache HIT (catalog-managed) for {} at version {}",
                        table_url,
                        cached.snapshot.version()
                    );
                    return Ok(Arc::clone(&cached.snapshot));
                }
                if !validator_matches && version.is_none() {
                    invalidated_stale = true;
                }
            } else if let SnapshotValidator::Filesystem {
                version: cached_version,
                fingerprint: cached_fp,
            } = &cached.validator
            {
                let store = log_store.object_store(None);
                if let Some(summary) = list_bounded_log_summary(store, version).await {
                    let session_config = ctx.session_config();
                    let (post_version, post_policy) =
                        vended_table_cache_scope_with_version(&session_config, table_url);
                    let policy_valid = can_cache_after_policy_check(
                        guard.pre_version,
                        &guard.pre_policy,
                        post_version,
                        &post_policy,
                    );
                    if policy_valid
                        && version.is_none_or(|v| v == *cached_version)
                        && summary.matches_cached(version, *cached_version, cached_fp)
                        && satisfies_requirements(cached, config, authoritative)
                    {
                        debug!(
                            "Delta snapshot cache HIT (filesystem) for {} at version {}",
                            table_url, cached_version
                        );
                        return Ok(Arc::clone(&cached.snapshot));
                    }
                    if version.is_none()
                        && !summary.matches_cached(None, *cached_version, cached_fp)
                    {
                        invalidated_stale = true;
                    }
                    pre_replay_summary = Some(summary);
                }
            }
        } else if !catalog_managed {
            let store = log_store.object_store(None);
            pre_replay_summary = list_bounded_log_summary(store, version).await;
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
        } else if let Some(pre_summary) = pre_replay_summary {
            // Bracket replay with a post-replay LIST from the same metadata source; only cache
            // when the commit or checkpoint identity for `snapshot.version()` matches before and
            // after replay.
            let store = log_store.object_store(None);
            match list_bounded_log_summary(store, Some(snapshot.version())).await {
                Some(post_summary) => {
                    let pre_fp = pre_summary.version_fingerprint(snapshot.version());
                    let post_fp = post_summary.version_fingerprint(snapshot.version());
                    match (pre_fp, post_fp) {
                        (Some(pre_fp), Some(post_fp)) if pre_fp == post_fp => {
                            Some(SnapshotValidator::Filesystem {
                                version: snapshot.version(),
                                fingerprint: post_fp,
                            })
                        }
                        _ => None,
                    }
                }
                None => None,
            }
        } else {
            None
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
                let existing = cache.cache.get(&guard.key);
                if should_replace_cached(
                    existing.as_ref(),
                    version,
                    invalidated_stale,
                    snapshot.version(),
                    config.require_files,
                    authoritative,
                ) {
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
        } else if invalidated_stale {
            cache.cache.invalidate(&guard.key);
        }
    }

    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use object_store::path::Path;

    use super::*;

    fn meta(path: &str, size: u64, secs: i64, nanos: u32, e_tag: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            last_modified: DateTime::from_timestamp(secs, nanos).unwrap_or_default(),
            size,
            e_tag: e_tag.map(str::to_string),
            version: None,
        }
    }

    #[test]
    fn fingerprint_normalizes_etag_quotes_and_compares_full_timestamps() {
        let unquoted = FileFingerprint::from_meta(&meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_000,
            123_456_789,
            Some("0x8DB12345"),
        ));
        let quoted = FileFingerprint::from_meta(&meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_000,
            123_456_789,
            Some("\"0x8DB12345\""),
        ));
        assert_eq!(unquoted, quoted);

        let whole_sec = FileFingerprint::from_meta(&meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_000,
            0,
            None,
        ));
        let sub_sec = FileFingerprint::from_meta(&meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_000,
            123_456_789,
            None,
        ));
        assert_ne!(whole_sec, sub_sec);
    }

    #[test]
    fn overlapping_compaction_invalidates_latest_snapshot_hit() {
        let cached_fp = VersionFingerprint::Commit(FileFingerprint::from_meta(&meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_000,
            0,
            Some("etag-1"),
        )));
        let entries = vec![
            meta(
                "_delta_log/00000000000000000000.00000000000000000002.compacted.json",
                256,
                1_700_000_010,
                0,
                Some("etag-c"),
            ),
            meta(
                "_delta_log/00000000000000000001.json",
                128,
                1_700_000_000,
                0,
                Some("etag-1"),
            ),
        ];
        let summary = ListedLogSummary::from_entries(entries);
        assert_eq!(summary.max_version, Some(2));
        assert!(!summary.matches_cached(None, 1, &cached_fp));
    }

    #[test]
    fn checkpoint_fingerprint_supports_pruned_commit_json() {
        let checkpoint_meta = meta(
            "_delta_log/00000000000000000010.checkpoint.parquet",
            4096,
            1_700_000_100,
            0,
            Some("ckpt-etag"),
        );
        let summary = ListedLogSummary::from_entries(vec![checkpoint_meta.clone()]);
        let fp = summary.version_fingerprint(10);
        assert!(matches!(fp, Some(VersionFingerprint::Checkpoint(_))));
        if let Some(fp) = fp {
            assert!(summary.matches_cached(None, 10, &fp));
        }
    }

    #[test]
    fn should_replace_allows_recreated_lower_version_but_protects_from_time_travel() {
        assert!(should_replace_cached(None, None, false, 0, true, false));
        assert!(should_replace_cached(None, None, true, 0, true, false));
    }
}
