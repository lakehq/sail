// SPDX-License-Identifier: Apache-2.0

//! Cross-query Delta Lake snapshot cache with strict version validation.
//!
//! Avoids repeatedly re-reading `_last_checkpoint`, checkpoint Parquet files, and commit JSON
//! logs across queries when a table's version has not advanced.
//!
//! Cache keys are isolated through [`sail_cache::scope::try_scoped_table_path_with_policy`] so
//! sessions holding distinct vended storage credentials or in-memory object stores never
//! share entries, and entries are validated before reuse:
//! - For catalog-managed tables with a catalog-reported target version, validation compares the
//!   exact catalog-ratified [`CatalogManagedCommitSet`] and target version (zero object store
//!   I/O on hit). When the catalog supplies no target version, validation also verifies bounded
//!   filesystem freshness while retaining the commit-set check.
//! - For filesystem-discovered tables, validation performs a bounded `_delta_log` listing
//!   anchored at `_last_checkpoint` (capturing commits, complete checkpoints, and overlapping
//!   compactions), verifies that the cached version is still current and its commit, checkpoint,
//!   or compaction file fingerprint is unchanged, and rechecks the vended route policy after
//!   listing.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::arrow::array::{Array, Int64Array, MapArray, StringArray, StructArray};
use datafusion::arrow::datatypes::DataType as ArrowDataType;
use datafusion::common::ScalarValue;
use datafusion::execution::object_store::ObjectStoreUrl;
use futures::TryStreamExt;
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::basic::{Encoding, Type as ParquetType};
use parquet::file::metadata::ParquetMetaData;
use sail_cache::scope::{
    RouteCachePolicy, SessionExtensionCacheScope, can_cache_after_policy_check,
    try_scoped_table_path_with_policy, vended_table_cache_scope_with_version,
};
use sail_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use url::Url;

use crate::conversion::parse_optional_partition_value;
use crate::datasource::pruning::canonicalize_float_scalar;
use crate::delta_log::segment_files::LogSegmentFiles;
use crate::delta_log::{
    LogStoreRef, complete_checkpoint_file_sets, get_actions, list_delta_log_entries_from,
    parse_checkpoint_version_from_location, parse_commit_version_from_location,
    parse_compacted_json_versions_from_location, read_last_checkpoint_hint_from_store,
};
use crate::snapshot::{CatalogManagedCommitSet, DeltaSnapshot, DeltaSnapshotConfig};
use crate::spec::actions::stats_num_records;
use crate::spec::fields::{
    DV_FIELD_CARDINALITY, FIELD_NAME_DELETION_VECTOR, FIELD_NAME_PARTITION_VALUES,
    FIELD_NAME_PARTITION_VALUES_PARSED, FIELD_NAME_SIZE, FIELD_NAME_STATS, FIELD_NAME_STATS_PARSED,
    STATS_FIELD_NUM_RECORDS,
};
use crate::spec::{
    Action, DeltaResult, delta_log_file_path, is_json_checkpoint_filename, parse_commit_version,
    parse_version_prefix,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DeltaSnapshotCacheKey {
    scoped_path: String,
    catalog_managed: bool,
    table_id: Option<String>,
    require_files: bool,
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

/// Fingerprint of the full listed Delta log replay segment up to a target version,
/// covering the replay-base checkpoint (if any) and every commit/compaction file from the
/// replay base through the target version.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SegmentFingerprint {
    base_checkpoint: Option<(i64, Vec<(String, FileFingerprint)>)>,
    commits: Vec<(i64, FileFingerprint)>,
    compactions: Vec<(i64, i64, String, FileFingerprint)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SnapshotValidator {
    CatalogManaged(CatalogManagedCommitSet),
    CatalogManagedWithStorage {
        commits: CatalogManagedCommitSet,
        version: i64,
        fingerprint: SegmentFingerprint,
    },
    Filesystem {
        version: i64,
        fingerprint: SegmentFingerprint,
    },
}

#[derive(Clone)]
struct CachedDeltaSnapshot {
    snapshot: Arc<DeltaSnapshot>,
    authoritative: bool,
    validator: SnapshotValidator,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CheckpointSummaryCacheKey {
    scoped_path: String,
    table_id: String,
    checkpoint_version: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct PartitionRowSummary {
    /// Parsed partition values in `snapshot.physical_partition_columns()` order.
    pub partition_values: Vec<ScalarValue>,
    pub num_files: usize,
    pub num_rows: usize,
    pub total_bytes: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct CheckpointPartitionSummary {
    pub checkpoint_version: i64,
    pub partitions: Vec<PartitionRowSummary>,
}

#[derive(Debug, Default)]
struct TableKeyIndex {
    entries: HashMap<(String, Vec<String>), HashSet<DeltaSnapshotCacheKey>>,
    total_keys: usize,
    /// If many catalog aliases share live cache keys, invalidate all on the next
    /// catalog change instead of keeping an unbounded set of names.
    overflowed: bool,
}

#[derive(Debug)]
pub struct DeltaSnapshotCache {
    cache: Cache<DeltaSnapshotCacheKey, CachedDeltaSnapshot>,
    checkpoint_summaries: Cache<CheckpointSummaryCacheKey, Arc<CheckpointPartitionSummary>>,
    /// Secondary index mapping `(provider_id, normalized_catalog_table)` to cached snapshot keys
    /// so catalog-level DDL such as `RENAME TABLE` can invalidate snapshots without extra RPCs.
    table_keys: RwLock<TableKeyIndex>,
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

        let mut summary_builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
        if let Some(ttl) = ttl.map(Duration::from_secs) {
            summary_builder = summary_builder.time_to_live(ttl);
        }
        // Checkpoint versions coexist until eviction. Charge decoded partition keys,
        // with a minimum weight per entry to also enforce the snapshot count limit.
        let entries = max_entries.unwrap_or(256).min(1024);
        let minimum = SUMMARY_CACHE_BYTES / entries.max(1);
        summary_builder = summary_builder.max_capacity(minimum * entries).weigher(
            move |_: &CheckpointSummaryCacheKey, summary: &Arc<CheckpointPartitionSummary>| {
                let mut bytes = size_of_val(summary.as_ref());
                for row in &summary.partitions {
                    let keys = ScalarValue::size_of_vec(&row.partition_values)
                        - size_of_val(&row.partition_values);
                    bytes = bytes.saturating_add(size_of_val(row)).saturating_add(keys);
                }
                u32::try_from(bytes).unwrap_or(u32::MAX).max(minimum as u32)
            },
        );

        Self {
            cache: builder.build(),
            checkpoint_summaries: summary_builder.build(),
            table_keys: RwLock::new(TableKeyIndex::default()),
        }
    }

    fn record_table_key(
        &self,
        catalog_table: Option<(&str, &[String])>,
        key: &DeltaSnapshotCacheKey,
    ) {
        let Some((provider_id, table_parts)) = catalog_table else {
            return;
        };
        if table_parts.is_empty() {
            return;
        }
        let index_key = (
            provider_id.to_ascii_lowercase(),
            table_parts
                .iter()
                .map(|part| part.to_ascii_lowercase())
                .collect::<Vec<_>>(),
        );
        if let Ok(mut table_keys) = self.table_keys.write() {
            if table_keys.overflowed {
                return;
            }
            let inserted = table_keys
                .entries
                .entry(index_key)
                .or_default()
                .insert(key.clone());
            if inserted {
                table_keys.total_keys += 1;
            }
            // Keep secondary index memory bounded alongside the underlying LRU/TTL cache,
            // even when many keys accumulate under a small number of tables.
            if table_keys.total_keys > self.cache.entry_count() as usize + 64 {
                self.cache.run_pending_tasks();
                let mut live_keys = 0usize;
                table_keys.entries.retain(|_, cached_keys| {
                    cached_keys.retain(|existing| self.cache.contains_key(existing));
                    live_keys += cached_keys.len();
                    !cached_keys.is_empty()
                });
                table_keys.total_keys = live_keys;
                if live_keys > self.cache.entry_count() as usize + 64 {
                    *table_keys = TableKeyIndex {
                        overflowed: true,
                        ..Default::default()
                    };
                }
            }
        }
    }

    /// Invalidates all cached snapshots associated with any of `catalog_tables` in `provider_id`.
    ///
    /// Matches both exact normalized paths and shorter suffixes (e.g. `["sail", "db", "t"]` vs
    /// `["sail", "main", "db", "t"]` or `["db", "t"]`) recorded under the same `provider_id` by
    /// stripping a leading `provider_id` segment before suffix comparison.
    pub fn invalidate_tables(&self, provider_id: &str, catalog_tables: &[Vec<String>]) {
        if catalog_tables.is_empty() {
            return;
        }
        let normalized_provider = provider_id.to_ascii_lowercase();
        let normalized_targets: Vec<Vec<String>> = catalog_tables
            .iter()
            .filter(|parts| !parts.is_empty())
            .map(|parts| {
                parts
                    .iter()
                    .map(|part| part.to_ascii_lowercase())
                    .collect::<Vec<_>>()
            })
            .collect();
        if normalized_targets.is_empty() {
            return;
        }

        let mut keys_to_invalidate = Vec::new();
        if let Ok(mut table_keys) = self.table_keys.write() {
            if table_keys.overflowed {
                self.cache.invalidate_all();
                *table_keys = TableKeyIndex::default();
                return;
            }
            let mut removed_keys = 0usize;
            table_keys
                .entries
                .retain(|(indexed_provider, indexed_parts), cached_keys| {
                    if indexed_provider != &normalized_provider {
                        return true;
                    }
                    let indexed_rel = strip_provider_prefix(indexed_parts, &normalized_provider);
                    let matches = normalized_targets.iter().any(|target| {
                        let target_rel = strip_provider_prefix(target, &normalized_provider);
                        !indexed_rel.is_empty()
                            && !target_rel.is_empty()
                            && (indexed_rel == target_rel
                                || target_rel.ends_with(indexed_rel)
                                || indexed_rel.ends_with(target_rel))
                    });
                    if matches {
                        removed_keys += cached_keys.len();
                        keys_to_invalidate.extend(cached_keys.iter().cloned());
                        false
                    } else {
                        true
                    }
                });
            table_keys.total_keys = table_keys.total_keys.saturating_sub(removed_keys);
        }
        for key in keys_to_invalidate {
            self.cache.invalidate(&key);
        }
    }

    /// Invalidates all cached snapshots whose table URL matches `location`.
    pub fn invalidate_location(&self, location: &str) {
        let Some(target) = normalize_table_location(location) else {
            return;
        };
        let matching_keys: HashSet<DeltaSnapshotCacheKey> = self
            .cache
            .iter()
            .filter_map(|(key, cached)| {
                let cached_loc = normalize_table_location(cached.snapshot.table_url().as_str())?;
                (cached_loc == target).then(|| (*key).clone())
            })
            .collect();
        if matching_keys.is_empty() {
            return;
        }
        for key in &matching_keys {
            self.cache.invalidate(key);
        }
        if let Ok(mut table_keys) = self.table_keys.write() {
            let mut removed_keys = 0usize;
            table_keys.entries.retain(|_, cached_keys| {
                let before = cached_keys.len();
                cached_keys.retain(|key| !matching_keys.contains(key));
                removed_keys += before - cached_keys.len();
                !cached_keys.is_empty()
            });
            table_keys.total_keys = table_keys.total_keys.saturating_sub(removed_keys);
        }
    }
}

fn strip_provider_prefix<'a>(parts: &'a [String], provider_id: &str) -> &'a [String] {
    if parts.len() > 1 && parts[0] == provider_id {
        &parts[1..]
    } else {
        parts
    }
}

fn normalize_table_location(location: &str) -> Option<String> {
    let trimmed = location.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(url) = Url::parse(trimmed) {
        let scheme = sail_common_datafusion::catalog::canonical_storage_scheme(url.scheme());
        let raw_authority = url.authority().to_ascii_lowercase();
        let authority = if scheme == "file" && raw_authority == "localhost" {
            ""
        } else {
            raw_authority.as_str()
        };
        let decoded_path = object_store::path::Path::from_url_path(url.path())
            .ok()
            .map(|path| path.as_ref().to_string());
        let path = match decoded_path.as_deref() {
            Some(decoded) => decoded,
            None => url.path().trim_matches('/'),
        };
        let mut normalized = if path.is_empty() {
            format!("{scheme}://{authority}")
        } else {
            format!("{scheme}://{authority}/{path}")
        };
        if normalized.ends_with("://") {
            normalized.push('/');
        }
        return Some(normalized);
    }
    if trimmed.starts_with('/') {
        let stripped = trimmed.trim_end_matches('/');
        return Some(if stripped.is_empty() {
            "file:///".to_string()
        } else {
            format!("file://{stripped}")
        });
    }
    Some(trimmed.trim_end_matches('/').to_string())
}

struct CacheScopeGuard {
    key: DeltaSnapshotCacheKey,
    pre_version: u64,
    pre_policy: RouteCachePolicy,
}

#[derive(Debug, Clone)]
struct ListedLogSummary {
    listed_offset: i64,
    max_version: Option<i64>,
    commit_fingerprints: Vec<(i64, FileFingerprint)>,
    checkpoint_fingerprints: Vec<(i64, Vec<(String, FileFingerprint)>)>,
    compaction_fingerprints: Vec<(i64, i64, String, FileFingerprint)>,
}

impl ListedLogSummary {
    fn from_entries(listed_offset: i64, entries: Vec<ObjectMeta>) -> Self {
        let mut max_version: Option<i64> = None;
        let mut commit_fingerprints: Vec<(i64, FileFingerprint)> = Vec::new();
        let mut checkpoint_candidates: Vec<ObjectMeta> = Vec::new();
        let mut compaction_fingerprints: Vec<(i64, i64, String, FileFingerprint)> = Vec::new();
        for meta in entries {
            if let Some(v) = parse_commit_version_from_location(&meta.location) {
                max_version = Some(max_version.map_or(v, |prev| prev.max(v)));
                commit_fingerprints.push((v, FileFingerprint::from_meta(&meta)));
            } else if parse_checkpoint_version_from_location(&meta.location).is_some() {
                checkpoint_candidates.push(meta);
            } else if let Some((start, end)) =
                parse_compacted_json_versions_from_location(&meta.location)
            {
                max_version = Some(max_version.map_or(end, |prev| prev.max(end)));
                compaction_fingerprints.push((
                    start,
                    end,
                    meta.location.to_string(),
                    FileFingerprint::from_meta(&meta),
                ));
            }
        }
        commit_fingerprints.sort_by_key(|(v, _)| *v);
        compaction_fingerprints.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });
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
        checkpoint_fingerprints.sort_by_key(|(v, _)| *v);
        Self {
            listed_offset,
            max_version,
            commit_fingerprints,
            checkpoint_fingerprints,
            compaction_fingerprints,
        }
    }

    fn has_complete_replay_base(&self, target_version: Option<i64>) -> bool {
        if self.listed_offset == 0 {
            return true;
        }
        let Some(limit) = target_version.or(self.max_version) else {
            return false;
        };
        self.checkpoint_fingerprints
            .iter()
            .any(|(v, _)| *v <= limit)
    }

    fn segment_fingerprint(&self, version: i64) -> Option<SegmentFingerprint> {
        let base_checkpoint = self
            .checkpoint_fingerprints
            .iter()
            .rev()
            .find(|(v, _)| *v <= version)
            .cloned();
        if base_checkpoint.is_none() && self.listed_offset > 0 {
            return None;
        }
        let min_commit_version = base_checkpoint.as_ref().map_or(0, |(v, _)| *v);
        let commits: Vec<(i64, FileFingerprint)> = self
            .commit_fingerprints
            .iter()
            .filter(|(v, _)| *v >= min_commit_version && *v <= version)
            .cloned()
            .collect();
        let compactions: Vec<(i64, i64, String, FileFingerprint)> = self
            .compaction_fingerprints
            .iter()
            .filter(|(_, end, _, _)| *end >= min_commit_version && *end <= version)
            .cloned()
            .collect();
        let has_terminal = commits.iter().any(|(v, _)| *v == version)
            || base_checkpoint.as_ref().is_some_and(|(v, _)| *v == version)
            || compactions.iter().any(|(_, end, _, _)| *end == version);
        if !has_terminal {
            return None;
        }
        Some(SegmentFingerprint {
            base_checkpoint,
            commits,
            compactions,
        })
    }

    fn matches_cached(
        &self,
        requested_version: Option<i64>,
        cached_version: i64,
        cached_fp: &SegmentFingerprint,
    ) -> bool {
        let version_unchanged = match requested_version {
            None => self.max_version == Some(cached_version),
            Some(v) => v == cached_version,
        };
        version_unchanged
            && self
                .segment_fingerprint(cached_version)
                .is_some_and(|fp| fp == *cached_fp)
    }
}

/// Lists `_delta_log` entries starting from a bounded offset anchored at `_last_checkpoint`
/// (matching `latest_version_from_listing`), falling back to offset `0` if the bounded listing
/// finds no versions or no complete replay-base checkpoint (e.g., after a table is recreated at a
/// lower version or when `_last_checkpoint` is stale).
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
    let summary = ListedLogSummary::from_entries(offset_version, entries);
    if (summary.max_version.is_none() || !summary.has_complete_replay_base(requested_version))
        && offset_version > 0
    {
        let entries = list_delta_log_entries_from(store, 0).await.ok()?;
        return Some(ListedLogSummary::from_entries(0, entries));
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
    require_files: bool,
) -> Option<CacheScopeGuard>
where
    C: SessionExtensionAccessor + ?Sized,
{
    if table_url.scheme().eq_ignore_ascii_case("memory") {
        return None;
    }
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
            require_files,
        },
        pre_version,
        pre_policy,
    })
}

// Limit batch reuse to filesystem snapshots in the same path-based cache
// scope. Memory stores, catalog-specific keys and uncached snapshots bypass it.
fn replay_header(
    ctx: &impl SessionExtensionAccessor,
    snapshot: &Arc<DeltaSnapshot>,
) -> Option<(CacheScopeGuard, SegmentFingerprint)> {
    let guard = compute_cache_scope(ctx, snapshot.table_url(), false, None, false)?;
    let cache = ctx.session_config().get_extension::<DeltaSnapshotCache>()?;
    let cached = cache.cache.get(&guard.key)?;
    let SnapshotValidator::Filesystem { fingerprint, .. } = cached.validator else {
        return None;
    };
    Arc::ptr_eq(snapshot, &cached.snapshot).then_some((guard, fingerprint))
}

pub(crate) fn can_cache_replay(
    ctx: &impl SessionExtensionAccessor,
    snapshot: &Arc<DeltaSnapshot>,
) -> bool {
    replay_header(ctx, snapshot).is_some()
}

/// Replay reads the commits after snapshot resolution. Recheck the segment
/// before publishing its batches, just as for a newly materialized snapshot.
pub(crate) async fn replay_matches_snapshot(
    ctx: &impl SessionExtensionAccessor,
    store: Arc<dyn ObjectStore>,
    snapshot: &Arc<DeltaSnapshot>,
) -> bool {
    let url = snapshot.table_url();
    let Some((guard, fingerprint)) = replay_header(ctx, snapshot) else {
        return false;
    };
    let Some(summary) = list_bounded_log_summary(store, None).await else {
        return false;
    };
    let (post_version, post_policy) =
        vended_table_cache_scope_with_version(&ctx.session_config(), url);
    can_cache_after_policy_check(
        guard.pre_version,
        &guard.pre_policy,
        post_version,
        &post_policy,
    ) && summary.matches_cached(None, snapshot.version(), &fingerprint)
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
    // `require_files` changes downstream planning (eager active-file scan vs metadata-as-data
    // replay), so entries with different `require_files` modes are not interchangeable.
    if cached_cfg.require_files != config.require_files {
        return false;
    }
    // Full-state replay (`require_files == true`) always loads transaction actions.
    if config.require_transactions && !cached_cfg.require_transactions && !cached_cfg.require_files
    {
        return false;
    }
    true
}

fn should_replace_cached(
    existing: Option<&CachedDeltaSnapshot>,
    requested_version: Option<i64>,
    invalidated_stale: bool,
    new_version: i64,
    require_transactions: bool,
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
            && (require_transactions || !existing.snapshot.load_config().require_transactions)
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
    catalog_table: Option<(&str, &[String])>,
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
    let catalog_target_version = config
        .catalog_managed_commits
        .as_ref()
        .and_then(|commits| version.or_else(|| commits.latest_replay_version()));
    // Catalog-only reuse requires both a catalog-reported target version and a stable catalog
    // `table_id` so recreating a table at the same URL with an empty commit set cannot collide.
    let catalog_only_validation_allowed = table_id.is_some() && catalog_target_version.is_some();
    let needs_storage_validation = !catalog_managed || !catalog_only_validation_allowed;
    let scope_guard = compute_cache_scope(
        ctx,
        table_url,
        catalog_managed,
        table_id,
        config.require_files,
    );

    let mut pre_replay_summary: Option<ListedLogSummary> = None;
    let mut invalidated_stale = false;

    if let Some(guard) = scope_guard.as_ref() {
        let cached = cache.cache.get(&guard.key);
        if let Some(cached) = cached.as_ref() {
            if let Some(commits) = config.catalog_managed_commits.as_ref()
                && catalog_only_validation_allowed
                && let Some(target_version) = catalog_target_version
            {
                let validator_matches = target_version == cached.snapshot.version()
                    && matches!(
                        &cached.validator,
                        SnapshotValidator::CatalogManaged(cached_commits) if cached_commits == commits
                    );
                if validator_matches && satisfies_requirements(cached, config, authoritative) {
                    cache.record_table_key(catalog_table, &guard.key);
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
            } else {
                let storage_validator = match &cached.validator {
                    SnapshotValidator::Filesystem {
                        version: cached_version,
                        fingerprint: cached_fp,
                    } if !catalog_managed => Some((*cached_version, cached_fp)),
                    SnapshotValidator::CatalogManagedWithStorage {
                        commits: cached_commits,
                        version: cached_version,
                        fingerprint: cached_fp,
                    } if config.catalog_managed_commits.as_ref() == Some(cached_commits) => {
                        Some((*cached_version, cached_fp))
                    }
                    _ => None,
                };
                if let Some((cached_version, cached_fp)) = storage_validator {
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
                            && version.is_none_or(|v| v == cached_version)
                            && summary.matches_cached(version, cached_version, cached_fp)
                            && satisfies_requirements(cached, config, authoritative)
                        {
                            cache.record_table_key(catalog_table, &guard.key);
                            debug!(
                                "Delta snapshot cache HIT (storage-validated) for {} at version {}",
                                table_url, cached_version
                            );
                            return Ok(Arc::clone(&cached.snapshot));
                        }
                        if version.is_none()
                            && !summary.matches_cached(None, cached_version, cached_fp)
                        {
                            invalidated_stale = true;
                        }
                        pre_replay_summary = Some(summary);
                    }
                } else {
                    if version.is_none() {
                        invalidated_stale = true;
                    }
                    if needs_storage_validation {
                        let store = log_store.object_store(None);
                        pre_replay_summary = list_bounded_log_summary(store, version).await;
                    }
                }
            }
        } else if needs_storage_validation {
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
        let validator = if let Some(commits) = config.catalog_managed_commits.as_ref()
            && catalog_only_validation_allowed
        {
            Some(SnapshotValidator::CatalogManaged(commits.clone()))
        } else if let Some(pre_summary) = pre_replay_summary {
            // Bracket replay with a post-replay LIST from the same metadata source; only cache
            // when the commit, checkpoint, or compaction identity for `snapshot.version()`
            // matches before and after replay.
            let store = log_store.object_store(None);
            match list_bounded_log_summary(store, Some(snapshot.version())).await {
                Some(post_summary) => {
                    let pre_fp = pre_summary.segment_fingerprint(snapshot.version());
                    let post_fp = post_summary.segment_fingerprint(snapshot.version());
                    match (pre_fp, post_fp) {
                        (Some(pre_fp), Some(post_fp)) if pre_fp == post_fp => {
                            if let Some(commits) = config.catalog_managed_commits.as_ref() {
                                Some(SnapshotValidator::CatalogManagedWithStorage {
                                    commits: commits.clone(),
                                    version: snapshot.version(),
                                    fingerprint: post_fp,
                                })
                            } else {
                                Some(SnapshotValidator::Filesystem {
                                    version: snapshot.version(),
                                    fingerprint: post_fp,
                                })
                            }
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
                    config.require_transactions,
                    authoritative,
                ) {
                    cache.cache.insert(
                        guard.key.clone(),
                        CachedDeltaSnapshot {
                            snapshot: Arc::clone(&snapshot),
                            authoritative,
                            validator,
                        },
                    );
                    cache.record_table_key(catalog_table, &guard.key);
                }
            }
        } else if invalidated_stale {
            cache.cache.invalidate(&guard.key);
        }
    }

    Ok(snapshot)
}

const SUMMARY_CACHE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_SUMMARY_PARTITIONS: usize = 65_536;
const MAX_SUMMARY_TAIL_COMMITS: usize = 50;
// Bound the checkpoint projection and the JSON tail separately on the driver.
// Leave larger inputs to streaming replay and use the existing estimate fallback.
const MAX_SUMMARY_INPUT_BYTES: u64 = 16 * 1024 * 1024;

fn remaining_projection_budget(
    mut bytes: u64,
    metadata: &ParquetMetaData,
    leaves: &[usize],
) -> Option<u64> {
    for group in metadata.row_groups() {
        for &leaf in leaves {
            let chunk = group.columns().get(leaf)?;
            // Dictionary and prefix encodings can expand far beyond the uncompressed pages.
            let mut size = u64::try_from(chunk.uncompressed_size()).ok()?;
            if chunk.column_type() == ParquetType::BYTE_ARRAY {
                if let Some(expanded) = chunk.unencoded_byte_array_data_bytes() {
                    size = size.max(u64::try_from(expanded).ok()?);
                } else if chunk.dictionary_page_offset().is_some()
                    || chunk.encodings().any(|encoding| {
                        matches!(
                            encoding,
                            Encoding::PLAIN_DICTIONARY
                                | Encoding::RLE_DICTIONARY
                                | Encoding::DELTA_BYTE_ARRAY
                        )
                    })
                {
                    return None;
                }
            }
            bytes = bytes.checked_sub(size)?;
        }
    }
    Some(bytes)
}

#[derive(Default, Clone, Copy)]
struct PartitionAcc {
    num_files: usize,
    num_rows: usize,
    total_bytes: usize,
}

/// Lazily loads and caches a narrow-projection partition row/byte summary from the latest
/// Parquet checkpoint (plus V2 sidecars) at or below `snapshot.version()`, then overlays any
/// bounded tail JSON commits.
///
/// Only reads `add.size`, `add.stats_parsed.numRecords`, `add.deletionVector.cardinality`, and
/// `add.partitionValues_parsed` (falling back to `add.stats`/`add.partitionValues` only if
/// parsed columns are absent from the checkpoint Parquet schema).
pub(crate) async fn load_checkpoint_partition_summary<C>(
    ctx: &C,
    log_store: &LogStoreRef,
    snapshot: &DeltaSnapshot,
    segment: &LogSegmentFiles,
) -> Option<Arc<CheckpointPartitionSummary>>
where
    C: SessionExtensionAccessor + ?Sized,
{
    if snapshot.load_config().catalog_managed_commits.is_some()
        || segment.tail_commit_bytes > MAX_SUMMARY_INPUT_BYTES
    {
        return None;
    }
    let metadata_size_hint = ctx
        .session_config()
        .options()
        .execution
        .parquet
        .metadata_size_hint;

    let checkpoint_version = segment
        .checkpoint_files
        .iter()
        .filter_map(|f| parse_version_prefix(f))
        .max()?;
    let parquet_files: Vec<String> = segment
        .checkpoint_files
        .iter()
        .filter(|f| !is_json_checkpoint_filename(f))
        .chain(segment.sidecar_files.iter())
        .cloned()
        .collect();
    if parquet_files.is_empty() {
        return None;
    }

    let mut tail_versions: Vec<i64> = segment
        .commit_files
        .iter()
        .filter_map(|f| parse_commit_version(f))
        .filter(|&v| v > checkpoint_version && v <= snapshot.version())
        .collect();
    tail_versions.sort_unstable();
    tail_versions.dedup();
    if tail_versions.len() > MAX_SUMMARY_TAIL_COMMITS
        || i64::try_from(tail_versions.len()).ok()? != snapshot.version() - checkpoint_version
    {
        return None;
    }

    let table_url = &log_store.config().location;
    let table_id = snapshot.metadata().id().to_string();
    let cache = ctx.session_config().get_extension::<DeltaSnapshotCache>();
    let cache_key = if !table_url.scheme().eq_ignore_ascii_case("memory") {
        object_store_url_for_table(table_url).and_then(|object_store_url| {
            let scope_ctx = SessionExtensionCacheScope(ctx);
            let (_, _, scoped_path) =
                try_scoped_table_path_with_policy(&object_store_url, &scope_ctx, table_url);
            scoped_path.map(|scoped_path| CheckpointSummaryCacheKey {
                scoped_path: scoped_path.to_string(),
                table_id: table_id.clone(),
                checkpoint_version,
            })
        })
    } else {
        None
    };

    let (base_summary, cache_miss) = if let (Some(cache), Some(key)) = (&cache, &cache_key)
        && let Some(hit) = cache.checkpoint_summaries.get(key)
    {
        debug!(
            "Delta checkpoint partition summary cache HIT for {} at checkpoint {}",
            table_url, checkpoint_version
        );
        (hit, false)
    } else {
        let computed = compute_checkpoint_partition_summary(
            log_store,
            snapshot,
            checkpoint_version,
            &parquet_files,
            metadata_size_hint,
        )
        .await?;
        (Arc::new(computed), true)
    };

    let summary = if tail_versions.is_empty() {
        Arc::clone(&base_summary)
    } else {
        Arc::new(
            overlay_tail_commits_on_summary(
                log_store,
                snapshot,
                base_summary.as_ref(),
                &tail_versions,
            )
            .await?,
        )
    };
    // Only publish a summary after confirming the snapshot still uses the checkpoint schema.
    if cache_miss && let (Some(cache), Some(key)) = (&cache, cache_key) {
        cache.checkpoint_summaries.insert(key, base_summary);
    }
    Some(summary)
}

async fn compute_checkpoint_partition_summary(
    log_store: &LogStoreRef,
    snapshot: &DeltaSnapshot,
    checkpoint_version: i64,
    parquet_files: &[String],
    metadata_size_hint: Option<usize>,
) -> Option<CheckpointPartitionSummary> {
    let store = log_store.root_object_store(None);
    let table_root =
        object_store::path::Path::from_url_path(log_store.config().location.path()).ok()?;
    let partition_cols = snapshot.physical_partition_columns();
    let partition_types: Vec<ArrowDataType> = partition_cols
        .iter()
        .map(|col| {
            snapshot
                .schema()
                .field_with_name(&col.logical_name)
                .ok()
                .map(|f| f.data_type().clone())
        })
        .collect::<Option<Vec<_>>>()?;

    let mut acc_map: HashMap<Vec<ScalarValue>, PartitionAcc> = HashMap::new();

    let mut remaining = MAX_SUMMARY_INPUT_BYTES;
    for filename in parquet_files {
        let path = delta_log_file_path(&table_root, filename);
        let meta = store.head(&path).await.ok()?;
        let reader =
            ObjectStoreParquetReader::new(Arc::clone(&store), path, meta.size, metadata_size_hint);
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await.ok()?;
        let schema_descr = builder.parquet_schema();

        let mut leaf_indices: Vec<usize> = Vec::new();
        let mut has_stats_parsed_num_records = false;
        let mut has_partition_parsed = false;
        for col in schema_descr.columns() {
            let parts = col.path().parts();
            if parts == ["add", FIELD_NAME_STATS_PARSED, STATS_FIELD_NUM_RECORDS] {
                has_stats_parsed_num_records = true;
            }
            if parts.len() >= 2
                && parts[0] == "add"
                && parts[1] == FIELD_NAME_PARTITION_VALUES_PARSED
            {
                has_partition_parsed = true;
            }
        }

        for (idx, col) in schema_descr.columns().iter().enumerate() {
            let parts = col.path().parts();
            if parts.first().map(String::as_str) != Some("add") {
                continue;
            }
            let keep = match parts {
                [_, f] if f == FIELD_NAME_SIZE => true,
                [_, f, sub] if f == FIELD_NAME_STATS_PARSED && sub == STATS_FIELD_NUM_RECORDS => {
                    true
                }
                [_, f] if !has_stats_parsed_num_records && f == FIELD_NAME_STATS => true,
                [_, f, sub] if f == FIELD_NAME_DELETION_VECTOR && sub == DV_FIELD_CARDINALITY => {
                    true
                }
                [_, f, sub]
                    if !partition_cols.is_empty()
                        && has_partition_parsed
                        && f == FIELD_NAME_PARTITION_VALUES_PARSED
                        && partition_cols.iter().any(|p| p.physical_name == *sub) =>
                {
                    true
                }
                [_, f, ..]
                    if !partition_cols.is_empty()
                        && !has_partition_parsed
                        && f == FIELD_NAME_PARTITION_VALUES =>
                {
                    true
                }
                _ => false,
            };
            if keep {
                leaf_indices.push(idx);
            }
        }

        if leaf_indices.is_empty() {
            continue;
        }
        remaining = remaining_projection_budget(remaining, builder.metadata(), &leaf_indices)?;
        let mask = ProjectionMask::leaves(schema_descr, leaf_indices);
        let mut stream = builder.with_projection(mask).build().ok()?;

        while let Some(batch) = stream.try_next().await.ok()? {
            let Some(add_col) = batch
                .column_by_name("add")
                .and_then(|c| c.as_any().downcast_ref::<StructArray>())
            else {
                continue;
            };
            let sizes = add_col
                .column_by_name(FIELD_NAME_SIZE)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
            let parsed_num_records = add_col
                .column_by_name(FIELD_NAME_STATS_PARSED)
                .and_then(|c| c.as_any().downcast_ref::<StructArray>())
                .and_then(|s| s.column_by_name(STATS_FIELD_NUM_RECORDS))
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
            let stats_json = add_col
                .column_by_name(FIELD_NAME_STATS)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());
            let dv_struct = add_col
                .column_by_name(FIELD_NAME_DELETION_VECTOR)
                .and_then(|c| c.as_any().downcast_ref::<StructArray>());
            let dv_card = dv_struct
                .and_then(|s| s.column_by_name(DV_FIELD_CARDINALITY))
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
            let pv_parsed = add_col
                .column_by_name(FIELD_NAME_PARTITION_VALUES_PARSED)
                .and_then(|c| c.as_any().downcast_ref::<StructArray>());
            let pv_map = add_col
                .column_by_name(FIELD_NAME_PARTITION_VALUES)
                .and_then(|c| c.as_any().downcast_ref::<MapArray>());

            for row in 0..add_col.len() {
                if add_col.is_null(row) {
                    continue;
                }
                let size_bytes = sizes
                    .filter(|arr| !arr.is_null(row))
                    .and_then(|arr| usize::try_from(arr.value(row)).ok())
                    .unwrap_or(0);
                let physical_rows = parsed_num_records
                    .filter(|arr| !arr.is_null(row))
                    .and_then(|arr| usize::try_from(arr.value(row)).ok())
                    .or_else(|| {
                        stats_json
                            .filter(|arr| !arr.is_null(row))
                            .and_then(|arr| stats_num_records(arr.value(row)).ok().flatten())
                            .and_then(|count| usize::try_from(count).ok())
                    });
                let deleted = if dv_struct.is_some_and(|dv| !dv.is_null(row)) {
                    dv_card
                        .filter(|arr| !arr.is_null(row))
                        .and_then(|arr| usize::try_from(arr.value(row)).ok())
                } else {
                    Some(0)
                };
                let (logical_rows, live_bytes) = match (physical_rows, deleted) {
                    (Some(phys), Some(del)) if del <= phys => {
                        let logical = phys - del;
                        let live = if logical == 0 {
                            0
                        } else if logical == phys {
                            size_bytes
                        } else {
                            ((size_bytes as u128 * logical as u128).div_ceil(phys as u128)) as usize
                        };
                        (logical, live)
                    }
                    _ => return None,
                };

                let key = extract_partition_key_for_row(
                    row,
                    &partition_cols,
                    &partition_types,
                    pv_parsed,
                    pv_map,
                )?;
                let entry = acc_map.entry(key).or_default();
                entry.num_files = entry.num_files.saturating_add(1);
                entry.num_rows = entry.num_rows.saturating_add(logical_rows);
                entry.total_bytes = entry.total_bytes.saturating_add(live_bytes);
                if acc_map.len() > MAX_SUMMARY_PARTITIONS {
                    return None;
                }
            }
        }
    }

    let mut partitions = Vec::with_capacity(acc_map.len());
    for (partition_values, acc) in acc_map {
        partitions.push(PartitionRowSummary {
            partition_values,
            num_files: acc.num_files,
            num_rows: acc.num_rows,
            total_bytes: acc.total_bytes,
        });
    }
    Some(CheckpointPartitionSummary {
        checkpoint_version,
        partitions,
    })
}

fn extract_partition_key_for_row(
    row: usize,
    partition_cols: &[crate::schema::PhysicalPartitionColumn],
    partition_types: &[ArrowDataType],
    pv_parsed: Option<&StructArray>,
    pv_map: Option<&MapArray>,
) -> Option<Vec<ScalarValue>> {
    if partition_cols.is_empty() {
        return Some(Vec::new());
    }
    if let Some(pv_parsed) = pv_parsed {
        // The projection omitted the raw map. A missing struct is not a NULL partition.
        if pv_parsed.is_null(row) {
            return None;
        }
        let mut key = Vec::with_capacity(partition_cols.len());
        for (col, expected_dt) in partition_cols.iter().zip(partition_types) {
            let arr = pv_parsed.column_by_name(&col.physical_name)?;
            let sv = if arr.is_null(row) {
                ScalarValue::try_new_null(expected_dt).ok()?
            } else {
                let raw = ScalarValue::try_from_array(arr.as_ref(), row).ok()?;
                let casted = if raw.data_type() == *expected_dt {
                    raw
                } else {
                    raw.cast_to(expected_dt).ok()?
                };
                canonicalize_float_scalar(casted)
            };
            key.push(sv);
        }
        return Some(key);
    }
    if let Some(pv_map) = pv_map {
        let mut raw_map: HashMap<String, Option<String>> = HashMap::new();
        if !pv_map.is_null(row) {
            let entry = pv_map.value(row);
            let keys = entry.column(0).as_any().downcast_ref::<StringArray>()?;
            let vals = entry.column(1).as_any().downcast_ref::<StringArray>()?;
            for i in 0..keys.len() {
                if !keys.is_null(i) {
                    let val = (!vals.is_null(i)).then(|| vals.value(i).to_string());
                    raw_map.insert(keys.value(i).to_string(), val);
                }
            }
        }
        let mut key = Vec::with_capacity(partition_cols.len());
        for (col, expected_dt) in partition_cols.iter().zip(partition_types) {
            let raw = raw_map.get(&col.physical_name).and_then(Option::as_deref);
            let sv = parse_optional_partition_value(raw, expected_dt).ok()?;
            key.push(canonicalize_float_scalar(sv));
        }
        return Some(key);
    }
    None
}

async fn overlay_tail_commits_on_summary(
    log_store: &LogStoreRef,
    snapshot: &DeltaSnapshot,
    base: &CheckpointPartitionSummary,
    tail_versions: &[i64],
) -> Option<CheckpointPartitionSummary> {
    let partition_cols = snapshot.physical_partition_columns();
    let partition_types: Vec<ArrowDataType> = partition_cols
        .iter()
        .map(|col| {
            snapshot
                .schema()
                .field_with_name(&col.logical_name)
                .ok()
                .map(|f| f.data_type().clone())
        })
        .collect::<Option<Vec<_>>>()?;

    let mut acc_map: HashMap<Vec<ScalarValue>, PartitionAcc> = base
        .partitions
        .iter()
        .map(|p| {
            (
                p.partition_values.clone(),
                PartitionAcc {
                    num_files: p.num_files,
                    num_rows: p.num_rows,
                    total_bytes: p.total_bytes,
                },
            )
        })
        .collect();

    for &ver in tail_versions {
        let bytes = log_store.read_commit_entry(ver).await.ok()??;
        let actions = get_actions(ver, &bytes).ok()?;
        // Delta actions within a commit are unordered. Remove old files before counting
        // replacements so a full partition overwrite needs no per-file removal statistics.
        let mut unknown_removals = HashSet::new();
        let mut has_removals = false;
        for action in &actions {
            // An overwrite can change partition keys without changing the table ID.
            if matches!(action, Action::Metadata(_)) {
                return None;
            }
            let Action::Remove(remove) = action else {
                continue;
            };
            has_removals = true;
            let key = if partition_cols.is_empty() {
                Vec::new()
            } else {
                partition_key_from_map(
                    remove.partition_values.as_ref()?,
                    &partition_cols,
                    &partition_types,
                )?
            };
            let entry = acc_map.get_mut(&key)?;
            entry.num_files = entry.num_files.checked_sub(1)?;
            if entry.num_files == 0 {
                acc_map.remove(&key);
                unknown_removals.remove(&key);
                continue;
            }
            let removed_rows = remove
                .stats
                .as_deref()
                .and_then(|s| stats_num_records(s).ok().flatten())
                .and_then(|count| {
                    let phys = usize::try_from(count).ok()?;
                    let del = remove
                        .deletion_vector
                        .as_ref()
                        .map(|dv| usize::try_from(dv.cardinality).ok())
                        .unwrap_or(Some(0))?;
                    phys.checked_sub(del)
                });
            if let Some(rows) = removed_rows {
                entry.num_rows = entry.num_rows.checked_sub(rows)?;
            } else {
                unknown_removals.insert(key);
            }
            if let Some(size) = remove.size.and_then(|s| usize::try_from(s).ok()) {
                entry.total_bytes = entry.total_bytes.saturating_sub(size);
            }
        }
        if !unknown_removals.is_empty() {
            return None;
        }
        // A re-added logical file can carry dataChange=true. Without paths or a
        // file-count check, only blind appends and new partitions are unambiguous.
        if snapshot.validated_version_checksum().is_none()
            && !acc_map.is_empty()
            && !actions.iter().any(|action| {
                matches!(action, Action::CommitInfo(info) if info.is_blind_append == Some(true))
            })
        {
            for action in &actions {
                if let Action::Add(add) = action
                    && (has_removals || add.data_change)
                    && acc_map.contains_key(&partition_key_from_map(
                        &add.partition_values,
                        &partition_cols,
                        &partition_types,
                    )?)
                {
                    return None;
                }
            }
        }
        for action in actions {
            let Action::Add(add) = action else {
                continue;
            };
            // Without removals, a dataChange=false Add only refreshes file metadata.
            if !has_removals && !add.data_change {
                continue;
            }
            let key =
                partition_key_from_map(&add.partition_values, &partition_cols, &partition_types)?;
            let logical_rows = add.num_logical_records()?;
            let size_bytes = usize::try_from(add.size).unwrap_or(0);
            let live_bytes = if let Some(dv) = &add.deletion_vector
                && let Ok(del) = usize::try_from(dv.cardinality)
                && let Some(phys) = logical_rows.checked_add(del)
                && phys > 0
            {
                ((size_bytes as u128 * logical_rows as u128).div_ceil(phys as u128)) as usize
            } else {
                size_bytes
            };
            let entry = acc_map.entry(key).or_default();
            entry.num_files = entry.num_files.saturating_add(1);
            entry.num_rows = entry.num_rows.saturating_add(logical_rows);
            entry.total_bytes = entry.total_bytes.saturating_add(live_bytes);
            if acc_map.len() > MAX_SUMMARY_PARTITIONS {
                return None;
            }
        }
    }

    // A commit can replace an existing logical file. The narrow summary omits paths,
    // so discard estimates that disagree with the snapshot's file count.
    if let Some(checksum) = snapshot.validated_version_checksum()
        && acc_map.values().map(|p| p.num_files).sum::<usize>()
            != usize::try_from(checksum.num_files).ok()?
    {
        return None;
    }
    let mut partitions = Vec::with_capacity(acc_map.len());
    for (partition_values, acc) in acc_map {
        partitions.push(PartitionRowSummary {
            partition_values,
            num_files: acc.num_files,
            num_rows: acc.num_rows,
            total_bytes: acc.total_bytes,
        });
    }
    Some(CheckpointPartitionSummary {
        checkpoint_version: base.checkpoint_version,
        partitions,
    })
}

fn partition_key_from_map(
    map: &HashMap<String, Option<String>>,
    partition_cols: &[crate::schema::PhysicalPartitionColumn],
    partition_types: &[ArrowDataType],
) -> Option<Vec<ScalarValue>> {
    let mut key = Vec::with_capacity(partition_cols.len());
    for (col, expected_dt) in partition_cols.iter().zip(partition_types) {
        let raw = map.get(&col.physical_name).and_then(Option::as_deref);
        let sv = parse_optional_partition_value(raw, expected_dt).ok()?;
        key.push(canonicalize_float_scalar(sv));
    }
    Some(key)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bytes::Bytes;
    use chrono::DateTime;
    use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        GetOptions, GetResult, ListResult, ObjectStoreExt, PutOptions, PutPayload, PutResult,
    };
    use sail_common_datafusion::catalog::{
        S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
    };
    use sail_common_datafusion::extension::SessionExtensionAccessor;
    use sail_object_store::{
        ScopedRouteInstall, StorageCredentialFetch, StorageRouteTarget, TableOwnerKey,
        VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
    };

    use super::*;
    use crate::delta_log::{StorageConfig, default_logstore};
    use crate::snapshot::CatalogManagedCommitFile;

    #[test]
    fn checkpoint_summary_cache_charges_partition_values_and_limits_versions() {
        let key = |checkpoint_version| CheckpointSummaryCacheKey {
            scoped_path: "table".into(),
            table_id: "id".into(),
            checkpoint_version,
        };
        let cache = DeltaSnapshotCache::new(None, Some(2)).checkpoint_summaries;
        for version in 0..3 {
            cache.insert(
                key(version),
                Arc::new(CheckpointPartitionSummary {
                    checkpoint_version: version,
                    partitions: vec![],
                }),
            );
            cache.run_pending_tasks();
        }
        assert_eq!(cache.entry_count(), 2);
        assert!(!cache.contains_key(&key(0)));

        let cache = DeltaSnapshotCache::new(None, Some(1024)).checkpoint_summaries;
        let bytes = 512 * 1024;
        cache.insert(
            key(0),
            Arc::new(CheckpointPartitionSummary {
                checkpoint_version: 0,
                partitions: vec![PartitionRowSummary {
                    partition_values: vec![ScalarValue::Utf8(Some("x".repeat(bytes)))],
                    num_files: 1,
                    num_rows: 1,
                    total_bytes: 1,
                }],
            }),
        );
        cache.run_pending_tasks();
        assert!(cache.weighted_size() > bytes as u64);
    }

    #[test]
    fn checkpoint_budget_requires_expanded_string_size() -> DeltaResult<()> {
        use datafusion::arrow::array::{ArrayRef, RecordBatch};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{EnabledStatistics, WriterProperties};

        let value = "x".repeat(4096);
        let batch = RecordBatch::try_from_iter([(
            "stats",
            Arc::new(StringArray::from(vec![value.as_str(); 64])) as ArrayRef,
        )])?;
        let expanded = (value.len() * batch.num_rows()) as u64;
        for (dictionary, encoding, statistics) in [
            (true, Encoding::PLAIN, EnabledStatistics::Chunk),
            (true, Encoding::PLAIN, EnabledStatistics::None),
            (false, Encoding::DELTA_BYTE_ARRAY, EnabledStatistics::None),
            (false, Encoding::PLAIN, EnabledStatistics::None),
        ] {
            let props = WriterProperties::builder()
                .set_dictionary_enabled(dictionary)
                .set_encoding(encoding)
                .set_statistics_enabled(statistics)
                .build();
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
            writer.write(&batch)?;
            let metadata = writer.close()?;
            let chunk = metadata.row_group(0).column(0);
            assert_eq!(chunk.dictionary_page_offset().is_some(), dictionary);
            let encoded = chunk.uncompressed_size() as u64;
            if !dictionary && encoding == Encoding::PLAIN {
                assert_eq!(
                    remaining_projection_budget(encoded, &metadata, &[0]),
                    Some(0)
                );
                continue;
            }
            assert!(encoded < expanded);
            assert_eq!(remaining_projection_budget(encoded, &metadata, &[0]), None);
            let expected = (statistics == EnabledStatistics::Chunk).then_some(0);
            assert_eq!(
                remaining_projection_budget(expanded, &metadata, &[0]),
                expected
            );
        }
        Ok(())
    }

    #[test]
    fn checkpoint_budget_counts_only_projected_chunks_across_files() -> DeltaResult<()> {
        use datafusion::arrow::array::{ArrayRef, RecordBatch};
        use parquet::arrow::ArrowWriter;

        let batch = RecordBatch::try_from_iter([
            ("size", Arc::new(Int64Array::from(vec![123])) as ArrayRef),
            ("stats", Arc::new(StringArray::from(vec!["x".repeat(4096)]))),
        ])?;
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        for _ in 0..2 {
            writer.write(&batch)?;
            writer.flush()?;
        }
        let metadata = writer.close()?;
        let size = metadata
            .row_groups()
            .iter()
            .map(|group| group.column(0).uncompressed_size() as u64)
            .sum::<u64>();
        assert_eq!(remaining_projection_budget(size, &metadata, &[0]), Some(0));
        assert_eq!(remaining_projection_budget(size, &metadata, &[0, 1]), None);
        let remaining = remaining_projection_budget(size * 2 - 1, &metadata, &[0]);
        assert_eq!(remaining, Some(size - 1));
        assert_eq!(
            remaining.and_then(|n| remaining_projection_budget(n, &metadata, &[0])),
            None
        );
        Ok(())
    }

    fn meta(path: &str, size: u64, secs: i64, nanos: u32, e_tag: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            last_modified: DateTime::from_timestamp(secs, nanos).unwrap_or_default(),
            size,
            e_tag: e_tag.map(str::to_string),
            version: None,
        }
    }

    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<InMemory>,
        json_gets: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CountingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if location.as_ref().ends_with(".json") {
                self.json_gets.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct TestCtx {
        config: SessionConfig,
        runtime: Arc<RuntimeEnv>,
    }

    impl SessionExtensionAccessor for TestCtx {
        fn extension<T: SessionExtension>(&self) -> datafusion_common::Result<Arc<T>> {
            self.config
                .get_extension::<T>()
                .ok_or_else(|| datafusion_common::DataFusionError::Internal("missing ext".into()))
        }

        fn session_config(&self) -> SessionConfig {
            self.config.clone()
        }

        fn runtime_env(&self) -> Arc<RuntimeEnv> {
            Arc::clone(&self.runtime)
        }
    }

    fn commit_v0_json(table_id: &str) -> Bytes {
        let protocol = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#;
        let metadata = format!(
            r#"{{"metaData":{{"id":"{table_id}","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{{}}}}]}}","partitionColumns":[],"configuration":{{}},"createdTime":1700000000000}}}}"#
        );
        let add = r#"{"add":{"path":"part-0.parquet","partitionValues":{},"size":100,"modificationTime":1700000000000,"dataChange":true}}"#;
        Bytes::from(format!("{protocol}\n{metadata}\n{add}\n"))
    }

    fn commit_add_json(file: &str) -> Bytes {
        Bytes::from(format!(
            r#"{{"add":{{"path":"{file}","partitionValues":{{}},"size":100,"modificationTime":1700000001000,"dataChange":true}}}}"#
        ))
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
    fn overlapping_compaction_and_compaction_fingerprint_work() {
        let commit_1_meta = meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_000,
            0,
            Some("etag-1"),
        );
        let initial_summary = ListedLogSummary::from_entries(0, vec![commit_1_meta.clone()]);
        let cached_fp = initial_summary.segment_fingerprint(1);
        assert!(cached_fp.is_some());
        let entries = vec![
            meta(
                "_delta_log/00000000000000000000.00000000000000000002.compacted.json",
                256,
                1_700_000_010,
                0,
                Some("etag-c"),
            ),
            commit_1_meta,
        ];
        let summary = ListedLogSummary::from_entries(0, entries);
        assert_eq!(summary.max_version, Some(2));
        if let Some(cached_fp) = cached_fp.as_ref() {
            assert!(!summary.matches_cached(None, 1, cached_fp));
        }

        let compaction_fp = summary.segment_fingerprint(2);
        assert!(
            compaction_fp
                .as_ref()
                .is_some_and(|fp| !fp.compactions.is_empty())
        );
        if let Some(fp) = compaction_fp {
            assert!(summary.matches_cached(None, 2, &fp));
        }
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
        let summary = ListedLogSummary::from_entries(9, vec![checkpoint_meta]);
        let fp = summary.segment_fingerprint(10);
        assert!(fp.as_ref().is_some_and(|fp| fp.base_checkpoint.is_some()));
        if let Some(fp) = fp {
            assert!(summary.matches_cached(None, 10, &fp));
        }
    }

    #[test]
    fn segment_fingerprint_detects_same_version_recreation_with_unchanged_terminal_commit() {
        let terminal_v1 = meta(
            "_delta_log/00000000000000000001.json",
            128,
            1_700_000_010,
            0,
            Some("etag-v1-unchanged"),
        );
        let initial_v0 = meta(
            "_delta_log/00000000000000000000.json",
            256,
            1_700_000_000,
            0,
            Some("etag-v0-old"),
        );
        let replaced_v0 = meta(
            "_delta_log/00000000000000000000.json",
            300,
            1_700_000_020,
            0,
            Some("etag-v0-new"),
        );

        let before = ListedLogSummary::from_entries(0, vec![initial_v0, terminal_v1.clone()]);
        let after = ListedLogSummary::from_entries(0, vec![replaced_v0, terminal_v1]);
        let before_fp = before.segment_fingerprint(1);
        assert!(before_fp.is_some());
        if let Some(fp) = before_fp {
            assert!(before.matches_cached(None, 1, &fp));
            assert!(!after.matches_cached(None, 1, &fp));
        }
    }

    #[tokio::test]
    async fn replay_fill_rechecks_commit_identity_before_publication() -> DeltaResult<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("s3://snap-test-bucket/replay/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store =
            default_logstore(Arc::clone(&store), Arc::clone(&store), &url, &StorageConfig);
        let commit = Path::from("_delta_log/00000000000000000000.json");
        store
            .put(&commit, commit_v0_json("original").into())
            .await?;
        let ctx = TestCtx {
            config: SessionConfig::new()
                .with_extension(Arc::new(DeltaSnapshotCache::new(Some(1800), Some(64)))),
            runtime: Arc::new(RuntimeEnv::default()),
        };
        let config = DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        };
        let header =
            load_cached_delta_snapshot(&ctx, &log_store, &config, None, false, None, None).await?;
        assert!(can_cache_replay(&ctx, &header));
        let catalog_header = load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &config,
            None,
            false,
            Some("catalog-table"),
            Some(("catalog", &["db".into(), "table".into()])),
        )
        .await?;
        assert!(!can_cache_replay(&ctx, &catalog_header));
        assert!(replay_matches_snapshot(&ctx, Arc::clone(&store), &header).await);
        // Same path and version, different commit while the replay was running.
        store
            .put(&commit, commit_v0_json("replacement").into())
            .await?;
        assert!(!replay_matches_snapshot(&ctx, store, &header).await);
        Ok(())
    }

    #[tokio::test]
    async fn load_cached_delta_snapshot_reuse_invalidation_and_requirements() -> DeltaResult<()> {
        let inner = Arc::new(InMemory::new());
        let json_gets = Arc::new(AtomicUsize::new(0));
        let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&inner),
            json_gets: Arc::clone(&json_gets),
        });
        let table_url = Url::parse("s3://snap-test-bucket/tbl1/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store = default_logstore(
            Arc::clone(&store),
            Arc::clone(&store),
            &table_url,
            &StorageConfig,
        );
        inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-a").into(),
            )
            .await?;

        let ctx = TestCtx {
            config: SessionConfig::new()
                .with_extension(Arc::new(DeltaSnapshotCache::new(Some(1800), Some(64)))),
            runtime: Arc::new(RuntimeEnv::default()),
        };

        // 1. Header-only (`require_files: false`) and full (`require_files: true`) loads are
        // cached under separate keys and do not satisfy each other.
        let header_cfg = DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        };
        let s_header =
            load_cached_delta_snapshot(&ctx, &log_store, &header_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_header.version(), 0);
        assert!(!s_header.load_config().require_files);
        let gets_after_header = json_gets.load(Ordering::SeqCst);
        assert!(gets_after_header >= 1);

        let full_cfg = DeltaSnapshotConfig::default();
        let s_full =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_full.version(), 0);
        assert!(s_full.load_config().require_files);
        let gets_after_full = json_gets.load(Ordering::SeqCst);
        assert!(gets_after_full > gets_after_header);

        // Header-only load still hits its own cached entry (0 JSON reads) and preserves
        // `require_files == false`.
        let s_header_hit =
            load_cached_delta_snapshot(&ctx, &log_store, &header_cfg, None, false, None, None)
                .await?;
        assert!(!s_header_hit.load_config().require_files);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_after_full);

        // 2. Second full load AND full+txnAppId load reuse cached full snapshot with 0 JSON reads.
        let s_hit =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_hit.version(), 0);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_after_full);

        let full_txn_cfg = DeltaSnapshotConfig {
            require_files: true,
            require_transactions: true,
            ..Default::default()
        };
        let s_full_txn =
            load_cached_delta_snapshot(&ctx, &log_store, &full_txn_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_full_txn.version(), 0);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_after_full);

        // Header-only `require_transactions: true` reloads over `require_transactions: false`,
        // then satisfies subsequent header-only requests with 0 JSON reads.
        let header_txn_cfg = DeltaSnapshotConfig {
            require_files: false,
            require_transactions: true,
            ..Default::default()
        };
        let s_header_txn =
            load_cached_delta_snapshot(&ctx, &log_store, &header_txn_cfg, None, false, None, None)
                .await?;
        assert!(!s_header_txn.load_config().require_files);
        let gets_after_header_txn = json_gets.load(Ordering::SeqCst);
        assert!(gets_after_header_txn > gets_after_full);
        let s_header_txn_hit =
            load_cached_delta_snapshot(&ctx, &log_store, &header_txn_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_header_txn_hit.version(), 0);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_after_header_txn);

        // 3. New commit v1 invalidates cache; time-travel to v0 does not displace latest v1.
        inner
            .put(
                &Path::from("_delta_log/00000000000000000001.json"),
                commit_add_json("part-1.parquet").into(),
            )
            .await?;
        let s_v1 = load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
            .await?;
        assert_eq!(s_v1.version(), 1);
        let gets_after_v1 = json_gets.load(Ordering::SeqCst);
        assert!(gets_after_v1 > gets_after_header_txn);

        let s_tt =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, Some(0), false, None, None)
                .await?;
        assert_eq!(s_tt.version(), 0);
        let gets_after_tt = json_gets.load(Ordering::SeqCst);

        // Latest v1 must still be cached (0 additional JSON reads).
        let s_v1_again =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_v1_again.version(), 1);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_after_tt);

        // 3b. Same-version recreation leaving terminal commit v1 untouched still invalidates cache.
        inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-same-version-recreated").into(),
            )
            .await?;
        let s_same_ver =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_same_ver.version(), 1);
        assert_eq!(s_same_ver.metadata().id(), "tbl-same-version-recreated");
        assert!(json_gets.load(Ordering::SeqCst) > gets_after_tt);

        // 4. Lower-version recreation replaces obsolete v1 entry and becomes cacheable.
        inner
            .delete(&Path::from("_delta_log/00000000000000000001.json"))
            .await?;
        inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-recreated-id").into(),
            )
            .await?;
        let s_recreated =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_recreated.version(), 0);
        assert_eq!(s_recreated.metadata().id(), "tbl-recreated-id");
        let gets_after_recreate = json_gets.load(Ordering::SeqCst);
        let s_recreated_hit =
            load_cached_delta_snapshot(&ctx, &log_store, &full_cfg, None, false, None, None)
                .await?;
        assert_eq!(s_recreated_hit.metadata().id(), "tbl-recreated-id");
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_after_recreate);

        Ok(())
    }

    #[tokio::test]
    async fn load_cached_delta_snapshot_vended_rotation_isolates_catalog_managed() -> DeltaResult<()>
    {
        let inner = Arc::new(InMemory::new());
        let json_gets = Arc::new(AtomicUsize::new(0));
        let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&inner),
            json_gets: Arc::clone(&json_gets),
        });
        let table_url = Url::parse("s3://vended-snap-bucket/warehouse/tbl/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store = default_logstore(
            Arc::clone(&store),
            Arc::clone(&store),
            &table_url,
            &StorageConfig,
        );
        inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("cm-tbl").into(),
            )
            .await?;

        let registry = Arc::new(DefaultObjectStoreRegistry::new());
        let bucket_url = Url::parse("s3://vended-snap-bucket/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        registry.register_store(&bucket_url, Arc::new(InMemory::new()));
        let factory: VendedStoreFactory =
            Arc::new(move |_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Generic(registry),
            factory,
        ));
        let owner = TableOwnerKey::new("cat", ["db"], "tbl", false);
        let make_route = |tok: &str, ep: &str| -> DeltaResult<ScopedRouteInstall> {
            let creds = TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: format!("ak-{tok}"),
                    secret_access_key: format!("sk-{tok}"),
                    session_token: Some(format!("st-{tok}")),
                    endpoint: Some(S3Endpoint {
                        url: Some(ep.to_string()),
                        region: Some("us-east-1".to_string()),
                        path_style_access: Some(true),
                    }),
                },
                expires_at_ms: None,
                access: StorageAccess::Read,
            };
            let fetch: StorageCredentialFetch = Arc::new({
                let creds = creds.clone();
                move |_| {
                    let creds = creds.clone();
                    Box::pin(async move { Ok(creds) })
                }
            });
            let target = StorageRouteTarget::from_url(&table_url)
                .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
            Ok(ScopedRouteInstall::new(target, creds, fetch))
        };
        vended
            .install_all(&owner, vec![make_route("v1", "http://ep1.test")?])
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;

        let ctx = TestCtx {
            config: SessionConfig::new()
                .with_extension(Arc::new(DeltaSnapshotCache::new(Some(1800), Some(64))))
                .with_extension(Arc::clone(&vended)),
            runtime: Arc::new(RuntimeEnv::default()),
        };

        let cm_cfg = DeltaSnapshotConfig {
            catalog_managed_commits: Some(CatalogManagedCommitSet {
                latest_table_version: 0,
                commits: vec![CatalogManagedCommitFile {
                    version: 0,
                    file_name: "00000000000000000000.json".to_string(),
                    file_size: 0,
                    file_modification_timestamp: 0,
                    in_commit_timestamp: None,
                }],
            }),
            ..Default::default()
        };

        let s1 =
            load_cached_delta_snapshot(&ctx, &log_store, &cm_cfg, None, false, Some("tid-1"), None)
                .await?;
        assert_eq!(s1.version(), 0);
        let gets_v1 = json_gets.load(Ordering::SeqCst);
        assert!(gets_v1 >= 1);

        // Second call under same credential hits with 0 JSON reads.
        let s2 =
            load_cached_delta_snapshot(&ctx, &log_store, &cm_cfg, None, false, Some("tid-1"), None)
                .await?;
        assert_eq!(s2.version(), 0);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_v1);

        // Rotate credential -> must miss cache and reload.
        vended
            .install_all(&owner, vec![make_route("v2", "http://ep2.test")?])
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let s3 =
            load_cached_delta_snapshot(&ctx, &log_store, &cm_cfg, None, false, Some("tid-1"), None)
                .await?;
        assert_eq!(s3.version(), 0);
        assert!(json_gets.load(Ordering::SeqCst) > gets_v1);

        // Catalog-managed with no target version (`latest_table_version = -1`) falls back to
        // storage validation and still caches across queries.
        let no_ver_cfg = DeltaSnapshotConfig {
            catalog_managed_commits: Some(CatalogManagedCommitSet {
                latest_table_version: -1,
                commits: vec![],
            }),
            ..Default::default()
        };
        let s4 = load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &no_ver_cfg,
            None,
            false,
            Some("tid-1"),
            None,
        )
        .await?;
        assert_eq!(s4.version(), 0);
        let gets_no_ver = json_gets.load(Ordering::SeqCst);
        let s5 = load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &no_ver_cfg,
            None,
            false,
            Some("tid-1"),
            None,
        )
        .await?;
        assert_eq!(s5.version(), 0);
        assert_eq!(json_gets.load(Ordering::SeqCst), gets_no_ver);

        Ok(())
    }

    #[tokio::test]
    async fn load_cached_delta_snapshot_bypasses_memory_and_validates_missing_table_id()
    -> DeltaResult<()> {
        let shared_cache = Arc::new(DeltaSnapshotCache::new(Some(1800), Some(64)));
        let ctx = TestCtx {
            config: SessionConfig::new().with_extension(Arc::clone(&shared_cache)),
            runtime: Arc::new(RuntimeEnv::default()),
        };

        // 1. `memory://` URLs bypass snapshot caching completely.
        let mem_inner = Arc::new(InMemory::new());
        let mem_gets = Arc::new(AtomicUsize::new(0));
        let mem_store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&mem_inner),
            json_gets: Arc::clone(&mem_gets),
        });
        let mem_url = Url::parse("memory:///mem-tbl/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let mem_log_store = default_logstore(
            Arc::clone(&mem_store),
            Arc::clone(&mem_store),
            &mem_url,
            &StorageConfig,
        );
        mem_inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("mem-v0").into(),
            )
            .await?;
        let cm_empty_cfg = DeltaSnapshotConfig {
            catalog_managed_commits: Some(CatalogManagedCommitSet {
                latest_table_version: 0,
                commits: vec![],
            }),
            ..Default::default()
        };
        load_cached_delta_snapshot(
            &ctx,
            &mem_log_store,
            &cm_empty_cfg,
            Some(0),
            false,
            Some("tid"),
            None,
        )
        .await?;
        let gets_after_first = mem_gets.load(Ordering::SeqCst);
        load_cached_delta_snapshot(
            &ctx,
            &mem_log_store,
            &cm_empty_cfg,
            Some(0),
            false,
            Some("tid"),
            None,
        )
        .await?;
        assert!(mem_gets.load(Ordering::SeqCst) > gets_after_first);

        // 2. Catalog-managed snapshot without a stable `table_id` validates against storage,
        // so recreating the table at the same URL with an empty commit set invalidates the cache.
        let s3_inner = Arc::new(InMemory::new());
        let s3_gets = Arc::new(AtomicUsize::new(0));
        let s3_store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&s3_inner),
            json_gets: Arc::clone(&s3_gets),
        });
        let s3_url = Url::parse("s3://no-id-bucket/recreated/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let s3_log_store = default_logstore(
            Arc::clone(&s3_store),
            Arc::clone(&s3_store),
            &s3_url,
            &StorageConfig,
        );
        s3_inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("first-table").into(),
            )
            .await?;
        let first = load_cached_delta_snapshot(
            &ctx,
            &s3_log_store,
            &cm_empty_cfg,
            Some(0),
            false,
            None,
            None,
        )
        .await?;
        assert_eq!(first.metadata().id(), "first-table");
        let gets_first = s3_gets.load(Ordering::SeqCst);

        // Unchanged storage hits cache with 0 JSON reads.
        let hit = load_cached_delta_snapshot(
            &ctx,
            &s3_log_store,
            &cm_empty_cfg,
            Some(0),
            false,
            None,
            None,
        )
        .await?;
        assert_eq!(hit.metadata().id(), "first-table");
        assert_eq!(s3_gets.load(Ordering::SeqCst), gets_first);

        // Recreate table at version 0 with a different metadata ID -> storage validation detects it.
        s3_inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("recreated-table-new-id").into(),
            )
            .await?;
        let recreated = load_cached_delta_snapshot(
            &ctx,
            &s3_log_store,
            &cm_empty_cfg,
            Some(0),
            false,
            None,
            None,
        )
        .await?;
        assert_eq!(recreated.metadata().id(), "recreated-table-new-id");
        assert!(s3_gets.load(Ordering::SeqCst) > gets_first);

        Ok(())
    }

    #[tokio::test]
    async fn invalidate_tables_and_location_evict_matching_snapshots() -> DeltaResult<()> {
        let inner = Arc::new(InMemory::new());
        let json_gets = Arc::new(AtomicUsize::new(0));
        let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&inner),
            json_gets: Arc::clone(&json_gets),
        });
        let table_url = Url::parse("s3://rename-snap-bucket/db/src/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store = default_logstore(
            Arc::clone(&store),
            Arc::clone(&store),
            &table_url,
            &StorageConfig,
        );
        inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-rename").into(),
            )
            .await?;

        let cache = Arc::new(DeltaSnapshotCache::new(Some(1800), Some(64)));
        let ctx = TestCtx {
            config: SessionConfig::new().with_extension(Arc::clone(&cache)),
            runtime: Arc::new(RuntimeEnv::default()),
        };
        let cfg = DeltaSnapshotConfig::default();
        // Mirrors `CatalogManager::resolve_fully_qualified_object_name(&["db", "src"])` for a
        // Unity catalog registered as `"unity"`, which prepends `"unity"` without `"main"`.
        let short_name = vec!["unity".to_string(), "db".to_string(), "src".to_string()];

        // Also cache an unrelated table in another schema to verify non-over-eviction.
        let other_inner = Arc::new(InMemory::new());
        let other_gets = Arc::new(AtomicUsize::new(0));
        let other_store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&other_inner),
            json_gets: Arc::clone(&other_gets),
        });
        let other_url = Url::parse("s3://rename-snap-bucket/db2/src/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let other_log_store = default_logstore(
            Arc::clone(&other_store),
            Arc::clone(&other_store),
            &other_url,
            &StorageConfig,
        );
        other_inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-other").into(),
            )
            .await?;
        let other_name = vec!["unity".to_string(), "db2".to_string(), "src".to_string()];

        load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &cfg,
            None,
            false,
            Some("tid-rename"),
            Some(("unity", &short_name)),
        )
        .await?;
        load_cached_delta_snapshot(
            &ctx,
            &other_log_store,
            &cfg,
            None,
            false,
            Some("tid-other"),
            Some(("unity", &other_name)),
        )
        .await?;
        let after_first = json_gets.load(Ordering::SeqCst);
        let other_after_first = other_gets.load(Ordering::SeqCst);

        // Cache hit before invalidation.
        load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &cfg,
            None,
            false,
            Some("tid-rename"),
            Some(("unity", &short_name)),
        )
        .await?;
        assert_eq!(json_gets.load(Ordering::SeqCst), after_first);

        // Invalidating by canonical table name (`["unity", "main", "DB", "SRC"]`) evicts the
        // short-name entry (`["unity", "db", "src"]`) without evicting `["unity", "db2", "src"]`.
        cache.invalidate_tables(
            "unity",
            &[vec![
                "unity".to_string(),
                "main".to_string(),
                "DB".to_string(),
                "SRC".to_string(),
            ]],
        );
        load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &cfg,
            None,
            false,
            Some("tid-rename"),
            Some(("unity", &short_name)),
        )
        .await?;
        let after_table_invalidation = json_gets.load(Ordering::SeqCst);
        assert!(after_table_invalidation > after_first);

        // Unrelated table in `db2` remains a cache hit.
        load_cached_delta_snapshot(
            &ctx,
            &other_log_store,
            &cfg,
            None,
            false,
            Some("tid-other"),
            Some(("unity", &other_name)),
        )
        .await?;
        assert_eq!(other_gets.load(Ordering::SeqCst), other_after_first);

        // Invalidating by location evicts the cached snapshot even without table name.
        cache.invalidate_location("s3://rename-snap-bucket/db/src");
        load_cached_delta_snapshot(
            &ctx,
            &log_store,
            &cfg,
            None,
            false,
            Some("tid-rename"),
            Some(("unity", &short_name)),
        )
        .await?;
        assert!(json_gets.load(Ordering::SeqCst) > after_table_invalidation);
        Ok(())
    }

    #[tokio::test]
    async fn invalidate_location_normalizes_scheme_aliases_and_percent_encoding() -> DeltaResult<()>
    {
        let cache = Arc::new(DeltaSnapshotCache::new(Some(1800), Some(64)));
        let ctx = TestCtx {
            config: SessionConfig::new().with_extension(Arc::clone(&cache)),
            runtime: Arc::new(RuntimeEnv::default()),
        };
        let cfg = DeltaSnapshotConfig::default();

        // Path-only snapshot (`catalog_table = None`) under `s3://bucket/db/my table/`.
        let inner_a = Arc::new(InMemory::new());
        let gets_a = Arc::new(AtomicUsize::new(0));
        let store_a: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&inner_a),
            json_gets: Arc::clone(&gets_a),
        });
        let url_a = Url::parse("s3://bucket/db/my table/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store_a = default_logstore(
            Arc::clone(&store_a),
            Arc::clone(&store_a),
            &url_a,
            &StorageConfig,
        );
        inner_a
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-space-a").into(),
            )
            .await?;

        // Path-only snapshot under `s3a://bucket/db/my%20table/` (reverse direction).
        let inner_s3a = Arc::new(InMemory::new());
        let gets_s3a = Arc::new(AtomicUsize::new(0));
        let store_s3a: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&inner_s3a),
            json_gets: Arc::clone(&gets_s3a),
        });
        let url_s3a = Url::parse("s3a://bucket/db/my%20table/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store_s3a = default_logstore(
            Arc::clone(&store_s3a),
            Arc::clone(&store_s3a),
            &url_s3a,
            &StorageConfig,
        );
        inner_s3a
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-space-s3a").into(),
            )
            .await?;

        // Unrelated bucket with the exact same path must NOT be evicted.
        let inner_other = Arc::new(InMemory::new());
        let gets_other = Arc::new(AtomicUsize::new(0));
        let store_other: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::clone(&inner_other),
            json_gets: Arc::clone(&gets_other),
        });
        let url_other = Url::parse("s3://other-bucket/db/my table/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store_other = default_logstore(
            Arc::clone(&store_other),
            Arc::clone(&store_other),
            &url_other,
            &StorageConfig,
        );
        inner_other
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("tbl-space-other").into(),
            )
            .await?;

        load_cached_delta_snapshot(&ctx, &log_store_a, &cfg, None, false, None, None).await?;
        load_cached_delta_snapshot(&ctx, &log_store_other, &cfg, None, false, None, None).await?;
        let after_a = gets_a.load(Ordering::SeqCst);
        let after_other = gets_other.load(Ordering::SeqCst);

        // `s3a://bucket/db/my%20table` must evict `s3://bucket/db/my table/`,
        // while preserving `s3://other-bucket/db/my table/`.
        cache.invalidate_location("s3a://bucket/db/my%20table");
        load_cached_delta_snapshot(&ctx, &log_store_a, &cfg, None, false, None, None).await?;
        assert!(gets_a.load(Ordering::SeqCst) > after_a);
        load_cached_delta_snapshot(&ctx, &log_store_other, &cfg, None, false, None, None).await?;
        assert_eq!(gets_other.load(Ordering::SeqCst), after_other);

        // Reverse direction: `s3://bucket/db/my table` must evict `s3a://bucket/db/my%20table/`,
        // while still preserving `s3://other-bucket/db/my table/`.
        load_cached_delta_snapshot(&ctx, &log_store_s3a, &cfg, None, false, None, None).await?;
        let after_s3a = gets_s3a.load(Ordering::SeqCst);
        cache.invalidate_location("s3://bucket/db/my table");
        load_cached_delta_snapshot(&ctx, &log_store_s3a, &cfg, None, false, None, None).await?;
        assert!(gets_s3a.load(Ordering::SeqCst) > after_s3a);
        load_cached_delta_snapshot(&ctx, &log_store_other, &cfg, None, false, None, None).await?;
        assert_eq!(gets_other.load(Ordering::SeqCst), after_other);

        // Also verify scheme alias normalization for abfss/abfs and gcs/gs.
        assert_eq!(
            normalize_table_location("abfss://c@acct.dfs.core.windows.net/db/my%20table/"),
            normalize_table_location("abfs://c@acct.dfs.core.windows.net/db/my table")
        );
        assert_eq!(
            normalize_table_location("gcs://bucket/db/my%20table/"),
            normalize_table_location("gs://bucket/db/my table")
        );
        assert_eq!(
            normalize_table_location("file:///tmp/my%20table/"),
            normalize_table_location("/tmp/my table")
        );
        assert_eq!(
            normalize_table_location("file://localhost/tmp/my%20table/"),
            normalize_table_location("file:///tmp/my table")
        );
        assert_eq!(
            normalize_table_location("file://LOCALHOST/tmp/my table/"),
            normalize_table_location("/tmp/my table")
        );

        Ok(())
    }

    #[tokio::test]
    async fn secondary_table_key_index_stays_bounded_for_single_table_with_many_keys()
    -> DeltaResult<()> {
        let max_entries = 16u64;
        let cache = Arc::new(DeltaSnapshotCache::new(Some(1800), Some(max_entries)));
        let ctx = TestCtx {
            config: SessionConfig::new().with_extension(Arc::clone(&cache)),
            runtime: Arc::new(RuntimeEnv::default()),
        };
        let cfg = DeltaSnapshotConfig::default();

        let inner = Arc::new(InMemory::new());
        let store: Arc<dyn ObjectStore> = Arc::clone(&inner) as Arc<dyn ObjectStore>;
        let url = Url::parse("s3://bounded-index-bucket/db/hot_table/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store =
            default_logstore(Arc::clone(&store), Arc::clone(&store), &url, &StorageConfig);
        inner
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("hot-delta").into(),
            )
            .await?;

        let table_name = vec![
            "unity".to_string(),
            "db".to_string(),
            "hot_table".to_string(),
        ];
        let total_inserts = max_entries as usize + 150;
        for i in 0..total_inserts {
            let tid = format!("tid-{i}");
            load_cached_delta_snapshot(
                &ctx,
                &log_store,
                &cfg,
                None,
                false,
                Some(&tid),
                Some(("unity", &table_name)),
            )
            .await?;
        }

        let index = cache
            .table_keys
            .read()
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let actual_keys: usize = index.entries.values().map(HashSet::len).sum();
        assert_eq!(index.total_keys, actual_keys);
        assert!(
            index.total_keys <= max_entries as usize + 64,
            "expected indexed keys to stay bounded near max_entries ({max_entries}), got {}",
            index.total_keys
        );
        Ok(())
    }

    #[tokio::test]
    async fn filesystem_commits_keep_catalog_aliases_for_invalidation() -> DeltaResult<()> {
        use sail_common_datafusion::catalog::{
            CatalogProviderId, CatalogTableIdentity, CommitAuthority, LakehouseAuthority,
            LakehouseExecutionContext, LakehouseFormat, LakehouseOperation,
            MetadataPointerAuthority, ScanAuthority, TableLifecycle,
        };
        let cache = Arc::new(DeltaSnapshotCache::new(None, Some(4)));
        let ctx = TestCtx {
            config: SessionConfig::new().with_extension(Arc::clone(&cache)),
            runtime: Arc::new(RuntimeEnv::default()),
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let url = Url::parse("s3://warehouse/db/shared/")
            .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?;
        let log_store =
            default_logstore(Arc::clone(&store), Arc::clone(&store), &url, &StorageConfig);
        store
            .put(
                &Path::from("_delta_log/00000000000000000000.json"),
                commit_v0_json("shared").into(),
            )
            .await?;
        for i in 0..140 {
            let context = LakehouseExecutionContext::catalog_table_context(
                CatalogProviderId("glue".into()),
                vec!["glue".into(), "db".into(), format!("alias_{i}")],
                CatalogTableIdentity {
                    table_id: None,
                    table_uri: Some(url.to_string()),
                },
                LakehouseOperation::Read,
                LakehouseFormat::Delta,
                LakehouseAuthority::CatalogRegistered {
                    lifecycle: TableLifecycle::External,
                    pointer: MetadataPointerAuthority::StorageDiscovery,
                    commit: CommitAuthority::Filesystem,
                },
                ScanAuthority::ClientLakeSource,
            );
            crate::table::open_catalog_table(
                &ctx,
                Some(&context),
                Arc::clone(&log_store),
                DeltaSnapshotConfig::default(),
                None,
            )
            .await?;
            if i == 0 {
                assert_eq!(
                    cache
                        .table_keys
                        .read()
                        .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?
                        .total_keys,
                    1
                );
                cache.invalidate_tables("glue", &[vec!["db".into(), "alias_0".into()]]);
                assert_eq!(cache.cache.iter().count(), 0);
            }
        }
        assert!(
            cache
                .table_keys
                .read()
                .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?
                .overflowed
        );
        assert_eq!(cache.cache.iter().count(), 1);
        cache.invalidate_tables("glue", &[vec!["db".into(), "alias_1".into()]]);
        assert_eq!(cache.cache.iter().count(), 0);
        assert!(
            !cache
                .table_keys
                .read()
                .map_err(|e| crate::spec::DeltaError::generic(e.to_string()))?
                .overflowed
        );
        Ok(())
    }
}
