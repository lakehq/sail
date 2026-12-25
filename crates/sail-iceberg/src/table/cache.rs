// SPDX-License-Identifier: Apache-2.0

//! Cross-query Iceberg metadata cache for immutable table metadata JSON, manifest list Avro,
//! and manifest Avro files fetched from remote object storage.
//!
//! Cache keys are isolated through [`sail_cache::scope::try_scoped_path_with_policy`] and guarded
//! by [`sail_cache::scope::can_cache_after_policy_check`] so sessions holding distinct vended
//! storage credentials or experiencing credential rotations never share stale entries.
//!
//! Ephemeral `memory://` stores and local `file://` stores always bypass this cache.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::ObjectMeta;
use object_store::path::Path as ObjectPath;
use sail_cache::scope::{
    CacheScopeContext, RouteCachePolicy, can_cache_after_policy_check,
    listing_route_cache_policy_with_version, read_route_cache_policy_with_version,
    try_scoped_path_with_policy,
};
use sail_common_datafusion::extension::SessionExtension;
use sail_object_store::VendedObjectStores;
use url::Url;
use uuid::Uuid;

use crate::spec::{Manifest, ManifestList, TableMetadata};

/// Fingerprint of a listed object used to validate non-UUID metadata files without extra I/O.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FileFingerprint {
    size: u64,
    last_modified_secs: i64,
    last_modified_subsec_nanos: u32,
    e_tag: Option<String>,
}

impl FileFingerprint {
    pub(crate) fn from_meta(meta: &ObjectMeta) -> Self {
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

    /// Returns whether `get_meta` from an object-store GET matches this listed fingerprint.
    ///
    /// S3/GCS `list()` responses parse RFC 3339 `<LastModified>` with sub-second precision,
    /// whereas `get()` responses parse HTTP `Last-Modified` via RFC 2822 (whole seconds only,
    /// `timestamp_subsec_nanos() == 0`). When a non-empty `e_tag` validator matches, whole-second
    /// truncation on `get_meta` is tolerated; without a non-empty `e_tag`, exact nanosecond
    /// equality is required so same-second, same-size overwrites cannot be cached under a stale
    /// listed fingerprint.
    pub(crate) fn matches_get_meta(&self, get_meta: &ObjectMeta) -> bool {
        let fetched = Self::from_meta(get_meta);
        let has_validator = self.e_tag.as_deref().is_some_and(|tag| !tag.is_empty());
        self.size == fetched.size
            && self.last_modified_secs == fetched.last_modified_secs
            && self.e_tag == fetched.e_tag
            && (self.last_modified_subsec_nanos == fetched.last_modified_subsec_nanos
                || (has_validator && fetched.last_modified_subsec_nanos == 0))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum IcebergMetadataCacheKey {
    TableMetadataImmutable {
        scoped_path: ObjectPath,
    },
    TableMetadataFingerprinted {
        scoped_path: ObjectPath,
        fingerprint: FileFingerprint,
    },
    ManifestList {
        scoped_path: ObjectPath,
        snapshot_id: i64,
    },
    Manifest {
        scoped_path: ObjectPath,
    },
}

impl IcebergMetadataCacheKey {
    fn scoped_path(&self) -> &ObjectPath {
        match self {
            Self::TableMetadataImmutable { scoped_path }
            | Self::TableMetadataFingerprinted { scoped_path, .. }
            | Self::ManifestList { scoped_path, .. }
            | Self::Manifest { scoped_path } => scoped_path,
        }
    }
}

struct LocationMatcher {
    target_scope: String,
    target_parts: Vec<String>,
    literal_parts: Option<Vec<String>>,
}

impl LocationMatcher {
    fn parse(location: &str) -> Option<Self> {
        let trimmed = location.trim();
        let url = Url::parse(trimmed).ok()?;
        let target_path = crate::utils::url_to_object_path(&url).ok()?;
        let literal_path = crate::io::literal_uri_path(&url, trimmed)
            .ok()
            .filter(|path| path != &target_path);
        let target_scope = canonical_store_scope(url.scheme(), url.authority());
        let target_parts = target_path
            .parts()
            .map(|part| part.as_ref().to_string())
            .collect();
        let literal_parts =
            literal_path.map(|path| path.parts().map(|part| part.as_ref().to_string()).collect());
        Some(Self {
            target_scope,
            target_parts,
            literal_parts,
        })
    }

    fn matches_scoped_path(&self, scoped_path: &ObjectPath) -> bool {
        let mut parts = scoped_path.parts();
        let Some(scope_part) = parts.next() else {
            return false;
        };
        let Some(cached_scope) = extract_canonical_store_scope(scope_part.as_ref()) else {
            return false;
        };
        if cached_scope != self.target_scope {
            return false;
        }
        if self.target_parts.is_empty() {
            // Bucket-root table (e.g. `s3://my-table-bucket/`): match all entries in this store.
            return true;
        }
        let cached_parts: Vec<_> = parts.collect();
        let matches_target = cached_parts.len() >= self.target_parts.len()
            && cached_parts
                .iter()
                .zip(self.target_parts.iter())
                .all(|(cached, target)| cached.as_ref() == target.as_str());
        let matches_literal = self.literal_parts.as_ref().is_some_and(|lit| {
            !lit.is_empty()
                && cached_parts.len() >= lit.len()
                && cached_parts
                    .iter()
                    .zip(lit.iter())
                    .all(|(cached, target)| cached.as_ref() == target.as_str())
        });
        matches_target || matches_literal
    }

    fn covers(&self, other: &Self) -> bool {
        if self.target_scope != other.target_scope {
            return false;
        }
        if self.target_parts.is_empty() {
            return true;
        }
        let covers_target = other.target_parts.len() >= self.target_parts.len()
            && other
                .target_parts
                .iter()
                .zip(self.target_parts.iter())
                .all(|(child, parent)| child == parent);
        if !covers_target {
            return false;
        }
        match (&self.literal_parts, &other.literal_parts) {
            (_, None) => true,
            (Some(parent_lit), Some(child_lit)) => {
                !parent_lit.is_empty()
                    && child_lit.len() >= parent_lit.len()
                    && child_lit
                        .iter()
                        .zip(parent_lit.iter())
                        .all(|(child, parent)| child == parent)
            }
            (None, Some(_)) => false,
        }
    }
}

#[derive(Clone)]
enum IcebergMetadataCacheEntry {
    TableMetadata(Arc<TableMetadata>),
    ManifestList(Arc<ManifestList>),
    Manifest(Arc<Manifest>),
}

#[derive(Debug, Default)]
struct TableIndexEntry {
    keys: HashSet<IcebergMetadataCacheKey>,
    /// Maps each observed table location to the most recent cache key recorded with it so
    /// stale locations whose keys have all been evicted are pruned automatically.
    locations: HashMap<String, IcebergMetadataCacheKey>,
}

#[derive(Debug, Default)]
struct TableKeyIndex {
    entries: HashMap<(String, Vec<String>), TableIndexEntry>,
    total_keys: usize,
    total_locations: usize,
    /// If many catalog aliases share live cache keys or locations, invalidate all on the next
    /// catalog change instead of keeping an unbounded set of names.
    overflowed: bool,
}

/// Bounded LRU cache for parsed Iceberg table metadata, manifest lists, and manifests.
#[derive(Debug)]
pub struct IcebergMetadataCache {
    cache: Cache<IcebergMetadataCacheKey, IcebergMetadataCacheEntry>,
    /// Secondary index mapping `(provider_id, normalized_catalog_table)` to cached keys and
    /// table locations so catalog-level DDL such as `RENAME TABLE` can invalidate cached
    /// metadata even when `file_listing_cache = none` without extra catalog RPCs.
    table_keys: RwLock<TableKeyIndex>,
}

impl std::fmt::Debug for IcebergMetadataCacheEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TableMetadata(_) => f.write_str("TableMetadata(..)"),
            Self::ManifestList(list) => f
                .debug_struct("ManifestList")
                .field("entries", &list.entries().len())
                .finish(),
            Self::Manifest(manifest) => f
                .debug_struct("Manifest")
                .field("entries", &manifest.entries().len())
                .finish(),
        }
    }
}

impl SessionExtension for IcebergMetadataCache {
    fn name() -> &'static str {
        "iceberg metadata cache"
    }
}

impl IcebergMetadataCache {
    const NAME: &'static str = "IcebergMetadataCache";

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
            table_keys: RwLock::new(TableKeyIndex::default()),
        }
    }

    fn get(&self, key: &IcebergMetadataCacheKey) -> Option<IcebergMetadataCacheEntry> {
        self.cache.get(key)
    }

    fn insert(&self, key: IcebergMetadataCacheKey, value: IcebergMetadataCacheEntry) {
        self.cache.insert(key, value);
    }

    fn record_table_entry(
        &self,
        catalog_table: Option<&(String, Vec<String>)>,
        key: &IcebergMetadataCacheKey,
        table_locations: &[&str],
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
            let (inserted, new_locations) = {
                let entry = table_keys.entries.entry(index_key).or_default();
                let inserted = entry.keys.insert(key.clone());
                let mut new_locations = 0usize;
                for loc in table_locations {
                    let trimmed = loc.trim();
                    if !trimmed.is_empty()
                        && entry
                            .locations
                            .insert(trimmed.to_string(), key.clone())
                            .is_none()
                    {
                        new_locations += 1;
                    }
                }
                // One catalog root and one metadata root per key are typical.
                // Repeated hits through different roots can otherwise grow this map too.
                if entry.locations.len() > entry.keys.len() * 2 + 64 {
                    *table_keys = TableKeyIndex {
                        overflowed: true,
                        ..Default::default()
                    };
                    return;
                }
                (inserted, new_locations)
            };
            if inserted {
                table_keys.total_keys += 1;
            }
            table_keys.total_locations += new_locations;
            // Keep secondary index memory bounded alongside the underlying LRU/TTL cache,
            // even when many keys accumulate under a small number of tables or when indexed
            // metadata keys evict while scan-cached manifests remain live under a table location.
            let cache_entries = self.cache.entry_count() as usize;
            if table_keys.total_keys > cache_entries + 64
                || table_keys.total_locations > cache_entries * 2 + 64
            {
                self.cache.run_pending_tasks();
                let mut live_keys = 0usize;
                let mut live_locations = 0usize;
                let mut live_scoped_paths: Option<Vec<ObjectPath>> = None;
                table_keys.entries.retain(|_, entry| {
                    entry
                        .keys
                        .retain(|existing| self.cache.contains_key(existing));
                    entry.locations.retain(|loc, latest_key| {
                        if entry.keys.contains(latest_key) {
                            return true;
                        }
                        // Retain the location mapping while any live cache entry (such as a
                        // scan-cached manifest without catalog identity) remains under `loc`.
                        let Some(matcher) = LocationMatcher::parse(loc) else {
                            return false;
                        };
                        let paths = live_scoped_paths.get_or_insert_with(|| {
                            self.cache
                                .iter()
                                .map(|(cached_key, _)| cached_key.scoped_path().clone())
                                .collect()
                        });
                        paths
                            .iter()
                            .any(|scoped_path| matcher.matches_scoped_path(scoped_path))
                    });
                    if entry.keys.is_empty() && entry.locations.is_empty() {
                        false
                    } else {
                        live_keys += entry.keys.len();
                        live_locations += entry.locations.len();
                        true
                    }
                });
                table_keys.total_keys = live_keys;
                table_keys.total_locations = live_locations;
                let live_cache_entries = self.cache.entry_count() as usize;
                if live_keys > live_cache_entries + 64
                    || live_locations > live_cache_entries * 2 + 64
                {
                    *table_keys = TableKeyIndex {
                        overflowed: true,
                        ..Default::default()
                    };
                }
            }
        }
    }

    /// Invalidates all cached metadata entries associated with any of `catalog_tables` in
    /// `provider_id`, including manifest lists and manifests cached under the recorded table
    /// locations.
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
        let mut locations_to_invalidate = HashSet::new();
        if let Ok(mut table_keys) = self.table_keys.write() {
            if table_keys.overflowed {
                self.cache.invalidate_all();
                *table_keys = TableKeyIndex::default();
                return;
            }
            let mut removed_keys = 0usize;
            let mut removed_locations = 0usize;
            table_keys
                .entries
                .retain(|(indexed_provider, indexed_parts), entry| {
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
                        removed_keys += entry.keys.len();
                        removed_locations += entry.locations.len();
                        keys_to_invalidate.extend(entry.keys.iter().cloned());
                        locations_to_invalidate.extend(entry.locations.keys().cloned());
                        false
                    } else {
                        true
                    }
                });
            table_keys.total_keys = table_keys.total_keys.saturating_sub(removed_keys);
            table_keys.total_locations =
                table_keys.total_locations.saturating_sub(removed_locations);
        }
        for key in keys_to_invalidate {
            self.cache.invalidate(&key);
        }
        for location in locations_to_invalidate {
            self.invalidate_location(&location);
        }
    }

    /// Invalidates all cached metadata entries whose store scope matches `location` and whose
    /// object path falls under `location` (preserving URL escapes to match the Iceberg loaders,
    /// and supporting bucket-root tables and storage scheme aliases).
    pub fn invalidate_location(&self, location: &str) {
        let Some(matcher) = LocationMatcher::parse(location) else {
            return;
        };

        let matching_keys: HashSet<IcebergMetadataCacheKey> = self
            .cache
            .iter()
            .filter_map(|(key, _)| {
                matcher
                    .matches_scoped_path(key.scoped_path())
                    .then(|| (*key).clone())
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
            let mut removed_locations = 0usize;
            let mut remaining_scoped_paths: Option<Vec<ObjectPath>> = None;
            table_keys.entries.retain(|_, entry| {
                let before_keys = entry.keys.len();
                entry.keys.retain(|key| !matching_keys.contains(key));
                removed_keys += before_keys - entry.keys.len();
                let before_locations = entry.locations.len();
                entry.locations.retain(|loc, latest_key| {
                    if entry.keys.contains(latest_key) {
                        return true;
                    }
                    let Some(loc_matcher) = LocationMatcher::parse(loc) else {
                        return false;
                    };
                    let paths = remaining_scoped_paths.get_or_insert_with(|| {
                        self.cache
                            .iter()
                            .filter(|(cached_key, _)| !matching_keys.contains(cached_key.as_ref()))
                            .map(|(cached_key, _)| cached_key.scoped_path().clone())
                            .collect()
                    });
                    paths
                        .iter()
                        .any(|scoped_path| loc_matcher.matches_scoped_path(scoped_path))
                });
                removed_locations += before_locations - entry.locations.len();
                !entry.keys.is_empty() || !entry.locations.is_empty()
            });
            table_keys.total_keys = table_keys.total_keys.saturating_sub(removed_keys);
            table_keys.total_locations =
                table_keys.total_locations.saturating_sub(removed_locations);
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

fn canonical_store_scope(scheme: &str, authority: &str) -> String {
    let canonical_scheme = sail_common_datafusion::catalog::canonical_storage_scheme(scheme);
    format!("{canonical_scheme}://{}/", authority.to_ascii_lowercase())
}

fn decode_percent_encoded(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            #[expect(clippy::cast_possible_truncation)]
            out.push(((hi << 4) | lo) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok()
}

fn extract_canonical_store_scope(scope_part: &str) -> Option<String> {
    let raw_base = scope_part.split(' ').next()?;
    let decoded = decode_percent_encoded(raw_base)?;
    let url = Url::parse(&decoded).ok()?;
    Some(canonical_store_scope(url.scheme(), url.authority()))
}

/// Session- or task-scoped handle to [`IcebergMetadataCache`] bound to a specific object store.
#[derive(Clone)]
pub(crate) struct IcebergCacheContext {
    cache: Arc<IcebergMetadataCache>,
    object_store_url: ObjectStoreUrl,
    cache_session_id: String,
    vended_object_stores: Option<Arc<VendedObjectStores>>,
    catalog_table: Option<(String, Vec<String>)>,
    table_location: Option<String>,
}

impl CacheScopeContext for IcebergCacheContext {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.cache_session_id)
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.vended_object_stores.clone()
    }
}

impl IcebergCacheContext {
    pub(crate) fn from_session(session: &dyn Session, store_url: &Url) -> Option<Arc<Self>> {
        let cache = session.config().get_extension::<IcebergMetadataCache>()?;
        Self::new(
            cache,
            store_url,
            session.cache_session_id().into_owned(),
            session.vended_object_stores(),
        )
    }

    pub(crate) fn from_task_context(context: &TaskContext, store_url: &Url) -> Option<Arc<Self>> {
        let cache = context
            .session_config()
            .get_extension::<IcebergMetadataCache>()?;
        Self::new(
            cache,
            store_url,
            context.cache_session_id().into_owned(),
            context.vended_object_stores(),
        )
    }

    fn new(
        cache: Arc<IcebergMetadataCache>,
        store_url: &Url,
        cache_session_id: String,
        vended_object_stores: Option<Arc<VendedObjectStores>>,
    ) -> Option<Arc<Self>> {
        if !is_cacheable_url(store_url) {
            return None;
        }
        let object_store_url = object_store_url_for(store_url)?;
        Some(Arc::new(Self {
            cache,
            object_store_url,
            cache_session_id,
            vended_object_stores,
            catalog_table: None,
            table_location: Some(store_url.to_string()),
        }))
    }

    pub(crate) fn with_catalog_table(
        self: Arc<Self>,
        catalog_table: Option<(&str, &[String])>,
    ) -> Arc<Self> {
        let Some((provider_id, parts)) = catalog_table else {
            return self;
        };
        if parts.is_empty() {
            return self;
        }
        Arc::new(Self {
            cache: Arc::clone(&self.cache),
            object_store_url: self.object_store_url.clone(),
            cache_session_id: self.cache_session_id.clone(),
            vended_object_stores: self.vended_object_stores.clone(),
            catalog_table: Some((provider_id.to_string(), parts.to_vec())),
            table_location: self.table_location.clone(),
        })
    }

    /// Rebind this cache handle to a different store URL (e.g. when metadata lives on another
    /// authority than the table root).
    pub(crate) fn for_store_url(&self, store_url: &Url) -> Option<Arc<Self>> {
        if !is_cacheable_url(store_url) {
            return None;
        }
        let object_store_url = object_store_url_for(store_url)?;
        Some(Arc::new(Self {
            cache: Arc::clone(&self.cache),
            object_store_url,
            cache_session_id: self.cache_session_id.clone(),
            vended_object_stores: self.vended_object_stores.clone(),
            catalog_table: self.catalog_table.clone(),
            table_location: self.table_location.clone(),
        }))
    }

    #[cfg(test)]
    pub(crate) fn for_test(cache: Arc<IcebergMetadataCache>, store_url: &Url) -> Option<Arc<Self>> {
        Self::new(cache, store_url, "test-session".to_string(), None)
    }
}

/// Pre-fetch cache policy snapshot captured before an object-store read.
pub(crate) struct CacheInsertGuard {
    key: IcebergMetadataCacheKey,
    object_path: ObjectPath,
    metadata_location: Option<String>,
    pre_version: u64,
    pre_policy: RouteCachePolicy,
}

pub(crate) enum CacheLookup<T> {
    Hit(T),
    Miss(Option<CacheInsertGuard>),
}

impl IcebergCacheContext {
    pub(crate) fn sample_listing_policy(&self, prefix: &ObjectPath) -> (u64, RouteCachePolicy) {
        listing_route_cache_policy_with_version(&self.object_store_url, self, prefix)
    }

    pub(crate) fn validate_listing_policy(
        &self,
        prefix: &ObjectPath,
        pre_list_version: u64,
        pre_list_policy: &RouteCachePolicy,
    ) -> bool {
        let (post_list_version, post_list_policy) = self.sample_listing_policy(prefix);
        can_cache_after_policy_check(
            pre_list_version,
            pre_list_policy,
            post_list_version,
            &post_list_policy,
        )
    }

    pub(crate) fn lookup_table_metadata(
        &self,
        metadata_location: &str,
        object_path: &ObjectPath,
        fingerprint: Option<FileFingerprint>,
    ) -> CacheLookup<Arc<TableMetadata>> {
        let allow_immutable = is_immutable_metadata_file_name(metadata_location);
        if fingerprint.is_none() && !allow_immutable {
            return CacheLookup::Miss(None);
        }

        let (pre_version, pre_policy, scoped_path) =
            try_scoped_path_with_policy(&self.object_store_url, self, object_path);
        let Some(scoped_path) = scoped_path else {
            return CacheLookup::Miss(None);
        };
        let key = match fingerprint {
            Some(fingerprint) => IcebergMetadataCacheKey::TableMetadataFingerprinted {
                scoped_path,
                fingerprint,
            },
            None => IcebergMetadataCacheKey::TableMetadataImmutable { scoped_path },
        };

        if let Some(IcebergMetadataCacheEntry::TableMetadata(metadata)) = self.cache.get(&key) {
            if self.catalog_table.is_some() {
                let extra_locations =
                    collect_table_metadata_locations(Some(metadata_location), &metadata);
                self.record_table_key(&key, &extra_locations);
            }
            log::trace!("Iceberg table metadata cache hit: {}", metadata_location);
            return CacheLookup::Hit(metadata);
        }

        CacheLookup::Miss(Some(CacheInsertGuard {
            key,
            object_path: object_path.clone(),
            metadata_location: self
                .catalog_table
                .is_some()
                .then(|| metadata_location.to_string()),
            pre_version,
            pre_policy,
        }))
    }

    pub(crate) fn store_table_metadata(
        &self,
        guard: Option<CacheInsertGuard>,
        metadata: Arc<TableMetadata>,
    ) {
        let extra_locations = if self.catalog_table.is_some() && guard.is_some() {
            collect_table_metadata_locations(
                guard.as_ref().and_then(|g| g.metadata_location.as_deref()),
                &metadata,
            )
        } else {
            Vec::new()
        };
        self.store_entry(
            guard,
            IcebergMetadataCacheEntry::TableMetadata(metadata),
            &extra_locations,
        );
    }

    pub(crate) fn lookup_manifest_list(
        &self,
        object_path: &ObjectPath,
        snapshot_id: i64,
    ) -> CacheLookup<Arc<ManifestList>> {
        if !is_immutable_manifest_list_file_name(object_path.as_ref()) {
            return CacheLookup::Miss(None);
        }
        let (pre_version, pre_policy, scoped_path) =
            try_scoped_path_with_policy(&self.object_store_url, self, object_path);
        let Some(scoped_path) = scoped_path else {
            return CacheLookup::Miss(None);
        };
        let key = IcebergMetadataCacheKey::ManifestList {
            scoped_path,
            snapshot_id,
        };

        if let Some(IcebergMetadataCacheEntry::ManifestList(list)) = self.cache.get(&key) {
            self.record_table_key(&key, &[]);
            log::trace!(
                "Iceberg manifest list cache hit: path={}, snapshot_id={}",
                object_path,
                snapshot_id
            );
            return CacheLookup::Hit(list);
        }

        CacheLookup::Miss(Some(CacheInsertGuard {
            key,
            object_path: object_path.clone(),
            metadata_location: None,
            pre_version,
            pre_policy,
        }))
    }

    pub(crate) fn store_manifest_list(
        &self,
        guard: Option<CacheInsertGuard>,
        list: Arc<ManifestList>,
    ) {
        self.store_entry(guard, IcebergMetadataCacheEntry::ManifestList(list), &[]);
    }

    pub(crate) fn lookup_manifest(&self, object_path: &ObjectPath) -> CacheLookup<Arc<Manifest>> {
        if !is_immutable_manifest_file_name(object_path.as_ref()) {
            return CacheLookup::Miss(None);
        }
        let (pre_version, pre_policy, scoped_path) =
            try_scoped_path_with_policy(&self.object_store_url, self, object_path);
        let Some(scoped_path) = scoped_path else {
            return CacheLookup::Miss(None);
        };
        let key = IcebergMetadataCacheKey::Manifest { scoped_path };

        if let Some(IcebergMetadataCacheEntry::Manifest(manifest)) = self.cache.get(&key) {
            self.record_table_key(&key, &[]);
            log::trace!("Iceberg manifest cache hit: path={}", object_path);
            return CacheLookup::Hit(manifest);
        }

        CacheLookup::Miss(Some(CacheInsertGuard {
            key,
            object_path: object_path.clone(),
            metadata_location: None,
            pre_version,
            pre_policy,
        }))
    }

    pub(crate) fn store_manifest(&self, guard: Option<CacheInsertGuard>, manifest: Arc<Manifest>) {
        self.store_entry(guard, IcebergMetadataCacheEntry::Manifest(manifest), &[]);
    }

    fn record_table_key(&self, key: &IcebergMetadataCacheKey, extra_locations: &[String]) {
        let Some(catalog_table) = self.catalog_table.as_ref() else {
            return;
        };
        let mut locations: Vec<&str> = Vec::new();
        let mut matchers: Vec<LocationMatcher> = Vec::new();
        for candidate in self
            .table_location
            .as_deref()
            .into_iter()
            .chain(extra_locations.iter().map(String::as_str))
        {
            let trimmed = candidate.trim();
            if trimmed.is_empty() || locations.contains(&trimmed) {
                continue;
            }
            if let Some(candidate_matcher) = LocationMatcher::parse(trimmed) {
                if matchers
                    .iter()
                    .any(|existing| existing.covers(&candidate_matcher))
                {
                    continue;
                }
                matchers.push(candidate_matcher);
            }
            locations.push(trimmed);
        }
        self.cache
            .record_table_entry(Some(catalog_table), key, &locations);
    }

    fn store_entry(
        &self,
        guard: Option<CacheInsertGuard>,
        entry: IcebergMetadataCacheEntry,
        extra_locations: &[String],
    ) {
        let Some(guard) = guard else {
            return;
        };
        let (post_version, post_policy) =
            read_route_cache_policy_with_version(&self.object_store_url, self, &guard.object_path);
        if can_cache_after_policy_check(
            guard.pre_version,
            &guard.pre_policy,
            post_version,
            &post_policy,
        ) {
            self.cache.insert(guard.key.clone(), entry);
            self.record_table_key(&guard.key, extra_locations);
        }
    }
}

fn parent_directory_url(location: &str) -> Option<String> {
    let mut url = Url::parse(location.trim()).ok()?;
    let parent_path = {
        let path = url.path().trim_end_matches('/');
        let slash = path.rfind('/')?;
        if slash == 0 {
            "/".to_string()
        } else {
            path[..=slash].to_string()
        }
    };
    url.set_path(&parent_path);
    url.set_query(None);
    url.set_fragment(None);
    Some(url.to_string())
}

fn resolve_write_metadata_path(metadata: &TableMetadata) -> Option<String> {
    let raw = metadata.properties.get("write.metadata.path")?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(url) = Url::parse(raw) {
        return Some(url.to_string());
    }
    let mut base = Url::parse(metadata.location.trim()).ok()?;
    if !base.path().ends_with('/') {
        let with_slash = format!("{}/", base.path());
        base.set_path(&with_slash);
    }
    base.join(raw).ok().map(|url| url.to_string())
}

/// Collects the table root and any off-root metadata directories (from `write.metadata.path`,
/// `metadata_location`, and the current snapshot's `manifest_list`) so catalog-level invalidation
/// can evict scan-cached manifests stored outside `metadata.location`.
fn collect_table_metadata_locations(
    metadata_location: Option<&str>,
    metadata: &TableMetadata,
) -> Vec<String> {
    let mut locations = Vec::with_capacity(4);
    if !metadata.location.trim().is_empty() {
        locations.push(metadata.location.clone());
    }
    if let Some(write_meta_path) = resolve_write_metadata_path(metadata) {
        locations.push(write_meta_path);
    }
    if let Some(meta_dir) = metadata_location.and_then(parent_directory_url) {
        locations.push(meta_dir);
    }
    if let Some(snapshot_id) = metadata.current_snapshot_id
        && let Some(snapshot) = metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id == snapshot_id)
        && let Some(manifest_list_dir) = parent_directory_url(snapshot.manifest_list())
    {
        locations.push(manifest_list_dir);
    }
    locations
}

pub(crate) fn is_cacheable_url(url: &Url) -> bool {
    !url.scheme().eq_ignore_ascii_case("memory") && !url.scheme().eq_ignore_ascii_case("file")
}

fn object_store_url_for(url: &Url) -> Option<ObjectStoreUrl> {
    let authority = url.authority();
    let base = format!("{}://{}/", url.scheme(), authority);
    ObjectStoreUrl::parse(base).ok()
}

/// Returns `true` when `path` names a UUID-tagged Iceberg metadata file (e.g.
/// `00001-<uuid>.metadata.json`, `00001-<uuid>.gz.metadata.json`, or `<uuid>.metadata.json`)
/// rather than a version-only Hadoop name like `v1.metadata.json` that could be overwritten
/// if a table is dropped and recreated at the same path.
pub(crate) fn is_immutable_metadata_file_name(path: &str) -> bool {
    let Some(file_name) = path.rsplit('/').next() else {
        return false;
    };
    let stem = if let Some(stem) = file_name.strip_suffix(".metadata.json.gz") {
        stem
    } else if let Some(stem) = file_name.strip_suffix(".metadata.json") {
        stem.strip_suffix(".gz").unwrap_or(stem)
    } else {
        return false;
    };

    if Uuid::parse_str(stem).is_ok() {
        return true;
    }
    if let Some((prefix, rest)) = stem.split_once('-')
        && prefix.parse::<i32>().is_ok()
        && Uuid::parse_str(rest).is_ok()
    {
        return true;
    }
    false
}

fn has_trailing_uuid(stem: &str) -> bool {
    if Uuid::parse_str(stem).is_ok() {
        return true;
    }
    for uuid_len in [36usize, 32usize] {
        if stem.len() > uuid_len + 1 {
            let sep_idx = stem.len() - uuid_len - 1;
            if stem.as_bytes()[sep_idx] == b'-'
                && stem.is_char_boundary(sep_idx + 1)
                && Uuid::parse_str(&stem[sep_idx + 1..]).is_ok()
            {
                return true;
            }
        }
    }
    false
}

/// Returns `true` when `path` names a UUID-tagged Iceberg manifest list file (e.g.
/// `snap-<id>-<attempt>-<uuid>.avro`, `snap-<id>-<uuid>.avro`, or `<uuid>.avro`)
/// rather than a deterministic name like `snap-1.avro` or `list.avro`.
pub(crate) fn is_immutable_manifest_list_file_name(path: &str) -> bool {
    let Some(file_name) = path.rsplit('/').next() else {
        return false;
    };
    let Some(stem) = file_name.strip_suffix(".avro") else {
        return false;
    };
    has_trailing_uuid(stem)
}

/// Returns `true` when `path` names a UUID-tagged Iceberg manifest file (e.g.
/// `<uuid>-m0.avro`, `manifest-<uuid>.avro`, or `<uuid>.avro`) rather than a
/// deterministic name like `manifest.avro` or `m0.avro`.
pub(crate) fn is_immutable_manifest_file_name(path: &str) -> bool {
    let Some(file_name) = path.rsplit('/').next() else {
        return false;
    };
    let Some(stem) = file_name.strip_suffix(".avro") else {
        return false;
    };
    if has_trailing_uuid(stem) {
        return true;
    }
    if let Some((prefix, suffix)) = stem.rsplit_once("-m")
        && !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
        && Uuid::parse_str(prefix).is_ok()
    {
        return true;
    }
    false
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use chrono::Utc;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use object_store::ObjectMeta;
    use object_store::path::Path as ObjectPath;
    use url::Url;

    use super::*;
    use crate::spec::{
        FormatVersion, ManifestContentType, ManifestMetadata, PartitionSpec, Schema,
    };

    fn dummy_table_metadata(location: &str) -> TableMetadata {
        serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": location,
            "last-sequence-number": 0,
            "last-updated-ms": 1700000000000i64,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]
            }],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {}
        }))
        .expect("valid TableMetadata")
    }

    fn session_with_cache(cache: Arc<IcebergMetadataCache>) -> SessionContext {
        let mut config = SessionConfig::new();
        config.set_extension(cache);
        SessionContext::new_with_config(config)
    }

    #[test]
    fn recognizes_uuid_metadata_file_names() {
        assert!(is_immutable_metadata_file_name(
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/t/metadata/00001-bd906859f70c4296af5a9f02b2a285cd.metadata.json"
        ));
        assert!(is_immutable_metadata_file_name(
            "s3://bucket/t/metadata/00004-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json"
        ));
        assert!(is_immutable_metadata_file_name(
            "s3://bucket/t/metadata/00005-9441e604-b3c2-498a-a45a-6320e8ab9006.gz.metadata.json"
        ));
        assert!(is_immutable_metadata_file_name(
            "s3://bucket/t/metadata/00006-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json.gz"
        ));
        assert!(is_immutable_metadata_file_name(
            "s3://bucket/t/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json"
        ));
        assert!(!is_immutable_metadata_file_name(
            "s3://bucket/t/metadata/v1.metadata.json"
        ));
        assert!(!is_immutable_metadata_file_name(
            "s3://bucket/t/metadata/v2.gz.metadata.json"
        ));
    }

    #[test]
    fn bypasses_memory_and_file_urls() {
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(16)));
        let ctx = session_with_cache(cache);
        let state = ctx.state();

        let mem = Url::parse("memory:///table/").expect("url");
        let file = Url::parse("file:///tmp/table/").expect("url");
        let abfss =
            Url::parse("abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/t/").expect("url");

        assert!(IcebergCacheContext::from_session(&state, &mem).is_none());
        assert!(IcebergCacheContext::from_session(&state, &file).is_none());
        assert!(IcebergCacheContext::from_session(&state, &abfss).is_some());
    }

    #[test]
    fn caches_uuid_table_metadata_and_skips_unfingerprinted_hadoop_name() {
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(16)));
        let ctx = session_with_cache(cache);
        let state = ctx.state();
        let url = Url::parse("s3://bucket/warehouse/db/t/").expect("url");
        let cache_ctx = IcebergCacheContext::from_session(&state, &url).expect("cache ctx");

        let uuid_loc = "s3://bucket/warehouse/db/t/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let uuid_path = ObjectPath::from(
            "warehouse/db/t/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json",
        );
        let loads = AtomicUsize::new(0);

        for _ in 0..3 {
            match cache_ctx.lookup_table_metadata(uuid_loc, &uuid_path, None) {
                CacheLookup::Hit(_) => {}
                CacheLookup::Miss(guard) => {
                    loads.fetch_add(1, Ordering::SeqCst);
                    cache_ctx.store_table_metadata(
                        guard,
                        Arc::new(dummy_table_metadata("s3://bucket/warehouse/db/t")),
                    );
                }
            }
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // Unfingerprinted v1.metadata.json must NOT be cached.
        let v1_loc = "s3://bucket/warehouse/db/t/metadata/v1.metadata.json";
        let v1_path = ObjectPath::from("warehouse/db/t/metadata/v1.metadata.json");
        let v1_loads = AtomicUsize::new(0);
        for _ in 0..2 {
            match cache_ctx.lookup_table_metadata(v1_loc, &v1_path, None) {
                CacheLookup::Hit(_) => {}
                CacheLookup::Miss(guard) => {
                    v1_loads.fetch_add(1, Ordering::SeqCst);
                    cache_ctx.store_table_metadata(
                        guard,
                        Arc::new(dummy_table_metadata("s3://bucket/warehouse/db/t")),
                    );
                }
            }
        }
        assert_eq!(v1_loads.load(Ordering::SeqCst), 2);

        // Fingerprinted v1.metadata.json caches for matching fingerprint and invalidates on change.
        let fp1 = FileFingerprint::from_meta(&ObjectMeta {
            location: v1_path.clone(),
            last_modified: Utc::now(),
            size: 123,
            e_tag: Some("\"etag-1\"".to_string()),
            version: None,
        });
        let fp2 = FileFingerprint::from_meta(&ObjectMeta {
            location: v1_path.clone(),
            last_modified: Utc::now(),
            size: 124,
            e_tag: Some("\"etag-2\"".to_string()),
            version: None,
        });
        let fp_loads = AtomicUsize::new(0);
        for fp in [&fp1, &fp1, &fp2] {
            match cache_ctx.lookup_table_metadata(v1_loc, &v1_path, Some(fp.clone())) {
                CacheLookup::Hit(_) => {}
                CacheLookup::Miss(guard) => {
                    fp_loads.fetch_add(1, Ordering::SeqCst);
                    cache_ctx.store_table_metadata(
                        guard,
                        Arc::new(dummy_table_metadata("s3://bucket/warehouse/db/t")),
                    );
                }
            }
        }
        assert_eq!(fp_loads.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn recognizes_uuid_manifest_list_and_manifest_file_names() {
        // Manifest list files
        assert!(is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/snap-1-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro"
        ));
        assert!(is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/snap-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro"
        ));
        assert!(is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/snap-1-1-bd906859f70c4296af5a9f02b2a285cd.avro"
        ));
        assert!(is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006.avro"
        ));
        assert!(!is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/snap-1.avro"
        ));
        assert!(!is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/snap-1-1-uuid.avro"
        ));
        assert!(!is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/list.avro"
        ));
        assert!(!is_immutable_manifest_list_file_name(
            "lh/Tables/t/metadata/snap-1-9441e604-b3c2-498a-a45a-6320e8ab9006.json"
        ));

        // Manifest files
        assert!(is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006-m0.avro"
        ));
        assert!(is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/bd906859f70c4296af5a9f02b2a285cd-m12.avro"
        ));
        assert!(is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/manifest-9441e604-b3c2-498a-a45a-6320e8ab9006.avro"
        ));
        assert!(is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006.avro"
        ));
        assert!(!is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/manifest.avro"
        ));
        assert!(!is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/manifest-0.avro"
        ));
        assert!(!is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/manifest-uuid.avro"
        ));
        assert!(!is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/m0.avro"
        ));
        assert!(!is_immutable_manifest_file_name(
            "lh/Tables/t/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006-m.avro"
        ));
    }

    #[test]
    fn caches_uuid_manifest_list_and_manifest_and_bypasses_non_uuid() {
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(16)));
        let ctx = session_with_cache(cache);
        let state = ctx.state();
        let url =
            Url::parse("abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/t/").expect("url");
        let cache_ctx = IcebergCacheContext::from_session(&state, &url).expect("cache ctx");

        let ml_path = ObjectPath::from(
            "lh/Tables/t/metadata/snap-1-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro",
        );
        let ml_loads = AtomicUsize::new(0);
        for _ in 0..3 {
            match cache_ctx.lookup_manifest_list(&ml_path, 1) {
                CacheLookup::Hit(_) => {}
                CacheLookup::Miss(guard) => {
                    ml_loads.fetch_add(1, Ordering::SeqCst);
                    cache_ctx.store_manifest_list(guard, Arc::new(ManifestList::new(vec![])));
                }
            }
        }
        assert_eq!(ml_loads.load(Ordering::SeqCst), 1);

        // Non-UUID manifest list must bypass cache.
        let non_uuid_ml = ObjectPath::from("lh/Tables/t/metadata/snap-1.avro");
        assert!(matches!(
            cache_ctx.lookup_manifest_list(&non_uuid_ml, 1),
            CacheLookup::Miss(None)
        ));

        let m_path =
            ObjectPath::from("lh/Tables/t/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006-m0.avro");
        let m_loads = AtomicUsize::new(0);
        for _ in 0..3 {
            match cache_ctx.lookup_manifest(&m_path) {
                CacheLookup::Hit(_) => {}
                CacheLookup::Miss(guard) => {
                    m_loads.fetch_add(1, Ordering::SeqCst);
                    cache_ctx.store_manifest(
                        guard,
                        Arc::new(Manifest::new(
                            ManifestMetadata::new(
                                Arc::new(Schema::builder().build().expect("schema")),
                                0,
                                PartitionSpec::unpartitioned_spec(),
                                FormatVersion::V2,
                                ManifestContentType::Data,
                            ),
                            vec![],
                        )),
                    );
                }
            }
        }
        assert_eq!(m_loads.load(Ordering::SeqCst), 1);

        // Non-UUID manifest must bypass cache.
        let non_uuid_m = ObjectPath::from("lh/Tables/t/metadata/manifest.avro");
        assert!(matches!(
            cache_ctx.lookup_manifest(&non_uuid_m),
            CacheLookup::Miss(None)
        ));
    }

    #[test]
    fn vended_credentials_isolate_and_invalidate_on_rotation() {
        use datafusion::execution::object_store::DefaultObjectStoreRegistry;
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::{
            S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
        };
        use sail_object_store::{
            ScopedRouteInstall, StorageCredentialFetch, StorageRouteTarget, TableOwnerKey,
            VendedRegistryTarget, VendedStoreFactory,
        };

        let table_url = Url::parse("s3://bucket/warehouse/db/t/").expect("url");
        let meta_loc = "s3://bucket/warehouse/db/t/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let meta_path = ObjectPath::from(
            "warehouse/db/t/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json",
        );

        let make_route_for = |route_url: &Url, tok: &str, ep: &str| -> ScopedRouteInstall {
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
            let target = StorageRouteTarget::from_url(route_url).expect("target");
            ScopedRouteInstall::new(target, creds, fetch)
        };
        let make_route =
            |tok: &str, ep: &str| -> ScopedRouteInstall { make_route_for(&table_url, tok, ep) };

        let make_vended = |tok: &str, ep: &str| -> (Arc<VendedObjectStores>, TableOwnerKey) {
            use datafusion::execution::object_store::ObjectStoreRegistry;

            let registry = Arc::new(DefaultObjectStoreRegistry::new());
            registry.register_store(&table_url, Arc::new(InMemory::new()));
            let factory: VendedStoreFactory =
                Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
            let vended = Arc::new(VendedObjectStores::with_factory(
                VendedRegistryTarget::Generic(registry),
                factory,
            ));
            let owner = TableOwnerKey::new("cat", ["db"], "tbl", false);
            vended
                .install_all(&owner, vec![make_route(tok, ep)])
                .expect("install route");
            (vended, owner)
        };

        let shared_cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(64)));

        // Session A with vended credentials v1
        let (vended_a, owner_a) = make_vended("v1", "http://ep1.test");
        let mut cfg_a = SessionConfig::new();
        cfg_a.set_extension(Arc::clone(&shared_cache));
        cfg_a.set_extension(Arc::clone(&vended_a));
        let session_a = SessionContext::new_with_config(cfg_a);
        let state_a = session_a.state();
        let cache_a = IcebergCacheContext::from_session(&state_a, &table_url).expect("cache A");

        // Session B sharing the same global cache but with distinct vended credentials v2
        let (vended_b, _owner_b) = make_vended("v2", "http://ep2.test");
        let mut cfg_b = SessionConfig::new();
        cfg_b.set_extension(Arc::clone(&shared_cache));
        cfg_b.set_extension(Arc::clone(&vended_b));
        let session_b = SessionContext::new_with_config(cfg_b);
        let state_b = session_b.state();
        let cache_b = IcebergCacheContext::from_session(&state_b, &table_url).expect("cache B");

        // Populate cache from Session A.
        let guard_a = match cache_a.lookup_table_metadata(meta_loc, &meta_path, None) {
            CacheLookup::Miss(guard) => guard,
            CacheLookup::Hit(_) => None,
        }
        .expect("expected cold miss with insert guard for session A");
        cache_a.store_table_metadata(
            Some(guard_a),
            Arc::new(dummy_table_metadata("s3://bucket/warehouse/db/t")),
        );
        // Session A hits its own entry.
        assert!(matches!(
            cache_a.lookup_table_metadata(meta_loc, &meta_path, None),
            CacheLookup::Hit(_)
        ));
        // Session B must NOT hit Session A's entry.
        assert!(matches!(
            cache_b.lookup_table_metadata(meta_loc, &meta_path, None),
            CacheLookup::Miss(_)
        ));

        // Rotate Session A's credentials between lookups: old entry must not be reused.
        vended_a
            .install_all(&owner_a, vec![make_route("v3", "http://ep3.test")])
            .expect("rotate route");
        let guard_before_rotate = match cache_a.lookup_table_metadata(meta_loc, &meta_path, None) {
            CacheLookup::Miss(guard) => guard,
            CacheLookup::Hit(_) => None,
        }
        .expect("rotated credentials must miss cached entry with insert guard");

        // Rotate Session A's credentials while the fetch is in flight (between lookup and store):
        // storing with the stale guard must be rejected.
        vended_a
            .install_all(&owner_a, vec![make_route("v4", "http://ep4.test")])
            .expect("rotate route in-flight");
        cache_a.store_table_metadata(
            Some(guard_before_rotate),
            Arc::new(dummy_table_metadata("s3://bucket/warehouse/db/t")),
        );
        assert!(matches!(
            cache_a.lookup_table_metadata(meta_loc, &meta_path, None),
            CacheLookup::Miss(_)
        ));

        // Pre-listing TOCTOU: if credentials rotate between sampling pre-list policy and
        // post-list validation, validate_listing_policy must fail closed.
        let metadata_prefix = ObjectPath::from("warehouse/db/t/metadata");
        let (pre_list_version, pre_list_policy) = cache_a.sample_listing_policy(&metadata_prefix);
        vended_a
            .install_all(&owner_a, vec![make_route("v5", "http://ep5.test")])
            .expect("rotate route during listing");
        assert!(!cache_a.validate_listing_policy(
            &metadata_prefix,
            pre_list_version,
            &pre_list_policy,
        ));

        // More-specific descendant route under metadata/:
        // (a) When the descendant route is stable, listing policy validation at metadata/ passes
        //     and file-level lookup/store still populates and hits the cache.
        // (b) When the descendant route rotates during listing, listing policy validation at
        //     metadata/ fails closed.
        let file_route_url = Url::parse(meta_loc).expect("file route url");
        let child_owner = TableOwnerKey::new("cat", ["db"], "tbl_meta_file", false);
        vended_a
            .install_all(
                &child_owner,
                vec![make_route_for(
                    &file_route_url,
                    "child-v1",
                    "http://child1.test",
                )],
            )
            .expect("install descendant route");

        let (pre_ver_stable, pre_pol_stable) = cache_a.sample_listing_policy(&metadata_prefix);
        assert!(
            cache_a.validate_listing_policy(&metadata_prefix, pre_ver_stable, &pre_pol_stable,)
        );
        let child_guard = match cache_a.lookup_table_metadata(meta_loc, &meta_path, None) {
            CacheLookup::Miss(guard) => guard,
            CacheLookup::Hit(_) => None,
        }
        .expect("stable more-specific file route must return insert guard");
        cache_a.store_table_metadata(
            Some(child_guard),
            Arc::new(dummy_table_metadata("s3://bucket/warehouse/db/t")),
        );
        assert!(matches!(
            cache_a.lookup_table_metadata(meta_loc, &meta_path, None),
            CacheLookup::Hit(_)
        ));

        let (pre_ver_rotate, pre_pol_rotate) = cache_a.sample_listing_policy(&metadata_prefix);
        vended_a
            .install_all(
                &child_owner,
                vec![make_route_for(
                    &file_route_url,
                    "child-v2",
                    "http://child2.test",
                )],
            )
            .expect("rotate descendant route during listing");
        assert!(!cache_a.validate_listing_policy(
            &metadata_prefix,
            pre_ver_rotate,
            &pre_pol_rotate,
        ));
    }

    #[test]
    fn fingerprint_matches_get_meta_tolerates_rfc2822_whole_second_truncation() {
        use chrono::{TimeZone, Utc};

        let path = ObjectPath::from("warehouse/db/t/metadata/v1.metadata.json");
        let listed_meta = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 456_789_000).unwrap(),
            size: 512,
            e_tag: Some("\"abc123\"".to_string()),
            version: None,
        };
        let listed_fp = FileFingerprint::from_meta(&listed_meta);

        // S3/GCS GET returns RFC 2822 whole-second Last-Modified (subsec_nanos == 0).
        let get_whole_sec = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            size: 512,
            e_tag: Some("abc123".to_string()),
            version: None,
        };
        assert!(listed_fp.matches_get_meta(&get_whole_sec));

        // Exact sub-second match also passes.
        assert!(listed_fp.matches_get_meta(&listed_meta));

        // Different non-zero sub-second nanos must NOT match.
        let get_diff_nanos = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 999_000_000).unwrap(),
            size: 512,
            e_tag: Some("\"abc123\"".to_string()),
            version: None,
        };
        assert!(!listed_fp.matches_get_meta(&get_diff_nanos));

        // Different second, size, or e_tag must NOT match.
        let get_diff_sec = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_001, 0).unwrap(),
            size: 512,
            e_tag: Some("\"abc123\"".to_string()),
            version: None,
        };
        assert!(!listed_fp.matches_get_meta(&get_diff_sec));

        let get_diff_size = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            size: 513,
            e_tag: Some("\"abc123\"".to_string()),
            version: None,
        };
        assert!(!listed_fp.matches_get_meta(&get_diff_size));

        let get_diff_etag = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            size: 512,
            e_tag: Some("\"other\"".to_string()),
            version: None,
        };
        assert!(!listed_fp.matches_get_meta(&get_diff_etag));

        // Without a non-empty ETag validator, whole-second truncation must NOT be relaxed.
        let listed_no_etag = FileFingerprint::from_meta(&ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 400_000_000).unwrap(),
            size: 512,
            e_tag: None,
            version: None,
        });
        let get_no_etag_truncated = ObjectMeta {
            location: path.clone(),
            last_modified: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            size: 512,
            e_tag: None,
            version: None,
        };
        assert!(!listed_no_etag.matches_get_meta(&get_no_etag_truncated));

        let get_no_etag_exact = ObjectMeta {
            location: path,
            last_modified: Utc.timestamp_opt(1_700_000_000, 400_000_000).unwrap(),
            size: 512,
            e_tag: None,
            version: None,
        };
        assert!(listed_no_etag.matches_get_meta(&get_no_etag_exact));
    }

    #[test]
    fn invalidate_location_handles_encoded_paths_bucket_root_and_cross_bucket_isolation() {
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(64)));
        let ctx = session_with_cache(Arc::clone(&cache));
        let state = ctx.state();

        // 1. Table with percent-encoded space in path on bucket-a, populated through the
        //    production loaders' URL-to-object-path conversion (which preserves URL escapes).
        let encoded_url = Url::parse("s3://bucket-a/db/my%20table/").expect("url");
        let encoded_ctx = IcebergCacheContext::from_session(&state, &encoded_url).expect("ctx");
        let encoded_meta_loc = "s3://bucket-a/db/my%20table/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let encoded_meta_path =
            crate::utils::url_to_object_path(&Url::parse(encoded_meta_loc).expect("meta url"))
                .expect("encoded meta path");
        let encoded_ml_url = Url::parse(
            "s3://bucket-a/db/my%20table/metadata/snap-1-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro",
        )
        .expect("ml url");
        let encoded_ml_path =
            crate::utils::url_to_object_path(&encoded_ml_url).expect("encoded ml path");
        let encoded_manifest_url = Url::parse(
            "s3://bucket-a/db/my%20table/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006-m0.avro",
        )
        .expect("manifest url");
        let encoded_manifest_path =
            crate::utils::url_to_object_path(&encoded_manifest_url).expect("encoded manifest path");

        // 2. Sibling path with same prefix in bucket-a (`/db/my%20table%202/`), nested path
        //    (`/archive/db/my%20table/`), and distinct decoded-space key (`/db/my table/`) must
        //    NOT be evicted when invalidating `s3a://bucket-a/db/my%20table`.
        let sibling_path = crate::utils::url_to_object_path(
            &Url::parse("s3://bucket-a/db/my%20table%202/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json")
                .expect("sibling url"),
        )
        .expect("sibling path");
        let nested_path = crate::utils::url_to_object_path(
            &Url::parse("s3://bucket-a/archive/db/my%20table/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json")
                .expect("nested url"),
        )
        .expect("nested path");
        let decoded_space_path = ObjectPath::parse(
            "db/my table/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json",
        )
        .expect("decoded space path");

        // 3. Identical path in unrelated `bucket-b` (Global cache cross-bucket isolation).
        let bucket_b_url = Url::parse("s3://bucket-b/db/my%20table/").expect("url");
        let bucket_b_ctx = IcebergCacheContext::from_session(&state, &bucket_b_url).expect("ctx");

        // 4. Bucket-root table (`s3://bucket-root/`).
        let root_url = Url::parse("s3://bucket-root/").expect("url");
        let root_ctx = IcebergCacheContext::from_session(&state, &root_url).expect("ctx");
        let root_meta_loc =
            "s3://bucket-root/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let root_meta_path =
            crate::utils::url_to_object_path(&Url::parse(root_meta_loc).expect("root meta url"))
                .expect("root meta path");

        // Populate all entries.
        for (c, loc, path) in [
            (&encoded_ctx, encoded_meta_loc, &encoded_meta_path),
            (&encoded_ctx, encoded_meta_loc, &sibling_path),
            (&encoded_ctx, encoded_meta_loc, &nested_path),
            (&encoded_ctx, encoded_meta_loc, &decoded_space_path),
            (&bucket_b_ctx, encoded_meta_loc, &encoded_meta_path),
            (&root_ctx, root_meta_loc, &root_meta_path),
        ] {
            let guard = match c.lookup_table_metadata(loc, path, None) {
                CacheLookup::Miss(g) => g,
                CacheLookup::Hit(_) => None,
            }
            .expect("miss with guard");
            c.store_table_metadata(
                Some(guard),
                Arc::new(dummy_table_metadata("s3://bucket-a/db/t")),
            );
        }
        let ml_guard = match encoded_ctx.lookup_manifest_list(&encoded_ml_path, 1) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("ml miss");
        encoded_ctx.store_manifest_list(Some(ml_guard), Arc::new(ManifestList::new(vec![])));
        let manifest_guard = match encoded_ctx.lookup_manifest(&encoded_manifest_path) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("manifest miss");
        encoded_ctx.store_manifest(
            Some(manifest_guard),
            Arc::new(Manifest::new(
                ManifestMetadata::new(
                    Arc::new(Schema::builder().build().expect("schema")),
                    0,
                    PartitionSpec::unpartitioned_spec(),
                    FormatVersion::V2,
                    ManifestContentType::Data,
                ),
                vec![],
            )),
        );

        // Invalidate `s3a://bucket-a/db/my%20table` (scheme alias + preserved URL escape).
        cache.invalidate_location("s3a://bucket-a/db/my%20table");

        assert!(matches!(
            encoded_ctx.lookup_table_metadata(encoded_meta_loc, &encoded_meta_path, None),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            encoded_ctx.lookup_manifest_list(&encoded_ml_path, 1),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            encoded_ctx.lookup_manifest(&encoded_manifest_path),
            CacheLookup::Miss(_)
        ));
        // Sibling, nested, decoded-space, bucket-b, and bucket-root entries must remain cached.
        assert!(matches!(
            encoded_ctx.lookup_table_metadata(encoded_meta_loc, &sibling_path, None),
            CacheLookup::Hit(_)
        ));
        assert!(matches!(
            encoded_ctx.lookup_table_metadata(encoded_meta_loc, &nested_path, None),
            CacheLookup::Hit(_)
        ));
        assert!(matches!(
            encoded_ctx.lookup_table_metadata(encoded_meta_loc, &decoded_space_path, None),
            CacheLookup::Hit(_)
        ));
        assert!(matches!(
            bucket_b_ctx.lookup_table_metadata(encoded_meta_loc, &encoded_meta_path, None),
            CacheLookup::Hit(_)
        ));
        assert!(matches!(
            root_ctx.lookup_table_metadata(root_meta_loc, &root_meta_path, None),
            CacheLookup::Hit(_)
        ));

        // Invalidate bucket-root table (`s3://bucket-root/` and `s3://bucket-root`).
        cache.invalidate_location("s3://bucket-root/");
        assert!(matches!(
            root_ctx.lookup_table_metadata(root_meta_loc, &root_meta_path, None),
            CacheLookup::Miss(_)
        ));
        // Repopulate and verify bucket-root without trailing slash also invalidates.
        let root_guard = match root_ctx.lookup_table_metadata(root_meta_loc, &root_meta_path, None)
        {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("root miss");
        root_ctx.store_table_metadata(
            Some(root_guard),
            Arc::new(dummy_table_metadata("s3://bucket-root")),
        );
        assert!(matches!(
            root_ctx.lookup_table_metadata(root_meta_loc, &root_meta_path, None),
            CacheLookup::Hit(_)
        ));
        cache.invalidate_location("s3://bucket-root");
        assert!(matches!(
            root_ctx.lookup_table_metadata(root_meta_loc, &root_meta_path, None),
            CacheLookup::Miss(_)
        ));
        // bucket-b must still remain cached.
        assert!(matches!(
            bucket_b_ctx.lookup_table_metadata(encoded_meta_loc, &encoded_meta_path, None),
            CacheLookup::Hit(_)
        ));
    }

    #[test]
    fn invalidate_tables_evicts_table_metadata_and_manifests_without_listing_cache() {
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(64)));
        let ctx = session_with_cache(Arc::clone(&cache));
        let state = ctx.state();

        let src_url = Url::parse("s3://warehouse/db/src/").expect("url");
        let short_name = vec!["unity".to_string(), "db".to_string(), "src".to_string()];
        let src_table_ctx = IcebergCacheContext::from_session(&state, &src_url)
            .expect("ctx")
            .with_catalog_table(Some(("unity", &short_name)));
        // Manifest scan uses a context without catalog_table (matching `IcebergScan::plan_files`).
        let src_scan_ctx = IcebergCacheContext::from_session(&state, &src_url).expect("scan ctx");

        let other_url = Url::parse("s3://warehouse/db2/src/").expect("url");
        let other_name = vec!["unity".to_string(), "db2".to_string(), "src".to_string()];
        let other_ctx = IcebergCacheContext::from_session(&state, &other_url)
            .expect("ctx")
            .with_catalog_table(Some(("unity", &other_name)));

        let src_meta_loc = "s3://warehouse/db/src/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let src_meta_path = ObjectPath::from(
            "db/src/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json",
        );
        let src_ml_path =
            ObjectPath::from("db/src/metadata/snap-1-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro");
        let other_meta_loc = "s3://warehouse/db2/src/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let other_meta_path = ObjectPath::from(
            "db2/src/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json",
        );

        let guard = match src_table_ctx.lookup_table_metadata(src_meta_loc, &src_meta_path, None) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("miss");
        src_table_ctx.store_table_metadata(
            Some(guard),
            Arc::new(dummy_table_metadata("s3://warehouse/db/src")),
        );

        let ml_guard = match src_scan_ctx.lookup_manifest_list(&src_ml_path, 1) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("ml miss");
        src_scan_ctx.store_manifest_list(Some(ml_guard), Arc::new(ManifestList::new(vec![])));

        let other_guard =
            match other_ctx.lookup_table_metadata(other_meta_loc, &other_meta_path, None) {
                CacheLookup::Miss(g) => g,
                CacheLookup::Hit(_) => None,
            }
            .expect("other miss");
        other_ctx.store_table_metadata(
            Some(other_guard),
            Arc::new(dummy_table_metadata("s3://warehouse/db2/src")),
        );

        // Exercise IcebergLakeSource::prepare_table_cache_invalidation with empty `locations`
        // (simulating `file_listing_cache = none`) and canonical table name `["unity", "main", "DB", "SRC"]`.
        let invalidator =
            sail_common_datafusion::lakesource::LakeSource::prepare_table_cache_invalidation(
                &crate::IcebergLakeSource,
                ctx.task_ctx().as_ref(),
            )
            .expect("invalidator");
        invalidator(
            "unity",
            &[vec![
                "unity".to_string(),
                "main".to_string(),
                "DB".to_string(),
                "SRC".to_string(),
            ]],
            &[],
        );

        // Both table metadata AND scan-cached manifest list for `db.src` must be evicted.
        assert!(matches!(
            src_table_ctx.lookup_table_metadata(src_meta_loc, &src_meta_path, None),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            src_scan_ctx.lookup_manifest_list(&src_ml_path, 1),
            CacheLookup::Miss(_)
        ));
        // Unrelated table in `db2` must remain cached.
        assert!(matches!(
            other_ctx.lookup_table_metadata(other_meta_loc, &other_meta_path, None),
            CacheLookup::Hit(_)
        ));
    }

    #[test]
    fn secondary_table_key_index_stays_bounded_for_single_table_with_many_commits() {
        let max_entries = 16u64;
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(max_entries)));
        let ctx = session_with_cache(Arc::clone(&cache));
        let state = ctx.state();

        let table_url = Url::parse("s3://warehouse/db/hot_table/").expect("url");
        let table_name = vec![
            "unity".to_string(),
            "db".to_string(),
            "hot_table".to_string(),
        ];
        let table_ctx = IcebergCacheContext::from_session(&state, &table_url)
            .expect("ctx")
            .with_catalog_table(Some(("unity", &table_name)));

        let total_inserts = max_entries as usize + 150;
        for i in 0..total_inserts {
            let uuid = Uuid::new_v4();
            let meta_loc =
                format!("s3://warehouse/db/hot_table/metadata/{i:05}-{uuid}.metadata.json");
            let meta_path =
                ObjectPath::from(format!("db/hot_table/metadata/{i:05}-{uuid}.metadata.json"));
            let guard = match table_ctx.lookup_table_metadata(&meta_loc, &meta_path, None) {
                CacheLookup::Miss(g) => g,
                CacheLookup::Hit(_) => None,
            }
            .expect("miss");
            table_ctx.store_table_metadata(
                Some(guard),
                Arc::new(dummy_table_metadata(&format!(
                    "s3://warehouse/db/hot_table/rev_{i}"
                ))),
            );
        }

        let index = cache.table_keys.read().expect("read table_keys");
        let actual_keys: usize = index.entries.values().map(|entry| entry.keys.len()).sum();
        let actual_locations: usize = index
            .entries
            .values()
            .map(|entry| entry.locations.len())
            .sum();
        assert_eq!(index.total_keys, actual_keys);
        assert!(
            index.total_keys <= max_entries as usize + 64,
            "expected indexed keys to stay bounded near max_entries ({max_entries}), got {}",
            index.total_keys
        );
        assert!(
            actual_locations <= max_entries as usize + 65,
            "expected indexed locations to stay bounded, got {actual_locations}"
        );
    }

    #[test]
    fn many_aliases_of_one_metadata_file_fall_back_to_full_invalidation() {
        let cache = Arc::new(IcebergMetadataCache::new(None, Some(4)));
        let ctx = session_with_cache(Arc::clone(&cache));
        let state = ctx.state();
        let url = Url::parse("s3://warehouse/db/shared/").expect("url");
        let file = format!("db/shared/metadata/00000-{}.metadata.json", Uuid::new_v4());
        let loc = format!("s3://warehouse/{file}");
        let path = ObjectPath::from(file);
        let table_ctx = IcebergCacheContext::from_session(&state, &url).expect("ctx");
        for i in 0..140 {
            let name = vec!["db".to_string(), format!("alias_{i}")];
            let alias = IcebergCacheContext::from_session(&state, &url)
                .expect("ctx")
                .with_catalog_table(Some(("glue", &name)));
            match alias.lookup_table_metadata(&loc, &path, None) {
                CacheLookup::Miss(guard) => {
                    assert_eq!(i, 0);
                    alias.store_table_metadata(guard, Arc::new(dummy_table_metadata(url.as_str())));
                }
                CacheLookup::Hit(_) => assert_ne!(i, 0),
            }
        }
        assert!(cache.table_keys.read().expect("index").overflowed);
        cache.invalidate_tables("glue", &[vec!["db".into(), "alias_0".into()]]);
        assert!(!cache.table_keys.read().expect("index").overflowed);
        assert!(matches!(
            table_ctx.lookup_table_metadata(&loc, &path, None),
            CacheLookup::Miss(_)
        ));
    }

    #[test]
    fn pruning_retains_table_location_while_scan_cached_manifests_remain_live() {
        let max_entries = 8u64;
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(max_entries)));
        let ctx = session_with_cache(Arc::clone(&cache));
        let state = ctx.state();

        let src_url = Url::parse("s3://warehouse/db/src/").expect("url");
        let src_name = vec!["glue".to_string(), "db".to_string(), "src".to_string()];
        let src_table_ctx = IcebergCacheContext::from_session(&state, &src_url)
            .expect("ctx")
            .with_catalog_table(Some(("glue", &src_name)));
        // Scan context has no catalog identity (matching IcebergScan / ManifestScanExec).
        let src_scan_ctx = IcebergCacheContext::from_session(&state, &src_url).expect("scan ctx");

        let src_meta_loc = "s3://warehouse/db/src/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let src_meta_path =
            crate::utils::url_to_object_path(&Url::parse(src_meta_loc).expect("meta url"))
                .expect("meta path");
        let src_ml_path = crate::utils::url_to_object_path(
            &Url::parse(
                "s3://warehouse/db/src/metadata/snap-1-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro",
            )
            .expect("ml url"),
        )
        .expect("ml path");
        let src_manifest_path = crate::utils::url_to_object_path(
            &Url::parse(
                "s3://warehouse/db/src/metadata/9441e604-b3c2-498a-a45a-6320e8ab9006-m0.avro",
            )
            .expect("manifest url"),
        )
        .expect("manifest path");

        let meta_guard =
            match src_table_ctx.lookup_table_metadata(src_meta_loc, &src_meta_path, None) {
                CacheLookup::Miss(g) => g,
                CacheLookup::Hit(_) => None,
            }
            .expect("meta miss");
        let meta_key = meta_guard.key.clone();
        src_table_ctx.store_table_metadata(
            Some(meta_guard),
            Arc::new(dummy_table_metadata("s3://warehouse/db/src")),
        );

        let ml_guard = match src_scan_ctx.lookup_manifest_list(&src_ml_path, 1) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("ml miss");
        src_scan_ctx.store_manifest_list(Some(ml_guard), Arc::new(ManifestList::new(vec![])));

        let manifest_guard = match src_scan_ctx.lookup_manifest(&src_manifest_path) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("manifest miss");
        src_scan_ctx.store_manifest(
            Some(manifest_guard),
            Arc::new(Manifest::new(
                ManifestMetadata::new(
                    Arc::new(Schema::builder().build().expect("schema")),
                    0,
                    PartitionSpec::unpartitioned_spec(),
                    FormatVersion::V2,
                    ManifestContentType::Data,
                ),
                vec![],
            )),
        );

        // Evict the table metadata entry directly while keeping the scan-cached manifests hot,
        // then insert enough entries on an unrelated table to trigger secondary-index pruning.
        cache.cache.invalidate(&meta_key);
        let noise_url = Url::parse("s3://warehouse/db/noise/").expect("noise url");
        let noise_name = vec!["glue".to_string(), "db".to_string(), "noise".to_string()];
        let noise_ctx = IcebergCacheContext::from_session(&state, &noise_url)
            .expect("noise ctx")
            .with_catalog_table(Some(("glue", &noise_name)));
        for i in 0..80 {
            let uuid = Uuid::new_v4();
            let loc = format!("s3://warehouse/db/noise/metadata/{i:05}-{uuid}.metadata.json");
            let path =
                crate::utils::url_to_object_path(&Url::parse(&loc).expect("loc")).expect("path");
            if let CacheLookup::Miss(guard) = noise_ctx.lookup_table_metadata(&loc, &path, None) {
                noise_ctx.store_table_metadata(
                    guard,
                    Arc::new(dummy_table_metadata("s3://warehouse/db/noise")),
                );
            }
            // Touch the scan-cached manifests and flush pending moka tasks so LRU retains them
            // across eviction of noise entries and secondary-index pruning.
            assert!(matches!(
                src_scan_ctx.lookup_manifest_list(&src_ml_path, 1),
                CacheLookup::Hit(_)
            ));
            assert!(matches!(
                src_scan_ctx.lookup_manifest(&src_manifest_path),
                CacheLookup::Hit(_)
            ));
            cache.cache.run_pending_tasks();
        }

        // Verify pruning evicted `src`'s dead metadata key while retaining its live location.
        {
            let index = cache.table_keys.read().expect("read table_keys");
            let entry = index
                .entries
                .get(&("glue".to_string(), src_name.clone()))
                .expect("src location mapping must survive pruning while manifests remain live");
            assert!(entry.keys.is_empty());
            assert!(!entry.locations.is_empty());
        }

        // Even though `src`'s indexed metadata key was evicted and pruned, `invalidate_tables`
        // (with empty locations, matching `file_listing_cache = none`) must still locate and
        // evict `src`'s live scan-cached manifests.
        cache.invalidate_tables("glue", &[vec!["glue".into(), "db".into(), "src".into()]]);
        assert!(matches!(
            src_scan_ctx.lookup_manifest_list(&src_ml_path, 1),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            src_scan_ctx.lookup_manifest(&src_manifest_path),
            CacheLookup::Miss(_)
        ));

        // Once all entries under a table location are evicted, subsequent pruning removes the
        // dead location mapping so secondary-index memory remains bounded.
        let dead_url = Url::parse("s3://warehouse/db/dead/").expect("dead url");
        let dead_name = vec!["glue".to_string(), "db".to_string(), "dead".to_string()];
        let dead_ctx = IcebergCacheContext::from_session(&state, &dead_url)
            .expect("dead ctx")
            .with_catalog_table(Some(("glue", &dead_name)));
        let dead_loc = "s3://warehouse/db/dead/metadata/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let dead_path = crate::utils::url_to_object_path(&Url::parse(dead_loc).expect("dead loc"))
            .expect("dead path");
        if let CacheLookup::Miss(guard) = dead_ctx.lookup_table_metadata(dead_loc, &dead_path, None)
        {
            dead_ctx.store_table_metadata(
                guard,
                Arc::new(dummy_table_metadata("s3://warehouse/db/dead")),
            );
        }
        for i in 80..160 {
            let uuid = Uuid::new_v4();
            let loc = format!("s3://warehouse/db/noise/metadata/{i:05}-{uuid}.metadata.json");
            let path =
                crate::utils::url_to_object_path(&Url::parse(&loc).expect("loc")).expect("path");
            if let CacheLookup::Miss(guard) = noise_ctx.lookup_table_metadata(&loc, &path, None) {
                noise_ctx.store_table_metadata(
                    guard,
                    Arc::new(dummy_table_metadata("s3://warehouse/db/noise")),
                );
            }
        }
        let index = cache.table_keys.read().expect("read table_keys");
        assert!(
            !index.entries.contains_key(&("glue".to_string(), dead_name)),
            "pruning should drop table locations once no live entries remain under them"
        );
    }

    #[test]
    fn invalidate_tables_evicts_manifests_under_off_root_write_metadata_path() {
        let cache = Arc::new(IcebergMetadataCache::new(Some(60), Some(64)));
        let ctx = session_with_cache(Arc::clone(&cache));
        let state = ctx.state();

        let table_root = Url::parse("s3://bucket/warehouse/db/src/").expect("table root");
        let off_root_meta_dir = "s3://bucket/shared-meta";
        let off_root_meta_loc =
            "s3://bucket/shared-meta/00001-9441e604-b3c2-498a-a45a-6320e8ab9006.metadata.json";
        let off_root_meta_path =
            crate::utils::url_to_object_path(&Url::parse(off_root_meta_loc).expect("meta url"))
                .expect("meta path");
        let off_root_ml_path = crate::utils::url_to_object_path(
            &Url::parse(
                "s3://bucket/shared-meta/snap-1-1-9441e604-b3c2-498a-a45a-6320e8ab9006.avro",
            )
            .expect("ml url"),
        )
        .expect("ml path");
        let off_root_manifest_path = crate::utils::url_to_object_path(
            &Url::parse("s3://bucket/shared-meta/9441e604-b3c2-498a-a45a-6320e8ab9006-m0.avro")
                .expect("manifest url"),
        )
        .expect("manifest path");
        let unrelated_manifest_path = crate::utils::url_to_object_path(
            &Url::parse(
                "s3://bucket/shared-meta-other/9441e604-b3c2-498a-a45a-6320e8ab9006-m0.avro",
            )
            .expect("other manifest url"),
        )
        .expect("other manifest path");

        let table_name = vec!["glue".to_string(), "db".to_string(), "src".to_string()];
        let table_ctx = IcebergCacheContext::from_session(&state, &table_root)
            .expect("ctx")
            .with_catalog_table(Some(("glue", &table_name)));
        // Scan context has no catalog identity (matching IcebergScan::plan_files).
        let scan_ctx = IcebergCacheContext::from_session(&state, &table_root).expect("scan ctx");

        let mut metadata = dummy_table_metadata("s3://bucket/warehouse/db/src");
        metadata.properties.insert(
            "write.metadata.path".to_string(),
            off_root_meta_dir.to_string(),
        );
        let guard =
            match table_ctx.lookup_table_metadata(off_root_meta_loc, &off_root_meta_path, None) {
                CacheLookup::Miss(g) => g,
                CacheLookup::Hit(_) => None,
            }
            .expect("meta miss");
        table_ctx.store_table_metadata(Some(guard), Arc::new(metadata));

        let ml_guard = match scan_ctx.lookup_manifest_list(&off_root_ml_path, 1) {
            CacheLookup::Miss(g) => g,
            CacheLookup::Hit(_) => None,
        }
        .expect("ml miss");
        scan_ctx.store_manifest_list(Some(ml_guard), Arc::new(ManifestList::new(vec![])));

        for manifest_path in [&off_root_manifest_path, &unrelated_manifest_path] {
            let m_guard = match scan_ctx.lookup_manifest(manifest_path) {
                CacheLookup::Miss(g) => g,
                CacheLookup::Hit(_) => None,
            }
            .expect("manifest miss");
            scan_ctx.store_manifest(
                Some(m_guard),
                Arc::new(Manifest::new(
                    ManifestMetadata::new(
                        Arc::new(Schema::builder().build().expect("schema")),
                        0,
                        PartitionSpec::unpartitioned_spec(),
                        FormatVersion::V2,
                        ManifestContentType::Data,
                    ),
                    vec![],
                )),
            );
        }

        // Rename with `file_listing_cache = none` invokes `invalidate_tables` without locations;
        // it must evict both the off-root metadata JSON and scan-cached manifests under
        // `s3://bucket/shared-meta`, while leaving `s3://bucket/shared-meta-other` intact.
        cache.invalidate_tables("glue", &[vec!["glue".into(), "db".into(), "src".into()]]);

        assert!(matches!(
            table_ctx.lookup_table_metadata(off_root_meta_loc, &off_root_meta_path, None),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            scan_ctx.lookup_manifest_list(&off_root_ml_path, 1),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            scan_ctx.lookup_manifest(&off_root_manifest_path),
            CacheLookup::Miss(_)
        ));
        assert!(matches!(
            scan_ctx.lookup_manifest(&unrelated_manifest_path),
            CacheLookup::Hit(_)
        ));
    }
}
