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
use std::sync::Arc;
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

#[derive(Clone)]
enum IcebergMetadataCacheEntry {
    TableMetadata(Arc<TableMetadata>),
    ManifestList(Arc<ManifestList>),
    Manifest(Arc<Manifest>),
}

/// Bounded LRU cache for parsed Iceberg table metadata, manifest lists, and manifests.
#[derive(Debug)]
pub struct IcebergMetadataCache {
    cache: Cache<IcebergMetadataCacheKey, IcebergMetadataCacheEntry>,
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
        }
    }

    fn get(&self, key: &IcebergMetadataCacheKey) -> Option<IcebergMetadataCacheEntry> {
        self.cache.get(key)
    }

    fn insert(&self, key: IcebergMetadataCacheKey, value: IcebergMetadataCacheEntry) {
        self.cache.insert(key, value);
    }
}

/// Session- or task-scoped handle to [`IcebergMetadataCache`] bound to a specific object store.
#[derive(Clone)]
pub(crate) struct IcebergCacheContext {
    cache: Arc<IcebergMetadataCache>,
    object_store_url: ObjectStoreUrl,
    cache_session_id: String,
    vended_object_stores: Option<Arc<VendedObjectStores>>,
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
        }))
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
            log::trace!("Iceberg table metadata cache hit: {}", metadata_location);
            return CacheLookup::Hit(metadata);
        }

        CacheLookup::Miss(Some(CacheInsertGuard {
            key,
            object_path: object_path.clone(),
            pre_version,
            pre_policy,
        }))
    }

    pub(crate) fn store_table_metadata(
        &self,
        guard: Option<CacheInsertGuard>,
        metadata: Arc<TableMetadata>,
    ) {
        self.store_entry(guard, IcebergMetadataCacheEntry::TableMetadata(metadata));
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
            pre_version,
            pre_policy,
        }))
    }

    pub(crate) fn store_manifest_list(
        &self,
        guard: Option<CacheInsertGuard>,
        list: Arc<ManifestList>,
    ) {
        self.store_entry(guard, IcebergMetadataCacheEntry::ManifestList(list));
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
            log::trace!("Iceberg manifest cache hit: path={}", object_path);
            return CacheLookup::Hit(manifest);
        }

        CacheLookup::Miss(Some(CacheInsertGuard {
            key,
            object_path: object_path.clone(),
            pre_version,
            pre_policy,
        }))
    }

    pub(crate) fn store_manifest(&self, guard: Option<CacheInsertGuard>, manifest: Arc<Manifest>) {
        self.store_entry(guard, IcebergMetadataCacheEntry::Manifest(manifest));
    }

    fn store_entry(&self, guard: Option<CacheInsertGuard>, entry: IcebergMetadataCacheEntry) {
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
            self.cache.insert(guard.key, entry);
        }
    }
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
}
