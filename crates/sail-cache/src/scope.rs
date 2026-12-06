// SPDX-License-Identifier: Apache-2.0

//! Scoping of file cache keys to the object store that holds the files.
//!
//! The file metadata, file statistics, and file listing caches are keyed by object paths, which
//! do not include the object store. Without a scope, the same path in different stores (for
//! example, two S3 buckets) would share cache entries.
//!
//! The scope also includes the session ID for `memory` URLs, since each session has its own
//! object store registry, which creates a new, empty in-memory store for such a URL. Without the
//! session ID, the same path in the in-memory stores of different sessions would share cache
//! entries, even though the caches themselves can be shared across sessions.
//!
//! When a session has active catalog-vended storage routes registered in [`VendedObjectStores`],
//! the scope also incorporates the active route's [`RouteCachePolicy`] (session store instance,
//! routing store, route sequence, and live credential epoch / subtree). That isolates cache
//! entries across sessions holding different credentials or permissions, prevents cross-endpoint
//! collisions when two tables share a bucket name on different endpoints, immediately invalidates
//! stale entries on credential rotation, expiry, or route replacement, and bypasses caches when a
//! route is uninitialized, expired, or invalidated, while leaving ambient (non-vended) sessions on
//! the shared URL scope with zero extra allocation.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use datafusion::catalog::Session;
use datafusion::common::{HashMap, Result, TableReference};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::execution::cache::{Cache, CacheEntryInfo};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SessionState, TaskContext};
use object_store::path::{Path, PathPart};
use sail_object_store::{RouteCachePolicy, VendedObjectStores};
use url::Url;

/// Prefix of synthetic [`TableReference`] markers attached by [`scoped_listing_url`]
/// when a listing prefix must bypass file listing and statistics caches.
pub const VENDED_BYPASS_TABLE_PREFIX: &str = "vended-bypass:";

static NEXT_BYPASS_TABLE_ID: AtomicU64 = AtomicU64::new(1);

/// Returns whether `table` is a synthetic cache-bypass marker produced by [`scoped_listing_url`].
pub fn is_vended_bypass_table_ref(table: Option<&TableReference>) -> bool {
    matches!(
        table,
        Some(TableReference::Bare { table }) if table.starts_with(VENDED_BYPASS_TABLE_PREFIX)
    )
}

fn next_bypass_table_ref() -> TableReference {
    let id = NEXT_BYPASS_TABLE_ID.fetch_add(1, Ordering::Relaxed);
    TableReference::bare(format!("{VENDED_BYPASS_TABLE_PREFIX}{id}"))
}

/// Cache isolation decision for a table-level cache (such as Delta table snapshots).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TableCacheScope {
    /// Served by the ambient default store without any active vended route.
    Ambient,
    /// Scoped to the active vended route (or subtree) token string.
    Scoped(String),
    /// Must bypass the cache (cold uninitialized route, expired or invalidated credential,
    /// or tripped `NotIssued` route).
    Bypass,
}

/// Session or task context used to compute cache isolation scopes.
pub trait CacheScopeContext {
    fn cache_session_id(&self) -> Cow<'_, str>;
    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>>;
}

impl CacheScopeContext for dyn Session + '_ {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.config().get_extension::<VendedObjectStores>()
    }
}

impl CacheScopeContext for SessionState {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Borrowed(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.config().get_extension::<VendedObjectStores>()
    }
}

impl CacheScopeContext for TaskContext {
    fn cache_session_id(&self) -> Cow<'_, str> {
        Cow::Owned(self.session_id())
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        self.session_config().get_extension::<VendedObjectStores>()
    }
}

impl<T: CacheScopeContext + ?Sized> CacheScopeContext for &T {
    fn cache_session_id(&self) -> Cow<'_, str> {
        (**self).cache_session_id()
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        (**self).vended_object_stores()
    }
}

impl<T: CacheScopeContext + ?Sized> CacheScopeContext for Arc<T> {
    fn cache_session_id(&self) -> Cow<'_, str> {
        (**self).cache_session_id()
    }

    fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
        (**self).vended_object_stores()
    }
}

/// Returns the base cache scope of the object store at `object_store_url` in `ctx`.
/// Only `memory` URLs include the session ID in the base scope.
fn base_cache_scope<'a, C: CacheScopeContext + ?Sized>(
    object_store_url: &'a ObjectStoreUrl,
    ctx: &C,
) -> Cow<'a, str> {
    let url = object_store_url.as_str();
    if url.starts_with("memory:") {
        Cow::Owned(format!("{url} session {}", ctx.cache_session_id()))
    } else {
        Cow::Borrowed(url)
    }
}

/// Returns a cache key for `path` in the object store at `object_store_url` in `ctx`,
/// isolated by any active vended read route covering `path`, or `None` when the cache
/// must be bypassed.
///
/// This scopes the file statistics cache (DataFusion's `FileStatisticsCache`) keys.
pub fn try_scoped_path<C: CacheScopeContext + ?Sized>(
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
    path: &Path,
) -> Option<Path> {
    let policy = ctx
        .vended_object_stores()
        .map_or(RouteCachePolicy::Ambient, |stores| {
            stores.read_route_cache_policy(object_store_url.as_ref(), path)
        });
    let scope = match policy {
        RouteCachePolicy::Ambient => base_cache_scope(object_store_url, ctx),
        RouteCachePolicy::Scoped(route) => {
            let base = base_cache_scope(object_store_url, ctx);
            Cow::Owned(format!("{base} {route}"))
        }
        RouteCachePolicy::Bypass => return None,
    };
    Some(prefixed(PathPart::from(scope.as_ref()), path))
}

/// Returns `path` with `scope` as its first part.
fn prefixed(scope: PathPart<'_>, path: &Path) -> Path {
    std::iter::once(scope).chain(path.parts()).collect()
}

/// Returns the table reference that scopes the file listing cache entries of `url` to its
/// object store and active vended routing subtree in `ctx`, or `None` when the listing cache
/// must be bypassed.
///
/// DataFusion keys its file listing cache by the table reference of the listing URL and the
/// listing prefix, so every listing of a prefix must use this reference for the same store.
/// This scopes the list files cache (DataFusion's `ListFilesCache`) keys.
pub fn try_listing_table_ref<C: CacheScopeContext + ?Sized>(
    url: &ListingTableUrl,
    ctx: &C,
) -> Option<TableReference> {
    let object_store_url = url.object_store();
    let policy = ctx
        .vended_object_stores()
        .map_or(RouteCachePolicy::Ambient, |stores| {
            stores.listing_route_cache_policy(object_store_url.as_ref(), url.prefix())
        });
    let scope = match policy {
        RouteCachePolicy::Ambient => base_cache_scope(&object_store_url, ctx),
        RouteCachePolicy::Scoped(route) => {
            let base = base_cache_scope(&object_store_url, ctx);
            Cow::Owned(format!("{base} {route}"))
        }
        RouteCachePolicy::Bypass => return None,
    };
    Some(TableReference::bare(scope.as_ref()))
}

/// Returns `url` with the table reference that scopes its file listing cache entries to its
/// object store and active vended routing subtree in `ctx`. When the route policy requires
/// bypassing caches, attaches a unique monotonic bypass [`TableReference`] that short-circuits
/// `MokaFileListingCache` and cannot collide in any `ListFilesCache` implementation.
///
/// DataFusion uses this reference when it lists files for a scan.
pub fn scoped_listing_url<C: CacheScopeContext + ?Sized>(
    url: &ListingTableUrl,
    ctx: &C,
) -> ListingTableUrl {
    let table_ref = try_listing_table_ref(url, ctx).unwrap_or_else(next_bypass_table_ref);
    url.clone().with_table_ref(table_ref)
}

/// Returns the active vended cache isolation decision for a table root URL in `ctx`.
pub fn vended_table_cache_scope<C: CacheScopeContext + ?Sized>(
    ctx: &C,
    table_url: &Url,
) -> TableCacheScope {
    let Some(vended) = ctx.vended_object_stores() else {
        return TableCacheScope::Ambient;
    };
    if vended.routes_version() == 0 {
        return TableCacheScope::Ambient;
    }
    let prefix = Path::from_url_path(table_url.path()).unwrap_or_default();
    match vended.listing_route_cache_policy(table_url, &prefix) {
        RouteCachePolicy::Ambient => TableCacheScope::Ambient,
        RouteCachePolicy::Scoped(scope) => TableCacheScope::Scoped(scope.to_string()),
        RouteCachePolicy::Bypass => TableCacheScope::Bypass,
    }
}

/// Returns a view of the shared file metadata cache whose keys are scoped to one object store
/// and the active vended read route per path in `ctx`.
/// This scopes the Parquet footer cache (DataFusion's `FileMetadataCache`).
///
/// Lookups, insertions, removals, and `list_entries` are scoped to the object store and active
/// vended route. The size, capacity, and TTL methods, `clear`, and `drop_table_entries` act on
/// the shared cache.
pub fn scoped_file_metadata_cache<C: CacheScopeContext + ?Sized>(
    cache: Arc<FileMetadataCache>,
    object_store_url: &ObjectStoreUrl,
    ctx: &C,
) -> Arc<FileMetadataCache> {
    let base_scope_raw = base_cache_scope(object_store_url, ctx).into_owned();
    let base_scope = PathPart::from(base_scope_raw.clone());
    Arc::new(ObjectStoreScopedFileMetadataCache {
        inner: cache,
        object_store_url: object_store_url.clone(),
        base_scope_raw,
        base_scope,
        vended: ctx.vended_object_stores(),
    })
}

struct ObjectStoreScopedFileMetadataCache {
    inner: Arc<FileMetadataCache>,
    object_store_url: ObjectStoreUrl,
    base_scope_raw: String,
    base_scope: PathPart<'static>,
    vended: Option<Arc<VendedObjectStores>>,
}

impl ObjectStoreScopedFileMetadataCache {
    fn scope_part_for(&self, key: &Path) -> Option<PathPart<'_>> {
        let policy = self.vended.as_ref().map_or(RouteCachePolicy::Ambient, |v| {
            v.read_route_cache_policy(self.object_store_url.as_ref(), key)
        });
        match policy {
            RouteCachePolicy::Ambient => Some(
                PathPart::parse(self.base_scope.as_ref())
                    .unwrap_or_else(|_| self.base_scope.clone()),
            ),
            RouteCachePolicy::Scoped(route) => {
                Some(PathPart::from(format!("{} {route}", self.base_scope_raw)))
            }
            RouteCachePolicy::Bypass => None,
        }
    }

    fn scoped_key_for(&self, key: &Path) -> Option<Path> {
        Some(prefixed(self.scope_part_for(key)?, key))
    }

    fn unscoped(&self, key: &Path) -> Option<Path> {
        let mut parts = key.parts();
        let first = parts.next()?;
        let base = self.base_scope.as_ref();
        let first_str = first.as_ref();
        if first_str != base
            && !first_str
                .strip_prefix(base)
                .is_some_and(|tail| tail.starts_with(' '))
        {
            return None;
        }
        let rest: Path = parts.collect();
        let expected = self.scope_part_for(&rest)?;
        (first == expected).then_some(rest)
    }
}

impl Cache<Path, CachedFileMetadataEntry> for ObjectStoreScopedFileMetadataCache {
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        let scoped = self.scoped_key_for(key)?;
        self.inner.get(&scoped)
    }

    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        let scoped = self.scoped_key_for(key)?;
        self.inner.put(&scoped, value)
    }

    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        let scoped = self.scoped_key_for(key)?;
        self.inner.remove(&scoped)
    }

    fn contains_key(&self, key: &Path) -> bool {
        self.scoped_key_for(key)
            .is_some_and(|scoped| self.inner.contains_key(&scoped))
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn clear(&self) {
        self.inner.clear()
    }

    fn name(&self) -> String {
        format!(
            "{} scoped to {}",
            self.inner.name(),
            self.base_scope.as_ref()
        )
    }

    fn cache_limit(&self) -> usize {
        self.inner.cache_limit()
    }

    fn update_cache_limit(&self, limit: usize) {
        self.inner.update_cache_limit(limit)
    }

    fn cache_ttl(&self) -> Option<Duration> {
        self.inner.cache_ttl()
    }

    fn update_cache_ttl(&self, ttl: Option<Duration>) {
        self.inner.update_cache_ttl(ttl)
    }

    fn drop_table_entries(&self, table_ref: &TableReference) -> Result<()> {
        self.inner.drop_table_entries(table_ref)
    }

    fn list_entries(&self) -> HashMap<Path, CacheEntryInfo<CachedFileMetadataEntry>> {
        self.inner
            .list_entries()
            .into_iter()
            .filter_map(|(key, value)| Some((self.unscoped(&key)?, value)))
            .collect()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::any::Any;

    use datafusion::execution::cache::cache_manager::{
        CacheManager, CacheManagerConfig, FileMetadata,
    };
    use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
    use object_store::memory::InMemory;
    use object_store::{ObjectMeta, ObjectStore};
    use sail_common_datafusion::catalog::{
        S3Endpoint, StorageAccess, StorageCredential, TableStorageCredentials,
    };
    use sail_object_store::{StorageCredentialFetch, VendedStoreFactory};

    use super::*;

    struct TestScope<'a> {
        session_id: &'a str,
        vended: Option<Arc<VendedObjectStores>>,
    }

    impl<'a> TestScope<'a> {
        fn new(session_id: &'a str) -> Self {
            Self {
                session_id,
                vended: None,
            }
        }

        fn with_vended(session_id: &'a str, vended: Arc<VendedObjectStores>) -> Self {
            Self {
                session_id,
                vended: Some(vended),
            }
        }
    }

    impl CacheScopeContext for TestScope<'_> {
        fn cache_session_id(&self) -> Cow<'_, str> {
            Cow::Borrowed(self.session_id)
        }

        fn vended_object_stores(&self) -> Option<Arc<VendedObjectStores>> {
            self.vended.clone()
        }
    }

    struct TestFileMetadata;

    impl FileMetadata for TestFileMetadata {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn memory_size(&self) -> usize {
            1
        }

        fn extra_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    fn test_metadata_entry(path: &Path) -> CachedFileMetadataEntry {
        CachedFileMetadataEntry::new(
            ObjectMeta {
                location: path.clone(),
                last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                size: 100,
                e_tag: None,
                version: None,
            },
            Arc::new(TestFileMetadata),
        )
    }

    fn vended_stores_with_route(
        bucket_url: &Url,
        route_url: &Url,
        owner: &str,
        endpoint_url: &str,
    ) -> (Arc<VendedObjectStores>, DefaultObjectStoreRegistry) {
        let registry = DefaultObjectStoreRegistry::new();
        registry.register_store(bucket_url, Arc::new(InMemory::new()));
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let stores = Arc::new(VendedObjectStores::with_factory(factory));
        let creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: endpoint_url.to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let initial = creds.clone();
        let fetch: StorageCredentialFetch = Arc::new(move |_| {
            let creds = creds.clone();
            Box::pin(async move { Ok(creds) })
        });
        stores
            .install(&registry, route_url, owner, initial, fetch)
            .unwrap();
        (stores, registry)
    }

    #[test]
    fn scoped_paths_differ_only_by_object_store() -> Result<()> {
        let bucket_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let bucket_b = ObjectStoreUrl::parse("s3://bucket-b")?;
        let path = Path::from("warehouse/table/data.parquet");
        let other = Path::from("warehouse/table/other.parquet");
        let s = TestScope::new("s");
        assert_eq!(
            try_scoped_path(&bucket_a, &s, &path),
            try_scoped_path(&bucket_a, &s, &path)
        );
        assert_ne!(
            try_scoped_path(&bucket_a, &s, &path),
            try_scoped_path(&bucket_b, &s, &path)
        );
        assert_ne!(
            try_scoped_path(&bucket_a, &s, &path),
            try_scoped_path(&bucket_a, &s, &other)
        );
        assert_ne!(try_scoped_path(&bucket_a, &s, &path).unwrap(), path);
        Ok(())
    }

    #[test]
    fn listing_table_ref_matches_scoped_listing_url_and_differs_by_object_store() -> Result<()> {
        let bucket_a = ListingTableUrl::parse("s3://bucket-a/data/")?;
        let bucket_b = ListingTableUrl::parse("s3://bucket-b/data/")?;
        let s = TestScope::new("s");
        assert_eq!(
            scoped_listing_url(&bucket_a, &s).get_table_ref(),
            &try_listing_table_ref(&bucket_a, &s)
        );
        assert_ne!(
            try_listing_table_ref(&bucket_a, &s),
            try_listing_table_ref(&bucket_b, &s)
        );
        Ok(())
    }

    #[test]
    fn only_memory_scopes_differ_by_session_without_vended_routes() -> Result<()> {
        let path = Path::from("warehouse/table/data.parquet");
        let memory = ObjectStoreUrl::parse("memory://")?;
        let a = TestScope::new("a");
        let b = TestScope::new("b");
        assert_eq!(
            try_scoped_path(&memory, &a, &path),
            try_scoped_path(&memory, &a, &path)
        );
        assert_ne!(
            try_scoped_path(&memory, &a, &path),
            try_scoped_path(&memory, &b, &path)
        );
        let memory = ListingTableUrl::parse("memory:///data/")?;
        assert_ne!(
            try_listing_table_ref(&memory, &a),
            try_listing_table_ref(&memory, &b)
        );
        for url in ["s3://bucket", "file:///"] {
            let object_store_url = ObjectStoreUrl::parse(url)?;
            assert_eq!(
                try_scoped_path(&object_store_url, &a, &path),
                try_scoped_path(&object_store_url, &b, &path)
            );
            let listing_url = ListingTableUrl::parse(format!("{url}/data/"))?;
            assert_eq!(
                try_listing_table_ref(&listing_url, &a),
                try_listing_table_ref(&listing_url, &b)
            );
        }
        Ok(())
    }

    #[test]
    fn scoped_views_of_one_file_metadata_cache_keep_object_stores_apart() -> Result<()> {
        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let s = TestScope::new("s");
        let bucket_a = scoped_file_metadata_cache(
            Arc::clone(&shared),
            &ObjectStoreUrl::parse("s3://bucket-a")?,
            &s,
        );
        let bucket_b = scoped_file_metadata_cache(
            Arc::clone(&shared),
            &ObjectStoreUrl::parse("s3://bucket-b")?,
            &s,
        );
        let path = Path::from("warehouse/table/data.parquet");
        bucket_a.put(&path, test_metadata_entry(&path));
        assert!(bucket_a.contains_key(&path));
        assert!(bucket_a.get(&path).is_some());
        assert!(!bucket_b.contains_key(&path));
        assert!(bucket_b.get(&path).is_none());
        assert!(!shared.contains_key(&path));
        assert_eq!(
            bucket_a.list_entries().into_keys().collect::<Vec<_>>(),
            vec![path]
        );
        assert!(bucket_b.list_entries().is_empty());
        Ok(())
    }

    #[test]
    fn vended_routes_isolate_caches_across_sessions_replaces_and_subtrees() -> Result<()> {
        let bucket_url = Url::parse("s3://shared-bucket").unwrap();
        let object_store_url = ObjectStoreUrl::parse("s3://shared-bucket")?;
        let table_url = Url::parse("s3://shared-bucket/warehouse/table").unwrap();
        let table_listing_url = ListingTableUrl::parse("s3://shared-bucket/warehouse/table/")?;
        let parent_listing_url = ListingTableUrl::parse("s3://shared-bucket/warehouse/")?;
        let file_path = Path::from("warehouse/table/part-0.parquet");
        let sibling_path = Path::from("warehouse/other/part-0.parquet");

        let (vended_a, registry_a) = vended_stores_with_route(
            &bucket_url,
            &table_url,
            "cat.db.tbl",
            "http://127.0.0.1:9001",
        );
        let (vended_b, _registry_b) = vended_stores_with_route(
            &bucket_url,
            &table_url,
            "cat.db.tbl",
            "http://127.0.0.1:9002",
        );

        let ambient = TestScope::new("ambient");
        let scope_a = TestScope::with_vended("sess-a", Arc::clone(&vended_a));
        let scope_b = TestScope::with_vended("sess-b", Arc::clone(&vended_b));

        // Vended sessions isolate from each other and from ambient for the routed path.
        assert_ne!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            try_scoped_path(&object_store_url, &ambient, &file_path)
        );
        assert_ne!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            try_scoped_path(&object_store_url, &scope_b, &file_path)
        );
        // Unrouted sibling path still shares ambient scope.
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &sibling_path),
            try_scoped_path(&object_store_url, &ambient, &sibling_path)
        );

        // Listing scope isolates both table prefix and parent subtree containing descendant route.
        assert_ne!(
            try_listing_table_ref(&table_listing_url, &scope_a),
            try_listing_table_ref(&table_listing_url, &ambient)
        );
        assert_ne!(
            try_listing_table_ref(&table_listing_url, &scope_a),
            try_listing_table_ref(&table_listing_url, &scope_b)
        );
        assert_ne!(
            try_listing_table_ref(&parent_listing_url, &scope_a),
            try_listing_table_ref(&parent_listing_url, &ambient)
        );
        assert_ne!(
            vended_table_cache_scope(&scope_a, &table_url),
            vended_table_cache_scope(&scope_b, &table_url)
        );
        assert_eq!(
            vended_table_cache_scope(&ambient, &table_url),
            TableCacheScope::Ambient
        );

        // Shared FileMetadataCache isolates entries across sessions and across route replacement.
        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let meta_ambient =
            scoped_file_metadata_cache(Arc::clone(&shared), &object_store_url, &ambient);
        let meta_a = scoped_file_metadata_cache(Arc::clone(&shared), &object_store_url, &scope_a);
        let meta_b = scoped_file_metadata_cache(Arc::clone(&shared), &object_store_url, &scope_b);

        meta_a.put(&file_path, test_metadata_entry(&file_path));
        meta_ambient.put(&sibling_path, test_metadata_entry(&sibling_path));
        assert!(meta_a.contains_key(&file_path));
        assert!(!meta_b.contains_key(&file_path));
        assert!(!meta_ambient.contains_key(&file_path));
        assert!(meta_ambient.contains_key(&sibling_path));
        assert!(meta_a.contains_key(&sibling_path));
        // Scoped cache keys must single-encode `base_scope` without `%252F` double-encoding.
        for raw_key in shared.list_entries().into_keys() {
            assert!(
                !raw_key.as_ref().contains("%252F"),
                "unexpected double-encoded scope key: {raw_key}"
            );
        }
        let mut a_keys = meta_a.list_entries().into_keys().collect::<Vec<_>>();
        a_keys.sort();
        assert_eq!(a_keys, vec![sibling_path.clone(), file_path.clone()]);
        assert_eq!(
            meta_ambient.list_entries().into_keys().collect::<Vec<_>>(),
            vec![sibling_path.clone()]
        );
        assert_eq!(
            meta_b.list_entries().into_keys().collect::<Vec<_>>(),
            vec![sibling_path.clone()]
        );

        // Same-endpoint reload with IDENTICAL unexpired credential preserves epoch and cache hits.
        let before_same_scope = vended_table_cache_scope(&scope_a, &table_url);
        let same_creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "key".to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "http://127.0.0.1:9001".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let same_fetch: StorageCredentialFetch = Arc::new({
            let same_creds = same_creds.clone();
            move |_| {
                let same_creds = same_creds.clone();
                Box::pin(async move { Ok(same_creds) })
            }
        });
        vended_a
            .install_all(
                &registry_a,
                "cat.db.tbl",
                vec![(table_url.clone(), same_creds, same_fetch)],
            )
            .unwrap();
        assert!(meta_a.contains_key(&file_path));
        assert_eq!(
            vended_table_cache_scope(&scope_a, &table_url),
            before_same_scope
        );

        // Same-endpoint rotation to DIFFERENT credential via `install_all` reuse bumps
        // `credential_epoch` and immediately invalidates FileMetadataCache, statistics, listing,
        // and Delta table scopes even without changing the endpoint or `read_seq`.
        let rotated_creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "rotated-key".to_string(),
                secret_access_key: "rotated-secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "http://127.0.0.1:9001".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let rotated_fetch: StorageCredentialFetch = Arc::new({
            let rotated_creds = rotated_creds.clone();
            move |_| {
                let rotated_creds = rotated_creds.clone();
                Box::pin(async move { Ok(rotated_creds) })
            }
        });
        vended_a
            .install_all(
                &registry_a,
                "cat.db.tbl",
                vec![(table_url.clone(), rotated_creds, rotated_fetch)],
            )
            .unwrap();
        assert!(!meta_a.contains_key(&file_path));
        assert_ne!(
            vended_table_cache_scope(&scope_a, &table_url),
            before_same_scope
        );

        // Replacing the route on session A (e.g. different endpoint) changes its read_seq and
        // immediately stops seeing the prior endpoint's cached footer and table scope.
        let before_scope = vended_table_cache_scope(&scope_a, &table_url);
        let new_creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "key2".to_string(),
                secret_access_key: "secret2".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "http://127.0.0.1:9003".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            expires_at_ms: None,
            access: StorageAccess::Read,
        };
        let fetch: StorageCredentialFetch = Arc::new({
            let new_creds = new_creds.clone();
            move |_| {
                let new_creds = new_creds.clone();
                Box::pin(async move { Ok(new_creds) })
            }
        });
        vended_a
            .install(&registry_a, &table_url, "cat.db.tbl", new_creds, fetch)
            .unwrap();
        assert!(!meta_a.contains_key(&file_path));
        let live_scope = vended_table_cache_scope(&scope_a, &table_url);
        assert!(matches!(live_scope, TableCacheScope::Scoped(_)));
        assert_ne!(live_scope, before_scope);
        let live_scoped_path = try_scoped_path(&object_store_url, &scope_a, &file_path);
        assert!(live_scoped_path.is_some());
        let live_table_listing_ref = try_listing_table_ref(&table_listing_url, &scope_a);
        assert!(live_table_listing_ref.is_some());
        let live_parent_listing_ref = try_listing_table_ref(&parent_listing_url, &scope_a);
        assert!(live_parent_listing_ref.is_some());

        // Installing an already-expired credential on top of an active live route on the same
        // endpoint preserves the live route instead of downgrading it to Bypass.
        let expired_creds = TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: "expired-key".to_string(),
                secret_access_key: "expired-secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "http://127.0.0.1:9003".to_string(),
                    region: Some("us-east-1".to_string()),
                    path_style_access: Some(true),
                }),
            },
            expires_at_ms: Some(1),
            access: StorageAccess::Read,
        };
        let expired_fetch: StorageCredentialFetch = Arc::new({
            let expired_creds = expired_creds.clone();
            move |_| {
                let expired_creds = expired_creds.clone();
                Box::pin(async move { Ok(expired_creds) })
            }
        });
        vended_a
            .install_all(
                &registry_a,
                "cat.db.tbl",
                vec![(
                    table_url.clone(),
                    expired_creds.clone(),
                    Arc::clone(&expired_fetch),
                )],
            )
            .unwrap();
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            live_scoped_path
        );
        assert_eq!(
            try_listing_table_ref(&table_listing_url, &scope_a),
            live_table_listing_ref
        );
        assert_eq!(
            try_listing_table_ref(&parent_listing_url, &scope_a),
            live_parent_listing_ref
        );
        assert_eq!(vended_table_cache_scope(&scope_a, &table_url), live_scope);

        // Cold-installing an expired credential puts all cache helpers into Bypass without
        // polluting FileMetadataCache.
        vended_a.remove("cat.db.tbl");
        vended_a
            .install_all(
                &registry_a,
                "cat.db.tbl",
                vec![(table_url.clone(), expired_creds, expired_fetch)],
            )
            .unwrap();
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            None
        );
        assert_eq!(try_listing_table_ref(&table_listing_url, &scope_a), None);
        assert_eq!(try_listing_table_ref(&parent_listing_url, &scope_a), None);
        assert_eq!(
            vended_table_cache_scope(&scope_a, &table_url),
            TableCacheScope::Bypass
        );
        let bypass_url_1 = scoped_listing_url(&table_listing_url, &scope_a);
        let bypass_url_2 = scoped_listing_url(&table_listing_url, &scope_a);
        assert!(is_vended_bypass_table_ref(
            bypass_url_1.get_table_ref().as_ref()
        ));
        assert!(is_vended_bypass_table_ref(
            bypass_url_2.get_table_ref().as_ref()
        ));
        assert_ne!(bypass_url_1.get_table_ref(), bypass_url_2.get_table_ref());

        let entries_before = shared.len();
        assert!(
            meta_a
                .put(&file_path, test_metadata_entry(&file_path))
                .is_none()
        );
        assert_eq!(shared.len(), entries_before);
        assert!(meta_a.get(&file_path).is_none());
        assert!(!meta_a.contains_key(&file_path));
        assert!(meta_a.remove(&file_path).is_none());
        assert_eq!(
            meta_a.list_entries().into_keys().collect::<Vec<_>>(),
            vec![sibling_path.clone()]
        );

        // Removing the route reverts session A to ambient scope.
        vended_a.remove("cat.db.tbl");
        assert_eq!(
            vended_table_cache_scope(&scope_a, &table_url),
            TableCacheScope::Ambient
        );
        assert_eq!(
            try_scoped_path(&object_store_url, &scope_a, &file_path),
            try_scoped_path(&object_store_url, &ambient, &file_path)
        );
        Ok(())
    }
}
