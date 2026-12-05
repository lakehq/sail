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
//! entries, even though the caches themselves can be shared across sessions. Other stores refer
//! to the same data in every session, so their cache entries are shared too. Any store registered
//! per session (none are today) would also need to be scoped by session.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::TaskContext;
use datafusion::execution::cache::cache_manager::{
    CachedFileMetadataEntry, FileMetadataCache, ListFilesCache,
};
use datafusion::execution::cache::{Cache, CacheEntryInfo};
use datafusion::execution::object_store::ObjectStoreUrl;
use object_store::path::{Path, PathPart};

use crate::file_listing_cache::MokaFileListingCache;

/// Returns the cache scope of the object store at `object_store_url` in the session with
/// `session_id`. Only `memory` URLs include the session ID.
fn cache_scope<'a>(object_store_url: &'a ObjectStoreUrl, session_id: &str) -> Cow<'a, str> {
    let url = object_store_url.as_str();
    if url.starts_with("memory:") {
        Cow::Owned(format!("{url} session {session_id}"))
    } else {
        Cow::Borrowed(url)
    }
}

/// Returns a cache key for `path` in the object store at `object_store_url` in the session with
/// `session_id`.
///
/// This scopes the file statistics cache (DataFusion's `FileStatisticsCache`) keys.
pub fn scoped_path(object_store_url: &ObjectStoreUrl, session_id: &str, path: &Path) -> Path {
    prefixed(
        PathPart::from(cache_scope(object_store_url, session_id).as_ref()),
        path,
    )
}

/// Returns `path` with `scope` as its first part.
fn prefixed(scope: PathPart<'_>, path: &Path) -> Path {
    std::iter::once(scope).chain(path.parts()).collect()
}

/// Returns the table reference that scopes file listing cache entries on `object_store_url`
/// in the session with `session_id`.
pub(crate) fn listing_cache_scope(
    object_store_url: &ObjectStoreUrl,
    session_id: &str,
) -> TableReference {
    TableReference::bare(cache_scope(object_store_url, session_id).as_ref())
}

/// Returns the table reference that scopes the file listing cache entries of `url` to its
/// object store in the session with `session_id`.
///
/// DataFusion keys its file listing cache by the table reference of the listing URL and the
/// listing prefix, so every listing of a prefix must use this reference for the same store.
/// This scopes the list files cache (DataFusion's `ListFilesCache`) keys.
pub fn listing_table_ref(url: &ListingTableUrl, session_id: &str) -> TableReference {
    listing_cache_scope(&url.object_store(), session_id)
}

/// Returns `url` with the table reference that scopes its file listing cache entries to its
/// object store in the session with `session_id`. DataFusion uses this reference when it lists
/// files for a scan.
/// This scopes the list files cache (DataFusion's `ListFilesCache`) keys.
pub fn scoped_listing_url(url: &ListingTableUrl, session_id: &str) -> ListingTableUrl {
    url.clone()
        .with_table_ref(listing_table_ref(url, session_id))
}

/// Evicts cached file listings on `object_store_url` (within `session_id` for `memory`
/// stores, or shared across sessions otherwise), as well as unscoped entries (`table: None`),
/// whose path is an ancestor of, equal to, or a descendant of `prefix`.
pub fn invalidate_listing_cache_prefix(
    cache: &ListFilesCache,
    object_store_url: &ObjectStoreUrl,
    session_id: &str,
    prefix: &Path,
) {
    let scope = listing_cache_scope(object_store_url, session_id);
    for key in cache.list_entries().into_keys() {
        let same_scope = key.table.is_none() || key.table.as_ref() == Some(&scope);
        if same_scope && (key.path.prefix_matches(prefix) || prefix.prefix_matches(&key.path)) {
            cache.remove(&key);
        }
    }
}

#[derive(Clone)]
enum ListingCacheTarget {
    Indexed(Arc<MokaFileListingCache>),
    Generic(Arc<ListFilesCache>),
}

/// Captured file listing cache invalidation handle scoped to one object store and session.
///
/// Uses the prefix-indexed [`MokaFileListingCache`] fast path when attached to the session
/// config and matching the runtime cache, falling back to [`invalidate_listing_cache_prefix`]
/// on the generic [`ListFilesCache`] trait otherwise.
#[derive(Clone)]
pub struct ListingCacheInvalidation {
    target: ListingCacheTarget,
    object_store_url: ObjectStoreUrl,
    session_id: String,
}

impl ListingCacheInvalidation {
    /// Captures the listing cache invalidation target from `context`, or returns `None` when
    /// no file listing cache is configured on the runtime.
    pub fn from_task_context(
        context: &TaskContext,
        object_store_url: ObjectStoreUrl,
    ) -> Option<Self> {
        let runtime_cache = context.runtime_env().cache_manager.get_list_files_cache()?;
        let target = match context
            .session_config()
            .get_extension::<MokaFileListingCache>()
            .filter(|indexed| std::ptr::addr_eq(Arc::as_ptr(indexed), Arc::as_ptr(&runtime_cache)))
        {
            Some(indexed) => ListingCacheTarget::Indexed(indexed),
            None => ListingCacheTarget::Generic(runtime_cache),
        };
        Some(Self {
            target,
            object_store_url,
            session_id: context.session_id(),
        })
    }

    /// Returns `true` when invalidation uses the indexed [`MokaFileListingCache`] fast path.
    pub fn is_indexed(&self) -> bool {
        matches!(self.target, ListingCacheTarget::Indexed(_))
    }

    /// Evicts cached file listings overlapping `prefix` within this handle's scope.
    pub fn invalidate(&self, prefix: &Path) {
        match &self.target {
            ListingCacheTarget::Indexed(cache) => {
                cache.invalidate_prefix(&self.object_store_url, &self.session_id, prefix);
            }
            ListingCacheTarget::Generic(cache) => {
                invalidate_listing_cache_prefix(
                    cache.as_ref(),
                    &self.object_store_url,
                    &self.session_id,
                    prefix,
                );
            }
        }
    }
}

impl fmt::Debug for ListingCacheInvalidation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListingCacheInvalidation")
            .field("object_store_url", &self.object_store_url)
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}

/// Returns a view of the shared file metadata cache whose keys are scoped to one object store
/// in the session with `session_id`.
/// This scopes the Parquet footer cache (DataFusion's `FileMetadataCache`).
///
/// Lookups, insertions, removals, and `list_entries` are scoped to the object store. The size,
/// capacity, and TTL methods, `clear`, and `drop_table_entries` act on the shared cache.
pub fn scoped_file_metadata_cache(
    cache: Arc<FileMetadataCache>,
    object_store_url: &ObjectStoreUrl,
    session_id: &str,
) -> Arc<FileMetadataCache> {
    Arc::new(ObjectStoreScopedFileMetadataCache {
        inner: cache,
        scope: PathPart::from(cache_scope(object_store_url, session_id).into_owned()),
    })
}

struct ObjectStoreScopedFileMetadataCache {
    inner: Arc<FileMetadataCache>,
    scope: PathPart<'static>,
}

impl ObjectStoreScopedFileMetadataCache {
    fn scoped(&self, key: &Path) -> Path {
        prefixed(self.scope.clone(), key)
    }

    fn unscoped(&self, key: &Path) -> Option<Path> {
        let mut parts = key.parts();
        let first = parts.next()?;
        (first == self.scope).then(|| parts.collect())
    }
}

impl Cache<Path, CachedFileMetadataEntry> for ObjectStoreScopedFileMetadataCache {
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.get(&self.scoped(key))
    }

    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        self.inner.put(&self.scoped(key), value)
    }

    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.remove(&self.scoped(key))
    }

    fn contains_key(&self, key: &Path) -> bool {
        self.inner.contains_key(&self.scoped(key))
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn clear(&self) {
        self.inner.clear()
    }

    fn name(&self) -> String {
        format!("{} scoped to {}", self.inner.name(), self.scope.as_ref())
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
mod tests {
    use std::any::Any;

    use datafusion::execution::cache::TableScopedPath;
    use datafusion::execution::cache::cache_manager::{
        CacheManager, CacheManagerConfig, CachedFileList, FileMetadata,
    };
    use object_store::ObjectMeta;

    use super::*;
    use crate::file_listing_cache::MokaFileListingCache;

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

    #[test]
    fn scoped_paths_differ_only_by_object_store() -> Result<()> {
        let bucket_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let bucket_b = ObjectStoreUrl::parse("s3://bucket-b")?;
        let path = Path::from("warehouse/table/data.parquet");
        let other = Path::from("warehouse/table/other.parquet");
        assert_eq!(
            scoped_path(&bucket_a, "s", &path),
            scoped_path(&bucket_a, "s", &path)
        );
        assert_ne!(
            scoped_path(&bucket_a, "s", &path),
            scoped_path(&bucket_b, "s", &path)
        );
        assert_ne!(
            scoped_path(&bucket_a, "s", &path),
            scoped_path(&bucket_a, "s", &other)
        );
        assert_ne!(scoped_path(&bucket_a, "s", &path), path);
        Ok(())
    }

    #[test]
    fn listing_table_ref_matches_scoped_listing_url_and_differs_by_object_store() -> Result<()> {
        let bucket_a = ListingTableUrl::parse("s3://bucket-a/data/")?;
        let bucket_b = ListingTableUrl::parse("s3://bucket-b/data/")?;
        assert_eq!(
            scoped_listing_url(&bucket_a, "s").get_table_ref(),
            &Some(listing_table_ref(&bucket_a, "s"))
        );
        assert_ne!(
            listing_table_ref(&bucket_a, "s"),
            listing_table_ref(&bucket_b, "s")
        );
        Ok(())
    }

    #[test]
    fn only_memory_scopes_differ_by_session() -> Result<()> {
        let path = Path::from("warehouse/table/data.parquet");
        let memory = ObjectStoreUrl::parse("memory://")?;
        assert_eq!(
            scoped_path(&memory, "a", &path),
            scoped_path(&memory, "a", &path)
        );
        assert_ne!(
            scoped_path(&memory, "a", &path),
            scoped_path(&memory, "b", &path)
        );
        let memory = ListingTableUrl::parse("memory:///data/")?;
        assert_ne!(
            listing_table_ref(&memory, "a"),
            listing_table_ref(&memory, "b")
        );
        for url in ["s3://bucket", "file:///"] {
            let object_store_url = ObjectStoreUrl::parse(url)?;
            assert_eq!(
                scoped_path(&object_store_url, "a", &path),
                scoped_path(&object_store_url, "b", &path)
            );
            let listing_url = ListingTableUrl::parse(format!("{url}/data/"))?;
            assert_eq!(
                listing_table_ref(&listing_url, "a"),
                listing_table_ref(&listing_url, "b")
            );
        }
        Ok(())
    }

    #[test]
    fn scoped_views_of_one_file_metadata_cache_keep_object_stores_apart() -> Result<()> {
        let shared =
            CacheManager::try_new(&CacheManagerConfig::default())?.get_file_metadata_cache();
        let bucket_a = scoped_file_metadata_cache(
            Arc::clone(&shared),
            &ObjectStoreUrl::parse("s3://bucket-a")?,
            "s",
        );
        let bucket_b = scoped_file_metadata_cache(
            Arc::clone(&shared),
            &ObjectStoreUrl::parse("s3://bucket-b")?,
            "s",
        );
        let path = Path::from("warehouse/table/data.parquet");
        let entry = CachedFileMetadataEntry::new(
            ObjectMeta {
                location: path.clone(),
                last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                size: 100,
                e_tag: None,
                version: None,
            },
            Arc::new(TestFileMetadata),
        );
        bucket_a.put(&path, entry);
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
    fn invalidate_listing_cache_prefix_evicts_overlapping_prefixes_in_scope() -> Result<()> {
        let cache = MokaFileListingCache::new(None, None);
        let put = |url: &str, session: &str, path: &Path| -> Result<TableScopedPath> {
            let listing = ListingTableUrl::parse(format!("{url}/"))?;
            let key = TableScopedPath {
                table: Some(listing_table_ref(&listing, session)),
                path: path.clone(),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            Ok(key)
        };
        let put_unscoped = |path: &Path| -> TableScopedPath {
            let key = TableScopedPath {
                table: None,
                path: path.clone(),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            key
        };

        let s3_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let memory = ObjectStoreUrl::parse("memory://")?;

        let root_s3 = put("s3://bucket-a", "s1", &Path::default())?;
        let parent = put("s3://bucket-a", "s1", &Path::from("warehouse/table"))?;
        let exact = put("s3://bucket-a", "s1", &Path::from("warehouse/table/p=2"))?;
        let child = put("s3://bucket-a", "s1", &Path::from("warehouse/table/p=1"))?;
        let sibling = put("s3://bucket-a", "s1", &Path::from("warehouse/table_other"))?;
        let other_bucket = put("s3://bucket-b", "s1", &Path::from("warehouse/table"))?;
        let unscoped_s3 = put_unscoped(&Path::from("warehouse/table/p=2"));
        let unscoped_sibling = put_unscoped(&Path::from("warehouse/table_other"));

        // Writing a child partition evicts cached root, parent, and unscoped overlapping entries,
        // leaving siblings and other buckets untouched.
        invalidate_listing_cache_prefix(
            &cache,
            &s3_a,
            "s2",
            &Path::from("warehouse/table/p=2/sub"),
        );
        assert!(!cache.contains_key(&root_s3));
        assert!(!cache.contains_key(&parent));
        assert!(!cache.contains_key(&exact));
        assert!(!cache.contains_key(&unscoped_s3));
        assert!(cache.contains_key(&child));
        assert!(cache.contains_key(&sibling));
        assert!(cache.contains_key(&unscoped_sibling));
        assert!(cache.contains_key(&other_bucket));

        // Exact-path match evicts the exact entry and any descendant while sparing siblings.
        let exact_table = put("s3://bucket-a", "s1", &Path::from("warehouse/table"))?;
        invalidate_listing_cache_prefix(&cache, &s3_a, "s1", &Path::from("warehouse/table"));
        assert!(!cache.contains_key(&exact_table));
        assert!(!cache.contains_key(&child));
        assert!(cache.contains_key(&sibling));
        assert!(cache.contains_key(&other_bucket));

        // Writing at empty/root prefix evicts all descendant listings in that store while sparing
        // other buckets and sessions.
        let mem_s1_root_target = put("memory://", "s1", &Path::from("warehouse/table"))?;
        let mem_s2_root_target = put("memory://", "s2", &Path::from("warehouse/table"))?;
        invalidate_listing_cache_prefix(&cache, &s3_a, "s1", &Path::default());
        assert!(!cache.contains_key(&sibling));
        assert!(!cache.contains_key(&unscoped_sibling));
        assert!(cache.contains_key(&other_bucket));
        assert!(cache.contains_key(&mem_s1_root_target));
        assert!(cache.contains_key(&mem_s2_root_target));

        // Memory-store invalidation stays isolated to the session while also evicting unscoped
        // (`table: None`) overlapping entries.
        let unscoped_mem = put_unscoped(&Path::from("warehouse/table/p=9"));
        let mem_s1_root = put("memory://", "s1", &Path::default())?;
        let mem_s2_root = put("memory://", "s2", &Path::default())?;
        invalidate_listing_cache_prefix(&cache, &memory, "s1", &Path::from("warehouse/table"));
        assert!(!cache.contains_key(&mem_s1_root_target));
        assert!(!cache.contains_key(&mem_s1_root));
        assert!(!cache.contains_key(&unscoped_mem));
        assert!(cache.contains_key(&mem_s2_root_target));
        assert!(cache.contains_key(&mem_s2_root));

        // URL-encoded and escaped partition segments match ancestors/exact/descendants without
        // colliding with sibling prefixes sharing the same string prefix.
        let encoded_listing = ListingTableUrl::parse("s3://bucket-a/warehouse/table/p=a%20b/")?;
        let encoded_path = encoded_listing.prefix().clone();
        let encoded_parent = put("s3://bucket-a", "s1", &Path::from("warehouse/table"))?;
        let encoded_exact = put("s3://bucket-a", "s1", &encoded_path)?;
        let encoded_child = put(
            "s3://bucket-a",
            "s1",
            &encoded_path.clone().join("part-0.parquet"),
        )?;
        let encoded_sibling = put(
            "s3://bucket-a",
            "s1",
            ListingTableUrl::parse("s3://bucket-a/warehouse/table/p=a%20b_other/")?.prefix(),
        )?;
        invalidate_listing_cache_prefix(&cache, &s3_a, "s1", &encoded_path);
        assert!(!cache.contains_key(&encoded_parent));
        assert!(!cache.contains_key(&encoded_exact));
        assert!(!cache.contains_key(&encoded_child));
        assert!(cache.contains_key(&encoded_sibling));

        let slash_path = Path::from_iter(["warehouse", "table", "p=a/b"]);
        assert_eq!(slash_path.as_ref(), "warehouse/table/p=a%2Fb");
        let slash_parent = put("s3://bucket-a", "s1", &Path::from("warehouse/table"))?;
        let slash_exact = put("s3://bucket-a", "s1", &slash_path)?;
        let slash_child = put(
            "s3://bucket-a",
            "s1",
            &slash_path.clone().join("part-0.parquet"),
        )?;
        let slash_sibling = put(
            "s3://bucket-a",
            "s1",
            &Path::from_iter(["warehouse", "table", "p=a/b_other"]),
        )?;
        invalidate_listing_cache_prefix(&cache, &s3_a, "s1", &slash_path);
        assert!(!cache.contains_key(&slash_parent));
        assert!(!cache.contains_key(&slash_exact));
        assert!(!cache.contains_key(&slash_child));
        assert!(cache.contains_key(&slash_sibling));
        Ok(())
    }
}
