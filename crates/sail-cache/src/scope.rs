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
use datafusion::execution::cache::{Cache, CacheEntryInfo, TableScopedPath};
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

/// Prunes duplicate and descendant paths when an ancestor path is already present.
///
/// Component-wise lexicographical sorting places every descendant immediately after its
/// ancestor (before any sibling sharing a string prefix such as `db-other`), and root `""` first.
fn prune_prefixes(mut paths: Vec<Path>) -> Vec<Path> {
    paths.sort_by(|a, b| a.parts().cmp(b.parts()));
    let mut pruned: Vec<Path> = Vec::with_capacity(paths.len());
    for path in paths {
        if path.as_ref().is_empty() {
            return vec![path];
        }
        if !pruned.last().is_some_and(|anc| path.prefix_matches(anc)) {
            pruned.push(path);
        }
    }
    pruned
}

/// Returns `true` when `a` and `b` are equal or one is an ancestor of the other.
#[inline]
pub(crate) fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.prefix_matches(b) || b.prefix_matches(a)
}

/// Returns `true` when `key` is unscoped or in `scope` and its path overlaps `prefix`.
#[inline]
pub(crate) fn key_matches_prefix(
    key: &TableScopedPath,
    scope: &TableReference,
    prefix: &Path,
) -> bool {
    (key.table.is_none() || key.table.as_ref() == Some(scope)) && paths_overlap(&key.path, prefix)
}

/// Pre-grouped, ancestor-pruned prefix matcher for single-pass batch invalidation.
pub(crate) struct ScopedPrefixMatcher {
    by_scope: HashMap<TableReference, Vec<Path>>,
    unscoped: Vec<Path>,
}

impl ScopedPrefixMatcher {
    pub(crate) fn new(targets: &[(ObjectStoreUrl, Path)], session_id: &str) -> Option<Self> {
        if targets.is_empty() {
            return None;
        }
        let mut by_scope: HashMap<TableReference, Vec<Path>> = HashMap::new();
        for (url, prefix) in targets {
            by_scope
                .entry(listing_cache_scope(url, session_id))
                .or_default()
                .push(prefix.clone());
        }
        let mut all_prefixes = Vec::new();
        for prefixes in by_scope.values_mut() {
            *prefixes = prune_prefixes(std::mem::take(prefixes));
            all_prefixes.extend(prefixes.iter().cloned());
        }
        let unscoped = prune_prefixes(all_prefixes);
        Some(Self { by_scope, unscoped })
    }

    pub(crate) fn matches(&self, key: &TableScopedPath) -> bool {
        let prefixes = match &key.table {
            Some(scope) => match self.by_scope.get(scope) {
                Some(prefixes) => prefixes,
                None => return false,
            },
            None => &self.unscoped,
        };
        prefixes
            .iter()
            .any(|prefix| paths_overlap(&key.path, prefix))
    }
}

#[derive(Clone)]
enum ListingCacheTarget {
    Moka(Arc<MokaFileListingCache>),
    Generic(Arc<ListFilesCache>),
}

impl fmt::Debug for ListingCacheTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Moka(_) => f.write_str("Moka(..)"),
            Self::Generic(_) => f.write_str("Generic(..)"),
        }
    }
}

impl ListingCacheTarget {
    fn resolve(context: &TaskContext) -> Option<Self> {
        let runtime_cache = context.runtime_env().cache_manager.get_list_files_cache()?;
        let target = match context
            .session_config()
            .get_extension::<MokaFileListingCache>()
            .filter(|moka| std::ptr::addr_eq(Arc::as_ptr(moka), Arc::as_ptr(&runtime_cache)))
        {
            Some(moka) => Self::Moka(moka),
            None => Self::Generic(runtime_cache),
        };
        Some(target)
    }

    fn invalidate(&self, targets: &[(ObjectStoreUrl, Path)], session_id: &str) {
        match self {
            Self::Moka(cache) => cache.invalidate_prefixes(targets, session_id),
            Self::Generic(cache) => match targets {
                [] => {}
                [(url, prefix)] => {
                    let scope = listing_cache_scope(url, session_id);
                    for key in cache.list_entries().into_keys() {
                        if key_matches_prefix(&key, &scope, prefix) {
                            cache.remove(&key);
                        }
                    }
                }
                _ => {
                    if let Some(matcher) = ScopedPrefixMatcher::new(targets, session_id) {
                        for key in cache.list_entries().into_keys() {
                            if matcher.matches(&key) {
                                cache.remove(&key);
                            }
                        }
                    }
                }
            },
        }
    }
}

/// Resolved file listing cache handle + session ID that can be moved into a completion-preserving
/// task to invalidate locations discovered before or after a storage mutation.
#[derive(Clone, Debug)]
pub struct ListingCacheScope {
    target: ListingCacheTarget,
    session_id: String,
}

impl ListingCacheScope {
    /// Resolves the listing cache scope from `context`, or returns `None` when no file listing
    /// cache is configured on the runtime.
    pub fn resolve(context: &TaskContext) -> Option<Self> {
        let target = ListingCacheTarget::resolve(context)?;
        Some(Self {
            target,
            session_id: context.session_id(),
        })
    }

    /// Parses `location` and invalidates overlapping cached file listings immediately.
    pub fn invalidate_location(&self, location: &str) {
        if let Ok(target) = sail_object_store::parse_object_store_location(location) {
            self.target.invalidate(&[target], &self.session_id);
        }
    }

    /// Parses `location` and returns an RAII guard that invalidates overlapping cached file
    /// listings when dropped.
    pub fn guard_location(&self, location: &str) -> Option<ListingCacheGuard> {
        self.guard_locations([location])
    }

    /// Parses `locations` and returns an RAII guard that invalidates overlapping cached file
    /// listings across all valid locations in a single cache pass when dropped.
    pub fn guard_locations<I, S>(&self, locations: I) -> Option<ListingCacheGuard>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let targets: Arc<[(ObjectStoreUrl, Path)]> = locations
            .into_iter()
            .filter_map(|location| {
                sail_object_store::parse_object_store_location(location.as_ref()).ok()
            })
            .collect();
        if targets.is_empty() {
            return None;
        }
        Some(ListingCacheGuard(ListingCacheInvalidation {
            target: self.target.clone(),
            session_id: self.session_id.clone(),
            targets,
        }))
    }
}

/// Captured file listing cache invalidation handle for one or more `(object_store_url, prefix)`
/// targets.
///
/// Uses [`MokaFileListingCache::invalidate_prefixes`] directly when attached to the session
/// config and matching the runtime cache (avoiding `list_entries()` cloning), falling back
/// to the generic [`ListFilesCache`] trait otherwise.
#[derive(Clone, Debug)]
pub struct ListingCacheInvalidation {
    target: ListingCacheTarget,
    session_id: String,
    targets: Arc<[(ObjectStoreUrl, Path)]>,
}

/// RAII guard that invalidates overlapping file listing cache entries when dropped.
///
/// Ensures cache invalidation runs on every exit path (success, error, or panic)
/// after storage mutations may have already occurred.
#[must_use = "the guard invalidates the cache when dropped; bind it to keep it alive across the mutation"]
#[derive(Debug)]
pub struct ListingCacheGuard(ListingCacheInvalidation);

impl Drop for ListingCacheGuard {
    fn drop(&mut self) {
        self.0
            .target
            .invalidate(&self.0.targets, &self.0.session_id);
    }
}

impl ListingCacheInvalidation {
    /// Captures the listing cache invalidation handle for `(object_store_url, prefix)`,
    /// or returns `None` when no file listing cache is configured on the runtime.
    pub fn new(
        context: &TaskContext,
        object_store_url: ObjectStoreUrl,
        prefix: Path,
    ) -> Option<Self> {
        Self::from_targets(context, vec![(object_store_url, prefix)])
    }

    /// Captures the listing cache invalidation handle for multiple `(object_store_url, prefix)`
    /// targets, or returns `None` when no file listing cache is configured or `targets` is empty.
    pub fn from_targets(
        context: &TaskContext,
        targets: Vec<(ObjectStoreUrl, Path)>,
    ) -> Option<Self> {
        if targets.is_empty() {
            return None;
        }
        let target = ListingCacheTarget::resolve(context)?;
        Some(Self {
            target,
            session_id: context.session_id(),
            targets: Arc::from(targets),
        })
    }

    /// Captures the listing cache invalidation handle for a local filesystem `path`, or
    /// returns `None` when no file listing cache is configured or `path` is invalid.
    ///
    /// Call [`Self::guard`] right before mutating storage so pre-mutation validation errors do
    /// not trigger cache eviction.
    pub fn from_local_path(context: &TaskContext, path: &std::path::Path) -> Option<Self> {
        let target = ListingCacheTarget::resolve(context)?;
        let (object_store_url, prefix) =
            sail_object_store::parse_local_object_store_path(path).ok()?;
        Some(Self {
            target,
            session_id: context.session_id(),
            targets: Arc::from([(object_store_url, prefix)]),
        })
    }

    /// Arms this handle as an RAII [`ListingCacheGuard`].
    pub fn guard(self) -> ListingCacheGuard {
        ListingCacheGuard(self)
    }

    /// Parses `location` and returns an RAII guard that invalidates overlapping cached file
    /// listings when dropped, or `None` when no file listing cache is configured or `location`
    /// cannot be parsed.
    pub fn for_location(context: &TaskContext, location: &str) -> Option<ListingCacheGuard> {
        Self::for_locations(context, [location])
    }

    /// Parses `locations` and returns an RAII guard that invalidates overlapping cached file
    /// listings across all valid locations in a single cache pass when dropped, or `None` when
    /// no file listing cache is configured or no valid locations are provided.
    pub fn for_locations<I, S>(context: &TaskContext, locations: I) -> Option<ListingCacheGuard>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let target = ListingCacheTarget::resolve(context)?;
        let targets: Arc<[(ObjectStoreUrl, Path)]> = locations
            .into_iter()
            .filter_map(|location| {
                sail_object_store::parse_object_store_location(location.as_ref()).ok()
            })
            .collect();
        if targets.is_empty() {
            return None;
        }
        Some(ListingCacheGuard(Self {
            target,
            session_id: context.session_id(),
            targets,
        }))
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

    use datafusion::execution::cache::cache_manager::{
        CacheManager, CacheManagerConfig, CachedFileList, FileMetadata,
    };
    use object_store::ObjectMeta;

    use super::*;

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

    fn task_context_with_cache(
        runtime_cache: Option<Arc<MokaFileListingCache>>,
        extension_cache: Option<Arc<MokaFileListingCache>>,
    ) -> Result<TaskContext> {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;

        let cache_config = match runtime_cache {
            Some(cache) => CacheManagerConfig::default()
                .with_list_files_cache(Some(cache as Arc<ListFilesCache>)),
            None => CacheManagerConfig::default().with_list_files_cache_limit(0),
        };
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(cache_config)
            .build_arc()?;
        let session_config = match extension_cache {
            Some(ext) => SessionConfig::new().with_extension(ext),
            None => SessionConfig::new(),
        };
        Ok(TaskContext::new(
            None,
            "s1".to_string(),
            session_config,
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            runtime_env,
        ))
    }

    #[test]
    fn listing_cache_invalidation_selects_moka_only_when_matching_runtime_cache() -> Result<()> {
        let s3 = ObjectStoreUrl::parse("s3://bucket-a")?;
        let prefix = Path::from("warehouse/t");

        let ctx_none = task_context_with_cache(None, None)?;
        assert!(ListingCacheInvalidation::new(&ctx_none, s3.clone(), prefix.clone()).is_none());

        let runtime_cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx_matching = task_context_with_cache(
            Some(Arc::clone(&runtime_cache)),
            Some(Arc::clone(&runtime_cache)),
        )?;
        assert!(matches!(
            ListingCacheInvalidation::new(&ctx_matching, s3.clone(), prefix.clone())
                .map(|inv| inv.target),
            Some(ListingCacheTarget::Moka(_))
        ));

        let ctx_generic = task_context_with_cache(Some(Arc::clone(&runtime_cache)), None)?;
        assert!(matches!(
            ListingCacheInvalidation::new(&ctx_generic, s3.clone(), prefix.clone())
                .map(|inv| inv.target),
            Some(ListingCacheTarget::Generic(_))
        ));

        let other_cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx_mismatch =
            task_context_with_cache(Some(Arc::clone(&runtime_cache)), Some(other_cache))?;
        assert!(matches!(
            ListingCacheInvalidation::new(&ctx_mismatch, s3, prefix).map(|inv| inv.target),
            Some(ListingCacheTarget::Generic(_))
        ));
        Ok(())
    }

    #[test]
    fn prune_prefixes_collapses_descendants_duplicates_and_root() {
        let pruned = prune_prefixes(vec![
            Path::from("warehouse/db/t1/p=1"),
            Path::from("warehouse/db/t2"),
            Path::from("warehouse/db"),
            Path::from("warehouse/db"),
            Path::from("warehouse/db-other"),
            Path::from("warehouse/db_other/t3"),
        ]);
        assert_eq!(
            pruned,
            vec![
                Path::from("warehouse/db"),
                Path::from("warehouse/db-other"),
                Path::from("warehouse/db_other/t3"),
            ]
        );
        assert_eq!(
            prune_prefixes(vec![
                Path::from("warehouse/db"),
                Path::default(),
                Path::from("other"),
            ]),
            vec![Path::default()]
        );
    }

    #[test]
    fn for_locations_filters_invalid_urls_and_evicts_via_generic_fallback() -> Result<()> {
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx = task_context_with_cache(Some(Arc::clone(&cache)), None)?;
        let s3_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let s3_b = ObjectStoreUrl::parse("s3://bucket-b")?;
        let put = |url: &ObjectStoreUrl, path: &str| {
            let key = TableScopedPath {
                table: Some(listing_cache_scope(url, "s1")),
                path: Path::from(path),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            key
        };
        let hit_a = put(&s3_a, "warehouse/db/t1/p=1");
        let sibling_a = put(&s3_a, "warehouse/db_other");
        let hit_b = put(&s3_b, "ext/t2");

        assert!(
            ListingCacheInvalidation::for_locations(&ctx, ["", "urn:foo", "s3://[bad/path"])
                .is_none()
        );
        drop(ListingCacheInvalidation::for_locations(
            &ctx,
            [
                "",
                "urn:foo",
                "s3://[bad/path",
                "s3://bucket-a/warehouse/db",
                "s3://bucket-b/ext/t2",
            ],
        ));
        assert!(!cache.contains_key(&hit_a));
        assert!(!cache.contains_key(&hit_b));
        assert!(cache.contains_key(&sibling_a));
        Ok(())
    }
}
