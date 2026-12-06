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
use std::collections::HashSet;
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
/// If an ancestor `p` is present, every cache key overlapping a descendant `c` of `p` also
/// overlaps `p`, so retaining only minimal ancestors preserves exact invalidation semantics.
fn prune_prefixes(mut paths: Vec<Path>) -> Vec<Path> {
    if paths.len() <= 1 {
        return paths;
    }
    paths.sort_by_key(|p| p.as_ref().len());
    let mut seen: HashSet<String> = HashSet::with_capacity(paths.len());
    let mut pruned = Vec::with_capacity(paths.len());
    for path in paths {
        let raw = path.as_ref();
        if raw.is_empty() {
            return vec![path];
        }
        let mut cur = raw;
        let mut covered = false;
        loop {
            if seen.contains(cur) {
                covered = true;
                break;
            }
            match cur.rsplit_once('/') {
                Some((parent, _)) => cur = parent,
                None => break,
            }
        }
        if !covered {
            seen.insert(raw.to_string());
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
    let same_scope = key.table.is_none() || key.table.as_ref() == Some(scope);
    same_scope && paths_overlap(&key.path, prefix)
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
            let scope = listing_cache_scope(url, session_id);
            by_scope.entry(scope).or_default().push(prefix.clone());
        }
        let mut all_prefixes = Vec::new();
        for prefixes in by_scope.values_mut() {
            let pruned = prune_prefixes(std::mem::take(prefixes));
            all_prefixes.extend(pruned.iter().cloned());
            *prefixes = pruned;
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
        if key_matches_prefix(&key, &scope, prefix) {
            cache.remove(&key);
        }
    }
}

/// Evicts cached file listings overlapping any target `(object_store_url, prefix)` in `targets`
/// in a single cache pass.
pub fn invalidate_listing_cache_prefixes(
    cache: &ListFilesCache,
    targets: &[(ObjectStoreUrl, Path)],
    session_id: &str,
) {
    let Some(matcher) = ScopedPrefixMatcher::new(targets, session_id) else {
        return;
    };
    for key in cache.list_entries().into_keys() {
        if matcher.matches(&key) {
            cache.remove(&key);
        }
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

fn resolve_cache_target(context: &TaskContext) -> Option<ListingCacheTarget> {
    let runtime_cache = context.runtime_env().cache_manager.get_list_files_cache()?;
    let target = match context
        .session_config()
        .get_extension::<MokaFileListingCache>()
        .filter(|moka| std::ptr::addr_eq(Arc::as_ptr(moka), Arc::as_ptr(&runtime_cache)))
    {
        Some(moka) => ListingCacheTarget::Moka(moka),
        None => ListingCacheTarget::Generic(runtime_cache),
    };
    Some(target)
}

/// Captured file listing cache invalidation handle scoped to one object store and session.
///
/// Uses [`MokaFileListingCache::invalidate_prefix`] directly when attached to the session
/// config and matching the runtime cache (avoiding `list_entries()` cloning), falling back
/// to [`invalidate_listing_cache_prefix`] on the generic [`ListFilesCache`] trait otherwise.
#[derive(Clone)]
pub struct ListingCacheInvalidation {
    target: ListingCacheTarget,
    object_store_url: ObjectStoreUrl,
    session_id: String,
}

#[derive(Debug)]
enum ListingCacheGuardInner {
    Single {
        invalidation: ListingCacheInvalidation,
        prefix: Path,
    },
    Batch {
        target: ListingCacheTarget,
        session_id: String,
        targets: Vec<(ObjectStoreUrl, Path)>,
    },
}

/// RAII guard that invalidates overlapping file listing cache entries when dropped.
///
/// Ensures cache invalidation runs on every exit path (success, error, or panic)
/// after storage mutations may have already occurred.
#[must_use = "the guard invalidates the cache when dropped; bind it to keep it alive across the mutation"]
#[derive(Debug)]
pub struct ListingCacheGuard {
    inner: ListingCacheGuardInner,
}

impl Drop for ListingCacheGuard {
    fn drop(&mut self) {
        match &self.inner {
            ListingCacheGuardInner::Single {
                invalidation,
                prefix,
            } => invalidation.invalidate(prefix),
            ListingCacheGuardInner::Batch {
                target,
                session_id,
                targets,
            } => match target {
                ListingCacheTarget::Moka(cache) => cache.invalidate_prefixes(targets, session_id),
                ListingCacheTarget::Generic(cache) => {
                    invalidate_listing_cache_prefixes(cache.as_ref(), targets, session_id);
                }
            },
        }
    }
}

impl ListingCacheInvalidation {
    /// Captures the listing cache invalidation target from `context`, or returns `None` when
    /// no file listing cache is configured on the runtime.
    pub fn from_task_context(
        context: &TaskContext,
        object_store_url: ObjectStoreUrl,
    ) -> Option<Self> {
        let target = resolve_cache_target(context)?;
        Some(Self {
            target,
            object_store_url,
            session_id: context.session_id(),
        })
    }

    /// Captures the listing cache invalidation handle and normalized prefix for a local filesystem
    /// `path`, or returns `None` when no file listing cache is configured or `path` is invalid.
    ///
    /// Call [`Self::guard`] right before mutating storage so pre-mutation validation errors do not
    /// trigger cache eviction.
    pub fn from_local_path(context: &TaskContext, path: &std::path::Path) -> Option<(Self, Path)> {
        let target = resolve_cache_target(context)?;
        let (object_store_url, prefix) =
            sail_object_store::parse_local_object_store_path(path).ok()?;
        Some((
            Self {
                target,
                object_store_url,
                session_id: context.session_id(),
            },
            prefix,
        ))
    }

    /// Wraps this invalidation handle and `prefix` in an RAII [`ListingCacheGuard`].
    pub fn guard(self, prefix: Path) -> ListingCacheGuard {
        ListingCacheGuard {
            inner: ListingCacheGuardInner::Single {
                invalidation: self,
                prefix,
            },
        }
    }

    /// Parses `location` and returns an RAII guard that invalidates overlapping cached file
    /// listings when dropped, or `None` when no file listing cache is configured or `location`
    /// cannot be parsed.
    pub fn for_location(context: &TaskContext, location: &str) -> Option<ListingCacheGuard> {
        let target = resolve_cache_target(context)?;
        let (object_store_url, prefix) =
            sail_object_store::parse_object_store_location(location).ok()?;
        Some(
            Self {
                target,
                object_store_url,
                session_id: context.session_id(),
            }
            .guard(prefix),
        )
    }

    /// Captures the listing cache target eagerly and parses `locations`, returning an RAII guard
    /// that invalidates overlapping cached file listings across all valid locations in a single
    /// cache pass when dropped, or `None` when no file listing cache is configured or no valid
    /// locations are provided.
    pub fn for_locations<I, S>(context: &TaskContext, locations: I) -> Option<ListingCacheGuard>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let target = resolve_cache_target(context)?;
        let targets: Vec<(ObjectStoreUrl, Path)> = locations
            .into_iter()
            .filter_map(|location| {
                sail_object_store::parse_object_store_location(location.as_ref()).ok()
            })
            .collect();
        if targets.is_empty() {
            return None;
        }
        let session_id = context.session_id();
        let inner = if targets.len() == 1 {
            let (object_store_url, prefix) = targets.into_iter().next()?;
            ListingCacheGuardInner::Single {
                invalidation: Self {
                    target,
                    object_store_url,
                    session_id,
                },
                prefix,
            }
        } else {
            ListingCacheGuardInner::Batch {
                target,
                session_id,
                targets,
            }
        };
        Some(ListingCacheGuard { inner })
    }

    /// Evicts cached file listings overlapping `prefix` within this handle's scope.
    pub fn invalidate(&self, prefix: &Path) {
        match &self.target {
            ListingCacheTarget::Moka(cache) => {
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

    fn task_context_with_cache(
        session_id: &str,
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
        let mut session_config = SessionConfig::new();
        if let Some(ext) = extension_cache {
            session_config = session_config.with_extension(ext);
        }
        Ok(TaskContext::new(
            None,
            session_id.to_string(),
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

        let ctx_none = task_context_with_cache("s1", None, None)?;
        assert!(ListingCacheInvalidation::from_task_context(&ctx_none, s3.clone()).is_none());

        let runtime_cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx_matching = task_context_with_cache(
            "s1",
            Some(Arc::clone(&runtime_cache)),
            Some(Arc::clone(&runtime_cache)),
        )?;
        let inv_matching = ListingCacheInvalidation::from_task_context(&ctx_matching, s3.clone());
        assert!(matches!(
            inv_matching.map(|inv| inv.target),
            Some(ListingCacheTarget::Moka(_))
        ));

        let ctx_generic = task_context_with_cache("s1", Some(Arc::clone(&runtime_cache)), None)?;
        let inv_generic = ListingCacheInvalidation::from_task_context(&ctx_generic, s3.clone());
        assert!(matches!(
            inv_generic.map(|inv| inv.target),
            Some(ListingCacheTarget::Generic(_))
        ));

        let other_cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx_mismatch = task_context_with_cache(
            "s1",
            Some(Arc::clone(&runtime_cache)),
            Some(Arc::clone(&other_cache)),
        )?;
        let inv_mismatch = ListingCacheInvalidation::from_task_context(&ctx_mismatch, s3);
        assert!(matches!(
            inv_mismatch.map(|inv| inv.target),
            Some(ListingCacheTarget::Generic(_))
        ));
        Ok(())
    }

    #[expect(clippy::panic)]
    #[test]
    fn listing_cache_guard_invalidates_on_drop_and_unwind() -> Result<()> {
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx =
            task_context_with_cache("s1", Some(Arc::clone(&cache)), Some(Arc::clone(&cache)))?;
        let s3 = ObjectStoreUrl::parse("s3://bucket-a")?;
        let s3_scope = listing_cache_scope(&s3, "s1");

        // Normal scope exit invalidates target and spares sibling.
        let target_key = TableScopedPath {
            table: Some(s3_scope.clone()),
            path: Path::from("warehouse/t1"),
        };
        let sibling_key = TableScopedPath {
            table: Some(s3_scope.clone()),
            path: Path::from("warehouse/t2"),
        };
        cache.put(&target_key, CachedFileList::new(vec![]));
        cache.put(&sibling_key, CachedFileList::new(vec![]));
        {
            let _guard = ListingCacheInvalidation::from_task_context(&ctx, s3.clone())
                .map(|inv| inv.guard(Path::from("warehouse/t1")));
            assert!(cache.contains_key(&target_key));
        }
        assert!(!cache.contains_key(&target_key));
        assert!(cache.contains_key(&sibling_key));

        // Panic unwind also runs `Drop` and invalidates target.
        cache.put(&target_key, CachedFileList::new(vec![]));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ListingCacheInvalidation::from_task_context(&ctx, s3.clone())
                .map(|inv| inv.guard(Path::from("warehouse/t1")));
            assert!(cache.contains_key(&target_key));
            panic!("simulated failure during mutation");
        }));
        assert!(result.is_err());
        assert!(!cache.contains_key(&target_key));
        assert!(cache.contains_key(&sibling_key));
        Ok(())
    }

    #[test]
    fn listing_cache_for_location_and_local_path_handle_all_spellings() -> Result<()> {
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let ctx =
            task_context_with_cache("s1", Some(Arc::clone(&cache)), Some(Arc::clone(&cache)))?;

        let file_scope = listing_cache_scope(&ObjectStoreUrl::local_filesystem(), "s1");
        let s3_scope = listing_cache_scope(&ObjectStoreUrl::parse("s3://bucket-a")?, "s1");
        let mem_s1_scope = listing_cache_scope(&ObjectStoreUrl::parse("memory://")?, "s1");
        let mem_s2_scope = listing_cache_scope(&ObjectStoreUrl::parse("memory://")?, "s2");

        // All equivalent `file:` spellings invalidate the same cached entry.
        let file_key = TableScopedPath {
            table: Some(file_scope.clone()),
            path: Path::from("tmp/my dir/t"),
        };
        let file_sibling = TableScopedPath {
            table: Some(file_scope.clone()),
            path: Path::from("tmp/my dir/other"),
        };
        cache.put(&file_sibling, CachedFileList::new(vec![]));
        for location in [
            "file:///tmp/my%20dir/t",
            "file://localhost/tmp/my%20dir/t",
            "FILE:///tmp/my%20dir/t",
            "/tmp/my dir/t",
        ] {
            cache.put(&file_key, CachedFileList::new(vec![]));
            {
                let guard = ListingCacheInvalidation::for_location(&ctx, location);
                assert!(guard.is_some(), "location={location}");
                assert!(cache.contains_key(&file_key), "location={location}");
            }
            assert!(!cache.contains_key(&file_key), "location={location}");
            assert!(cache.contains_key(&file_sibling), "location={location}");
        }

        // `from_local_path` normalizes duplicate slashes and only invalidates once guarded.
        cache.put(&file_key, CachedFileList::new(vec![]));
        {
            let target = ListingCacheInvalidation::from_local_path(
                &ctx,
                std::path::Path::new("/tmp/my dir//t"),
            );
            assert!(target.is_some());
            // Dropping the unguarded `(ListingCacheInvalidation, Path)` does not evict.
            drop(target);
            assert!(cache.contains_key(&file_key));
        }
        {
            let guard = ListingCacheInvalidation::from_local_path(
                &ctx,
                std::path::Path::new("/tmp/my dir//t"),
            )
            .map(|(inv, prefix)| inv.guard(prefix));
            assert!(guard.is_some());
            assert!(cache.contains_key(&file_key));
        }
        assert!(!cache.contains_key(&file_key));
        assert!(cache.contains_key(&file_sibling));
        assert!(
            ListingCacheInvalidation::from_local_path(&ctx, std::path::Path::new("")).is_none()
        );

        // `s3://` location invalidation.
        let s3_key = TableScopedPath {
            table: Some(s3_scope.clone()),
            path: Path::from("warehouse/t/p=1"),
        };
        let s3_sibling = TableScopedPath {
            table: Some(s3_scope),
            path: Path::from("warehouse/t_other"),
        };
        cache.put(&s3_key, CachedFileList::new(vec![]));
        cache.put(&s3_sibling, CachedFileList::new(vec![]));
        drop(ListingCacheInvalidation::for_location(
            &ctx,
            "s3://bucket-a/warehouse/t",
        ));
        assert!(!cache.contains_key(&s3_key));
        assert!(cache.contains_key(&s3_sibling));

        // `memory:///` root invalidates only current session's entries.
        let mem_s1_key = TableScopedPath {
            table: Some(mem_s1_scope),
            path: Path::from("warehouse/t"),
        };
        let mem_s2_key = TableScopedPath {
            table: Some(mem_s2_scope),
            path: Path::from("warehouse/t"),
        };
        cache.put(&mem_s1_key, CachedFileList::new(vec![]));
        cache.put(&mem_s2_key, CachedFileList::new(vec![]));
        drop(ListingCacheInvalidation::for_location(&ctx, "memory:///"));
        assert!(!cache.contains_key(&mem_s1_key));
        assert!(cache.contains_key(&mem_s2_key));

        // Invalid or malformed locations return `None` cleanly without panicking.
        for bad in [
            "",
            "urn:foo",
            "s3://[bad/path",
            "http://:bad/path",
            "file://[bad/path",
        ] {
            assert!(
                ListingCacheInvalidation::for_location(&ctx, bad).is_none(),
                "bad={bad}"
            );
        }
        assert!(cache.contains_key(&mem_s2_key));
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

        let root_pruned = prune_prefixes(vec![
            Path::from("warehouse/db"),
            Path::default(),
            Path::from("other"),
        ]);
        assert_eq!(root_pruned, vec![Path::default()]);
    }

    #[expect(clippy::panic)]
    #[test]
    fn listing_cache_for_locations_batches_scopes_prunes_children_and_ignores_invalid() -> Result<()>
    {
        for use_moka_fast_path in [true, false] {
            let cache = Arc::new(MokaFileListingCache::new(None, None));
            let ctx = task_context_with_cache(
                "s1",
                Some(Arc::clone(&cache)),
                use_moka_fast_path.then(|| Arc::clone(&cache)),
            )?;

            let s3_a = ObjectStoreUrl::parse("s3://bucket-a")?;
            let s3_b = ObjectStoreUrl::parse("s3://bucket-b")?;
            let memory = ObjectStoreUrl::parse("memory://")?;

            let put = |scope: Option<TableReference>, path: &str| {
                let key = TableScopedPath {
                    table: scope,
                    path: Path::from(path),
                };
                cache.put(&key, CachedFileList::new(vec![]));
                key
            };

            let s3_a_scope = Some(listing_cache_scope(&s3_a, "s1"));
            let s3_b_scope = Some(listing_cache_scope(&s3_b, "s1"));
            let mem_s1_scope = Some(listing_cache_scope(&memory, "s1"));
            let mem_s2_scope = Some(listing_cache_scope(&memory, "s2"));

            // Managed DB directory + child tables + unrelated sibling on bucket-a.
            let db_root = put(s3_a_scope.clone(), "warehouse/db.db");
            let db_parent = put(s3_a_scope.clone(), "warehouse");
            let db_child_t1 = put(s3_a_scope.clone(), "warehouse/db.db/t1/p=1");
            let db_child_t2 = put(s3_a_scope.clone(), "warehouse/db.db/t2");
            let db_sibling = put(s3_a_scope.clone(), "warehouse/db.db_other/t1");

            // External table in bucket-b + sibling in bucket-b.
            let ext_table = put(s3_b_scope.clone(), "ext/t3/part-0.parquet");
            let ext_sibling = put(s3_b_scope.clone(), "ext/t3_other");

            // Memory store entries across two sessions.
            let mem_s1 = put(mem_s1_scope, "temp/t4");
            let mem_s2 = put(mem_s2_scope, "temp/t4");

            // Unscoped (`table: None`) entries.
            let unscoped_hit = put(None, "warehouse/db.db/t1");
            let unscoped_miss = put(None, "unrelated/path");

            // Empty and invalid-only batches return `None` and leave cache untouched.
            let empty: &[&str] = &[];
            assert!(ListingCacheInvalidation::for_locations(&ctx, empty).is_none());
            assert!(
                ListingCacheInvalidation::for_locations(&ctx, ["", "urn:foo", "s3://[bad/path"])
                    .is_none()
            );
            assert!(cache.contains_key(&db_root));
            assert!(cache.contains_key(&ext_table));
            assert!(cache.contains_key(&mem_s1));

            // Single-pass RAII guard across parent DB dir + redundant child tables + external + memory.
            {
                let guard = ListingCacheInvalidation::for_locations(
                    &ctx,
                    [
                        "s3://bucket-a/warehouse/db.db/t1",
                        "s3://bucket-a/warehouse/db.db/t2",
                        "s3://bucket-a/warehouse/db.db",
                        "s3://bucket-b/ext/t3",
                        "memory:///temp/t4",
                        "",
                        "urn:invalid",
                    ],
                );
                assert!(guard.is_some());
                // Cache remains populated until the guard is dropped.
                assert!(cache.contains_key(&db_root));
                assert!(cache.contains_key(&ext_table));
                assert!(cache.contains_key(&mem_s1));
            }

            assert!(!cache.contains_key(&db_root));
            assert!(!cache.contains_key(&db_parent));
            assert!(!cache.contains_key(&db_child_t1));
            assert!(!cache.contains_key(&db_child_t2));
            assert!(!cache.contains_key(&ext_table));
            assert!(!cache.contains_key(&mem_s1));
            assert!(!cache.contains_key(&unscoped_hit));

            assert!(cache.contains_key(&db_sibling));
            assert!(cache.contains_key(&ext_sibling));
            assert!(cache.contains_key(&mem_s2));
            assert!(cache.contains_key(&unscoped_miss));

            // Batch guard also invalidates on panic unwind.
            let unwind_a = put(s3_a_scope.clone(), "warehouse/unwind_a");
            let unwind_b = put(s3_b_scope.clone(), "ext/unwind_b");
            let unwind_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = ListingCacheInvalidation::for_locations(
                    &ctx,
                    [
                        "s3://bucket-a/warehouse/unwind_a",
                        "s3://bucket-b/ext/unwind_b",
                    ],
                );
                assert!(cache.contains_key(&unwind_a));
                assert!(cache.contains_key(&unwind_b));
                panic!("simulated failure during batch mutation");
            }));
            assert!(unwind_res.is_err());
            assert!(!cache.contains_key(&unwind_a));
            assert!(!cache.contains_key(&unwind_b));
        }

        // Disabled cache returns `None`.
        let ctx_none = task_context_with_cache("s1", None, None)?;
        assert!(
            ListingCacheInvalidation::for_locations(&ctx_none, ["s3://bucket-a/warehouse/db"])
                .is_none()
        );
        Ok(())
    }
}
