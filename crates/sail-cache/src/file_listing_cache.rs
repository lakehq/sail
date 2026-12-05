// SPDX-License-Identifier: Apache-2.0

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileList;
use datafusion::execution::cache::{
    Cache as DataFusionCache, CacheEntryInfo, CacheValue, TableScopedPath,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use log::debug;
use moka::notification::RemovalCause;
use moka::sync::Cache;
use object_store::path::Path;
use sail_common_datafusion::extension::SessionExtension;

#[derive(Clone)]
struct CachedEntry {
    value: CachedFileList,
    size_bytes: usize,
    version: u64,
}

/// Wrapper around [`Path`] ordered bytewise by its raw UTF-8 representation so
/// [`BTreeMap`] range queries can match path prefixes in O(log N + matches)
/// while storing the original [`Path`] verbatim without re-encoding.
#[derive(Clone, Debug, Eq)]
struct PathKey(Path);

impl PartialEq for PathKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ref() == other.0.as_ref()
    }
}

impl Ord for PathKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.as_ref().cmp(other.0.as_ref())
    }
}

impl PartialOrd for PathKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Borrow<str> for PathKey {
    fn borrow(&self) -> &str {
        self.0.as_ref()
    }
}

#[derive(Default)]
struct ListingPrefixIndex {
    scopes: HashMap<Option<TableReference>, BTreeMap<PathKey, u64>>,
    next_version: u64,
}

impl ListingPrefixIndex {
    fn has_prefix_match(tree: &BTreeMap<PathKey, u64>, prefix: &Path) -> bool {
        if tree.is_empty() {
            return false;
        }
        let raw = prefix.as_ref();
        if raw.is_empty() {
            return true;
        }
        if tree.contains_key("") {
            return true;
        }
        let mut cur = raw;
        loop {
            if tree.contains_key(cur) {
                return true;
            }
            match cur.rsplit_once('/') {
                Some((parent, _)) => cur = parent,
                None => break,
            }
        }
        // ASCII '/' is 0x2F and '0' is 0x30, so [raw + "/", raw + "0") matches
        // strictly and exclusively paths beginning with `raw + "/"`.
        let start = format!("{raw}/");
        let end = format!("{raw}0");
        tree.range::<str, _>((
            Bound::Included(start.as_str()),
            Bound::Excluded(end.as_str()),
        ))
        .next()
        .is_some()
    }

    fn take_prefix_matches(tree: &mut BTreeMap<PathKey, u64>, prefix: &Path) -> Vec<Path> {
        if tree.is_empty() {
            return Vec::new();
        }
        let raw = prefix.as_ref();
        if raw.is_empty() {
            return std::mem::take(tree).into_keys().map(|k| k.0).collect();
        }
        let mut matched = Vec::new();
        if let Some((key, _)) = tree.remove_entry("") {
            matched.push(key.0);
        }
        let mut cur = raw;
        loop {
            if let Some((key, _)) = tree.remove_entry(cur) {
                matched.push(key.0);
            }
            match cur.rsplit_once('/') {
                Some((parent, _)) => cur = parent,
                None => break,
            }
        }
        let start = format!("{raw}/");
        let end = format!("{raw}0");
        let descendants: Vec<PathKey> = tree
            .range::<str, _>((
                Bound::Included(start.as_str()),
                Bound::Excluded(end.as_str()),
            ))
            .map(|(k, _)| k.clone())
            .collect();
        for key in descendants {
            if let Some((removed, _)) = tree.remove_entry(&key) {
                matched.push(removed.0);
            }
        }
        matched
    }

    fn take_scope_prefix_matches(
        &mut self,
        scope: &Option<TableReference>,
        prefix: &Path,
    ) -> Vec<TableScopedPath> {
        let Some(tree) = self.scopes.get_mut(scope) else {
            return Vec::new();
        };
        let paths = Self::take_prefix_matches(tree, prefix);
        if tree.is_empty() {
            self.scopes.remove(scope);
        }
        paths
            .into_iter()
            .map(|path| TableScopedPath {
                table: scope.clone(),
                path,
            })
            .collect()
    }
}

type EvictedEntry = (Arc<TableScopedPath>, u64);

pub struct MokaFileListingCache {
    objects: Cache<TableScopedPath, CachedEntry>,
    /// Lock hierarchy (strictly acyclic): `index` -> Moka internal -> `evicted`.
    /// The eviction listener only acquires `evicted`, never `index`.
    index: RwLock<ListingPrefixIndex>,
    evicted: Arc<Mutex<Vec<EvictedEntry>>>,
    ttl: Option<Duration>,
    max_entries: Option<u64>,
}

impl MokaFileListingCache {
    const NAME: &'static str = "MokaFileListingCache";

    pub fn new(ttl: Option<u64>, max_entries: Option<u64>) -> Self {
        let evicted: Arc<Mutex<Vec<EvictedEntry>>> = Arc::new(Mutex::new(Vec::new()));
        let evicted_cb = Arc::clone(&evicted);

        let mut builder = Cache::builder().eviction_listener(
            move |key: Arc<TableScopedPath>, entry: CachedEntry, cause: RemovalCause| {
                if !matches!(cause, RemovalCause::Replaced) {
                    evicted_cb
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((key, entry.version));
                }
            },
        );

        let ttl = ttl.map(Duration::from_secs);
        if let Some(ttl) = ttl {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
            builder = builder.time_to_live(ttl);
        }
        if let Some(max_entries) = max_entries {
            debug!(
                "Setting maximum number of entries for {} to {max_entries}",
                Self::NAME
            );
            builder = builder.max_capacity(max_entries);
        }

        Self {
            objects: builder.build(),
            index: RwLock::new(ListingPrefixIndex::default()),
            evicted,
            ttl,
            max_entries,
        }
    }

    fn drain_evicted(&self, index: &mut ListingPrefixIndex) {
        let batch =
            std::mem::take(&mut *self.evicted.lock().unwrap_or_else(PoisonError::into_inner));
        for (key, version) in batch {
            if let Some(tree) = index.scopes.get_mut(&key.table)
                && tree.get(key.path.as_ref()) == Some(&version)
            {
                tree.remove(key.path.as_ref());
                if tree.is_empty() {
                    index.scopes.remove(&key.table);
                }
            }
        }
    }

    /// Evicts cached file listings on `object_store_url` (within `session_id` for `memory`
    /// stores, or shared across sessions otherwise), as well as unscoped entries (`table: None`),
    /// whose path is an ancestor of, equal to, or a descendant of `prefix`, in O(depth + matches).
    pub fn invalidate_prefix(
        &self,
        object_store_url: &ObjectStoreUrl,
        session_id: &str,
        prefix: &Path,
    ) {
        let scoped = Some(crate::scope::listing_cache_scope(
            object_store_url,
            session_id,
        ));
        {
            let index = self.index.read().unwrap_or_else(PoisonError::into_inner);
            let has_scoped = index
                .scopes
                .get(&scoped)
                .is_some_and(|tree| ListingPrefixIndex::has_prefix_match(tree, prefix));
            let has_unscoped = index
                .scopes
                .get(&None)
                .is_some_and(|tree| ListingPrefixIndex::has_prefix_match(tree, prefix));
            if !has_scoped && !has_unscoped {
                return;
            }
        }
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        self.drain_evicted(&mut index);
        let mut keys = index.take_scope_prefix_matches(&scoped, prefix);
        keys.extend(index.take_scope_prefix_matches(&None, prefix));
        for key in keys {
            self.objects.invalidate(&key);
        }
        self.drain_evicted(&mut index);
    }
}

impl SessionExtension for MokaFileListingCache {
    fn name() -> &'static str {
        Self::NAME
    }
}

impl DataFusionCache<TableScopedPath, CachedFileList> for MokaFileListingCache {
    fn get(&self, k: &TableScopedPath) -> Option<CachedFileList> {
        self.objects.get(k).map(|entry| entry.value)
    }

    fn put(&self, key: &TableScopedPath, value: CachedFileList) -> Option<CachedFileList> {
        if self.max_entries == Some(0) {
            return None;
        }
        let size_bytes = value.size();
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        self.drain_evicted(&mut index);
        let previous = self.objects.get(key).map(|entry| entry.value);
        index.next_version = index.next_version.wrapping_add(1);
        let version = index.next_version;
        self.objects.insert(
            key.clone(),
            CachedEntry {
                value,
                size_bytes,
                version,
            },
        );
        index
            .scopes
            .entry(key.table.clone())
            .or_default()
            .insert(PathKey(key.path.clone()), version);
        self.drain_evicted(&mut index);
        previous
    }

    fn remove(&self, k: &TableScopedPath) -> Option<CachedFileList> {
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        self.drain_evicted(&mut index);
        let previous = self.objects.remove(k).map(|entry| entry.value);
        if let Some(tree) = index.scopes.get_mut(&k.table) {
            tree.remove(k.path.as_ref());
            if tree.is_empty() {
                index.scopes.remove(&k.table);
            }
        }
        self.drain_evicted(&mut index);
        previous
    }

    fn contains_key(&self, k: &TableScopedPath) -> bool {
        self.objects.contains_key(k)
    }

    fn len(&self) -> usize {
        self.objects.entry_count() as usize
    }

    fn clear(&self) {
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        self.objects.invalidate_all();
        let scopes = std::mem::take(&mut index.scopes);
        for (table, tree) in scopes {
            for path in tree.into_keys() {
                self.objects.invalidate(&TableScopedPath {
                    table: table.clone(),
                    path: path.0,
                });
            }
        }
        self.evicted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn name(&self) -> String {
        Self::NAME.to_string()
    }

    fn cache_limit(&self) -> usize {
        self.max_entries
            .map(|limit| limit as usize)
            .unwrap_or(usize::MAX)
    }

    fn cache_ttl(&self) -> Option<Duration> {
        self.ttl
    }

    fn update_cache_limit(&self, _limit: usize) {
        // TODO: support dynamic update of cache limit
    }

    fn update_cache_ttl(&self, _ttl: Option<Duration>) {
        // TODO: support dynamic update of cache ttl
    }

    fn list_entries(&self) -> HashMap<TableScopedPath, CacheEntryInfo<CachedFileList>> {
        self.objects
            .iter()
            .map(|(table_scoped_path, entry)| {
                (
                    (*table_scoped_path).clone(),
                    CacheEntryInfo {
                        size_bytes: entry.size_bytes,
                        value: entry.value,
                        hits: 0,
                        expires: None,
                    },
                )
            })
            .collect()
    }

    fn drop_table_entries(&self, table_ref: &TableReference) -> Result<()> {
        let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
        self.drain_evicted(&mut index);
        let scope = Some(table_ref.clone());
        if let Some(tree) = index.scopes.remove(&scope) {
            for path in tree.into_keys() {
                self.objects.invalidate(&TableScopedPath {
                    table: scope.clone(),
                    path: path.0,
                });
            }
        }
        self.drain_evicted(&mut index);
        Ok(())
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use datafusion::datasource::listing::ListingTableUrl;
    use object_store::ObjectMeta;

    use super::*;
    use crate::scope::listing_table_ref;

    fn indexed_entry_count(cache: &MokaFileListingCache) -> usize {
        let mut index = cache.index.write().unwrap_or_else(PoisonError::into_inner);
        cache.drain_evicted(&mut index);
        index.scopes.values().map(BTreeMap::len).sum()
    }

    #[test]
    fn test_file_listing_cache() {
        let meta = ObjectMeta {
            location: Path::from("test"),
            last_modified: DateTime::parse_from_rfc3339("2022-09-27T22:36:00+02:00")
                .unwrap()
                .into(),
            size: 1024,
            e_tag: None,
            version: None,
        };

        let cache = MokaFileListingCache::new(None, None);
        let key = TableScopedPath {
            table: None,
            path: meta.location.clone(),
        };
        assert!(cache.get(&key).is_none());

        cache.put(&key, CachedFileList::new(vec![meta.clone()]));
        assert_eq!(
            cache.get(&key).unwrap().files.first().unwrap().clone(),
            meta.clone()
        );
    }

    #[test]
    fn test_file_listing_cache_list_entries_reports_cached_size_and_value() {
        let meta = ObjectMeta {
            location: Path::from("warehouse/table/part-0.parquet"),
            last_modified: DateTime::parse_from_rfc3339("2022-09-27T22:36:00+02:00")
                .unwrap()
                .into(),
            size: 2048,
            e_tag: Some("etag-1".to_string()),
            version: None,
        };
        let cached = CachedFileList::new(vec![meta.clone()]);
        let expected_size = cached.size();

        let cache = MokaFileListingCache::new(None, None);
        let key = TableScopedPath {
            table: Some(TableReference::bare("s3://bucket-a")),
            path: Path::from("warehouse/table"),
        };
        assert!(cache.put(&key, cached).is_none());

        let entries = cache.list_entries();
        assert_eq!(entries.len(), 1);
        let entry = entries.get(&key).unwrap();
        assert_eq!(entry.size_bytes, expected_size);
        assert_eq!(entry.value.files.as_ref(), &[meta]);

        let updated = CachedFileList::new(vec![]);
        let updated_size = updated.size();
        let previous = cache.put(&key, updated).unwrap();
        assert_eq!(previous.files.len(), 1);

        let entries = cache.list_entries();
        let entry = entries.get(&key).unwrap();
        assert_eq!(entry.size_bytes, updated_size);
        assert!(entry.value.files.is_empty());

        let removed = cache.remove(&key).unwrap();
        assert!(removed.files.is_empty());
        assert!(cache.list_entries().is_empty());
        assert_eq!(indexed_entry_count(&cache), 0);
    }

    #[test]
    fn test_invalidate_prefix_handles_hierarchy_siblings_encoding_and_scopes() -> Result<()> {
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

        // Ancestors, exact, descendants, and tricky ASCII siblings (`_`, `-`, `.`, `0`).
        let root_s3 = put("s3://bucket-a", "s1", &Path::default())?;
        let parent = put("s3://bucket-a", "s1", &Path::from("warehouse/table"))?;
        let exact = put("s3://bucket-a", "s1", &Path::from("warehouse/table/p=1"))?;
        let child = put(
            "s3://bucket-a",
            "s1",
            &Path::from("warehouse/table/p=1/part-0.parquet"),
        )?;
        let sibling_p10 = put("s3://bucket-a", "s1", &Path::from("warehouse/table/p=10"))?;
        let sibling_under = put("s3://bucket-a", "s1", &Path::from("warehouse/table_other"))?;
        let sibling_dash = put("s3://bucket-a", "s1", &Path::from("warehouse/table-2"))?;
        let sibling_dot = put("s3://bucket-a", "s1", &Path::from("warehouse/table.bak"))?;
        let other_bucket = put("s3://bucket-b", "s1", &Path::from("warehouse/table/p=1"))?;
        let unscoped_match = put_unscoped(&Path::from("warehouse/table/p=1/sub"));
        let unscoped_sibling = put_unscoped(&Path::from("warehouse/table/p=10"));

        cache.invalidate_prefix(&s3_a, "s2", &Path::from("warehouse/table/p=1"));
        assert!(!cache.contains_key(&root_s3));
        assert!(!cache.contains_key(&parent));
        assert!(!cache.contains_key(&exact));
        assert!(!cache.contains_key(&child));
        assert!(!cache.contains_key(&unscoped_match));
        assert!(cache.contains_key(&sibling_p10));
        assert!(cache.contains_key(&sibling_under));
        assert!(cache.contains_key(&sibling_dash));
        assert!(cache.contains_key(&sibling_dot));
        assert!(cache.contains_key(&other_bucket));
        assert!(cache.contains_key(&unscoped_sibling));

        // Overwriting `warehouse/table` evicts `p=10` and unscoped `p=10`, sparing all
        // `table_other` / `table-2` / `table.bak` siblings and other buckets.
        cache.invalidate_prefix(&s3_a, "s1", &Path::from("warehouse/table"));
        assert!(!cache.contains_key(&sibling_p10));
        assert!(!cache.contains_key(&unscoped_sibling));
        assert!(cache.contains_key(&sibling_under));
        assert!(cache.contains_key(&sibling_dash));
        assert!(cache.contains_key(&sibling_dot));
        assert!(cache.contains_key(&other_bucket));

        // Percent-encoded slash segment (`p=a%2Fb`) must not double-encode or collide.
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
        cache.invalidate_prefix(&s3_a, "s1", &slash_path);
        assert!(!cache.contains_key(&slash_parent));
        assert!(!cache.contains_key(&slash_exact));
        assert!(!cache.contains_key(&slash_child));
        assert!(cache.contains_key(&slash_sibling));

        // Root `""` invalidation evicts all entries in `s3://bucket-a` while sparing other buckets.
        cache.invalidate_prefix(&s3_a, "s1", &Path::default());
        assert!(!cache.contains_key(&sibling_under));
        assert!(!cache.contains_key(&sibling_dash));
        assert!(!cache.contains_key(&sibling_dot));
        assert!(!cache.contains_key(&slash_sibling));
        assert!(cache.contains_key(&other_bucket));

        // Memory-store invalidation isolates sessions while evicting unscoped entries.
        let mem_s1 = put("memory://", "s1", &Path::from("warehouse/table"))?;
        let mem_s2 = put("memory://", "s2", &Path::from("warehouse/table"))?;
        let unscoped_mem = put_unscoped(&Path::from("warehouse/table/p=2"));
        cache.invalidate_prefix(&memory, "s1", &Path::from("warehouse/table"));
        assert!(!cache.contains_key(&mem_s1));
        assert!(!cache.contains_key(&unscoped_mem));
        assert!(cache.contains_key(&mem_s2));

        // Non-matching fast path leaves remaining entries intact.
        cache.invalidate_prefix(&s3_a, "s1", &Path::from("nonexistent/prefix"));
        assert!(cache.contains_key(&other_bucket));
        assert!(cache.contains_key(&mem_s2));
        assert_eq!(indexed_entry_count(&cache), 2);
        Ok(())
    }

    #[test]
    fn test_zero_capacity_cache_does_not_leak_index() {
        let cache = MokaFileListingCache::new(None, Some(0));
        let key = TableScopedPath {
            table: Some(TableReference::bare("s3://bucket-a")),
            path: Path::from("warehouse/table"),
        };
        assert!(cache.put(&key, CachedFileList::new(vec![])).is_none());
        assert!(!cache.contains_key(&key));
        assert_eq!(indexed_entry_count(&cache), 0);
        let url = ObjectStoreUrl::parse("s3://bucket-a").unwrap();
        cache.invalidate_prefix(&url, "s1", &Path::from("warehouse/table"));
        assert_eq!(indexed_entry_count(&cache), 0);
    }

    #[test]
    fn test_capacity_eviction_drains_index_via_listener() {
        let cache = MokaFileListingCache::new(None, Some(2));
        let scope = Some(TableReference::bare("s3://bucket-a"));
        for i in 0..20 {
            let key = TableScopedPath {
                table: scope.clone(),
                path: Path::from(format!("warehouse/table_{i}")),
            };
            cache.put(&key, CachedFileList::new(vec![]));
        }
        cache.objects.run_pending_tasks();
        assert!(cache.list_entries().len() <= 2);
        assert_eq!(indexed_entry_count(&cache), cache.list_entries().len());
    }

    #[test]
    fn test_clear_and_drop_table_entries_keep_index_consistent() -> Result<()> {
        let cache = MokaFileListingCache::new(None, None);
        let scope_a = listing_table_ref(&ListingTableUrl::parse("s3://bucket-a/")?, "s1");
        let scope_b = listing_table_ref(&ListingTableUrl::parse("s3://bucket-b/")?, "s1");
        let key_a = TableScopedPath {
            table: Some(scope_a.clone()),
            path: Path::from("warehouse/t1"),
        };
        let key_b = TableScopedPath {
            table: Some(scope_b.clone()),
            path: Path::from("warehouse/t1"),
        };
        cache.put(&key_a, CachedFileList::new(vec![]));
        cache.put(&key_b, CachedFileList::new(vec![]));
        assert_eq!(indexed_entry_count(&cache), 2);

        cache.drop_table_entries(&scope_a)?;
        assert!(!cache.contains_key(&key_a));
        assert!(cache.contains_key(&key_b));
        assert_eq!(indexed_entry_count(&cache), 1);

        // `clear()` must immediately evict all entries even within the same tick,
        // and subsequent `put` + `invalidate_prefix` must work cleanly.
        cache.clear();
        assert!(!cache.contains_key(&key_b));
        assert!(cache.list_entries().is_empty());
        assert_eq!(indexed_entry_count(&cache), 0);

        cache.put(&key_a, CachedFileList::new(vec![]));
        assert!(cache.contains_key(&key_a));
        assert_eq!(indexed_entry_count(&cache), 1);
        cache.invalidate_prefix(
            &ObjectStoreUrl::parse("s3://bucket-a")?,
            "s1",
            &Path::from("warehouse/t1"),
        );
        assert!(!cache.contains_key(&key_a));
        assert_eq!(indexed_entry_count(&cache), 0);
        Ok(())
    }

    #[test]
    fn test_concurrent_operations_are_deadlock_free_and_consistent() {
        let cache = Arc::new(MokaFileListingCache::new(None, Some(64)));
        let url = ObjectStoreUrl::parse("s3://bucket-a").unwrap();
        let listing = ListingTableUrl::parse("s3://bucket-a/").unwrap();
        let scope = Some(listing_table_ref(&listing, "s1"));

        let mut handles = Vec::new();
        for tid in 0..8 {
            let cache = Arc::clone(&cache);
            let url = url.clone();
            let scope = scope.clone();
            handles.push(std::thread::spawn(move || {
                for iter in 0..200 {
                    let path = Path::from(format!("warehouse/t{}/p={}", iter % 16, tid % 4));
                    let key = TableScopedPath {
                        table: scope.clone(),
                        path: path.clone(),
                    };
                    match (tid + iter) % 5 {
                        0 => {
                            cache.put(&key, CachedFileList::new(vec![]));
                        }
                        1 => {
                            let _ = cache.get(&key);
                        }
                        2 => {
                            cache.invalidate_prefix(
                                &url,
                                "s1",
                                &Path::from(format!("warehouse/t{}", iter % 16)),
                            );
                        }
                        3 => {
                            let _ = cache.remove(&key);
                        }
                        _ => {
                            if iter % 50 == 0 {
                                cache.clear();
                            } else {
                                cache.put(&key, CachedFileList::new(vec![]));
                            }
                        }
                    }
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        cache.objects.run_pending_tasks();
        assert_eq!(indexed_entry_count(&cache), cache.list_entries().len());
    }
}
