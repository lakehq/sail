// SPDX-License-Identifier: Apache-2.0

use std::sync::RwLock;
use std::time::Duration;

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileList;
use datafusion::execution::cache::{
    Cache as DataFusionCache, CacheEntryInfo, CacheValue, TableScopedPath,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use log::debug;
use moka::sync::Cache;
use object_store::path::Path;
use sail_common_datafusion::extension::SessionExtension;

#[derive(Clone)]
struct CachedEntry {
    value: CachedFileList,
    size_bytes: usize,
}

pub struct MokaFileListingCache {
    objects: Cache<TableScopedPath, CachedEntry>,
    /// Synchronizes cache fills with invalidations so an in-flight listing that started before an
    /// invalidation cannot repopulate stale entries afterwards.
    ///
    /// Readers hold the read lock only for the brief in-memory generation check and insertion;
    /// invalidations hold the write lock while bumping the generation and evicting matching keys.
    invalidation: RwLock<u64>,
    ttl: Option<Duration>,
    max_entries: Option<u64>,
}

impl MokaFileListingCache {
    const NAME: &'static str = "MokaFileListingCache";

    pub fn new(ttl: Option<u64>, max_entries: Option<u64>) -> Self {
        let mut builder = Cache::builder();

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
            invalidation: RwLock::new(0),
            ttl,
            max_entries,
        }
    }

    /// Returns the current invalidation generation.
    ///
    /// Callers filling the cache from an asynchronous object-store listing should capture this
    /// value before starting the listing and pass it to [`Self::put_if_generation`] so a stale
    /// in-flight listing does not repopulate the cache after a concurrent invalidation.
    pub fn generation(&self) -> u64 {
        *self.invalidation.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Inserts `value` under `key` only if no invalidation has occurred since
    /// `expected_generation` was captured. Returns `true` if the entry was inserted.
    pub fn put_if_generation(
        &self,
        expected_generation: u64,
        key: &TableScopedPath,
        value: CachedFileList,
    ) -> bool {
        if self.max_entries == Some(0) {
            return false;
        }
        let size_bytes = value.size();
        let generation = self.invalidation.read().unwrap_or_else(|e| e.into_inner());
        if *generation != expected_generation {
            return false;
        }
        self.objects
            .insert(key.clone(), CachedEntry { value, size_bytes });
        true
    }

    /// Evicts cached file listings on each `(object_store_url, prefix)` in `targets` (within
    /// `session_id` for `memory` stores, or shared across sessions otherwise), as well as
    /// unscoped entries (`table: None`), whose path is an ancestor of, equal to, or a descendant
    /// of any target prefix, in a single cache pass.
    pub fn invalidate_prefixes(&self, targets: &[(ObjectStoreUrl, Path)], session_id: &str) {
        match targets {
            [] => {}
            [(url, prefix)] => {
                let base = crate::scope::base_cache_scope_for_session(url, session_id);
                let target_scope = crate::scope::invalidation_scope_key(base.as_ref());
                let mut generation = self.invalidation.write().unwrap_or_else(|e| e.into_inner());
                *generation = generation.wrapping_add(1);
                for (key, _) in self.objects.iter() {
                    if crate::scope::key_matches_prefix(key.as_ref(), target_scope.as_ref(), prefix)
                    {
                        self.objects.invalidate(key.as_ref());
                    }
                }
            }
            _ => {
                let Some(matcher) = crate::scope::ScopedPrefixMatcher::new(targets, session_id)
                else {
                    return;
                };
                let mut generation = self.invalidation.write().unwrap_or_else(|e| e.into_inner());
                *generation = generation.wrapping_add(1);
                for (key, _) in self.objects.iter() {
                    if matcher.matches(key.as_ref()) {
                        self.objects.invalidate(key.as_ref());
                    }
                }
            }
        }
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
        let _generation = self.invalidation.read().unwrap_or_else(|e| e.into_inner());
        let previous = self.objects.get(key).map(|entry| entry.value);
        self.objects
            .insert(key.clone(), CachedEntry { value, size_bytes });
        previous
    }

    fn remove(&self, k: &TableScopedPath) -> Option<CachedFileList> {
        self.objects.remove(k).map(|entry| entry.value)
    }

    fn contains_key(&self, k: &TableScopedPath) -> bool {
        self.objects.contains_key(k)
    }

    fn len(&self) -> usize {
        self.objects.entry_count() as usize
    }

    fn clear(&self) {
        let mut generation = self.invalidation.write().unwrap_or_else(|e| e.into_inner());
        *generation = generation.wrapping_add(1);
        self.objects.invalidate_all();
        // Also evict any entries inserted in the same clock tick that survive `invalidate_all()`.
        for (key, _) in self.objects.iter() {
            self.objects.invalidate(key.as_ref());
        }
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
                    table_scoped_path.as_ref().clone(),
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
        let mut generation = self.invalidation.write().unwrap_or_else(|e| e.into_inner());
        *generation = generation.wrapping_add(1);
        for (key, _) in self.objects.iter() {
            if key.table.as_ref() == Some(table_ref) {
                self.objects.invalidate(key.as_ref());
            }
        }
        Ok(())
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use object_store::ObjectMeta;

    use super::*;
    use crate::scope::base_cache_scope_for_session;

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
    }

    #[test]
    fn test_invalidate_prefixes_handles_hierarchy_siblings_and_scopes() -> Result<()> {
        let cache = MokaFileListingCache::new(None, None);
        let put = |url: Option<&str>, session: &str, path: &str| -> Result<TableScopedPath> {
            let table = url
                .map(|u| {
                    let parsed = ObjectStoreUrl::parse(u)?;
                    Ok::<_, datafusion::error::DataFusionError>(TableReference::bare(
                        base_cache_scope_for_session(&parsed, session).as_ref(),
                    ))
                })
                .transpose()?;
            let key = TableScopedPath {
                table,
                path: Path::from(path),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            Ok(key)
        };

        let s3_a = ObjectStoreUrl::parse("s3://bucket-a")?;
        let memory = ObjectStoreUrl::parse("memory://")?;

        let parent = put(Some("s3://bucket-a"), "s1", "warehouse/table")?;
        let exact = put(Some("s3://bucket-a"), "s1", "warehouse/table/p=1")?;
        let child = put(
            Some("s3://bucket-a"),
            "s1",
            "warehouse/table/p=1/part-0.parquet",
        )?;
        let sibling = put(Some("s3://bucket-a"), "s1", "warehouse/table/p=10")?;
        let other_bucket = put(Some("s3://bucket-b"), "s1", "warehouse/table/p=1")?;
        let unscoped = put(None, "s1", "warehouse/table/p=1/sub")?;
        let mem_s1 = put(Some("memory://"), "s1", "warehouse/table")?;
        let mem_s2 = put(Some("memory://"), "s2", "warehouse/table")?;

        cache.invalidate_prefixes(&[(s3_a.clone(), Path::from("warehouse/table/p=1"))], "s2");
        assert!(!cache.contains_key(&parent));
        assert!(!cache.contains_key(&exact));
        assert!(!cache.contains_key(&child));
        assert!(!cache.contains_key(&unscoped));
        assert!(cache.contains_key(&sibling));
        assert!(cache.contains_key(&other_bucket));

        cache.invalidate_prefixes(
            &[
                (s3_a, Path::default()),
                (memory, Path::from("warehouse/table")),
            ],
            "s1",
        );
        assert!(!cache.contains_key(&sibling));
        assert!(!cache.contains_key(&mem_s1));
        assert!(cache.contains_key(&other_bucket));
        assert!(cache.contains_key(&mem_s2));
        Ok(())
    }

    #[test]
    fn test_zero_capacity_cache_does_not_store_entries() {
        let cache = MokaFileListingCache::new(None, Some(0));
        let key = TableScopedPath {
            table: Some(TableReference::bare("s3://bucket-a")),
            path: Path::from("warehouse/table"),
        };
        assert!(cache.put(&key, CachedFileList::new(vec![])).is_none());
        assert!(!cache.contains_key(&key));
        assert!(cache.list_entries().is_empty());
    }

    #[test]
    fn test_clear_and_drop_table_entries() -> Result<()> {
        let cache = MokaFileListingCache::new(None, None);
        let scope_a = TableReference::bare(
            base_cache_scope_for_session(&ObjectStoreUrl::parse("s3://bucket-a")?, "s1").as_ref(),
        );
        let scope_b = TableReference::bare(
            base_cache_scope_for_session(&ObjectStoreUrl::parse("s3://bucket-b")?, "s1").as_ref(),
        );
        let key_a = TableScopedPath {
            table: Some(scope_a.clone()),
            path: Path::from("warehouse/t1"),
        };
        let key_b = TableScopedPath {
            table: Some(scope_b),
            path: Path::from("warehouse/t1"),
        };
        cache.put(&key_a, CachedFileList::new(vec![]));
        cache.put(&key_b, CachedFileList::new(vec![]));

        cache.drop_table_entries(&scope_a)?;
        assert!(!cache.contains_key(&key_a));
        assert!(cache.contains_key(&key_b));

        // `clear()` must immediately evict all entries even within the same tick.
        cache.clear();
        assert!(!cache.contains_key(&key_b));
        assert!(cache.list_entries().is_empty());
        Ok(())
    }

    #[test]
    fn test_put_if_generation_rejects_stale_fills_after_invalidation() -> Result<()> {
        let cache = MokaFileListingCache::new(None, None);
        let s3 = ObjectStoreUrl::parse("s3://bucket-a")?;
        let scope = TableReference::bare(base_cache_scope_for_session(&s3, "s1").as_ref());
        let key = TableScopedPath {
            table: Some(scope.clone()),
            path: Path::from("warehouse/t"),
        };

        let gen0 = cache.generation();
        assert!(cache.put_if_generation(gen0, &key, CachedFileList::new(vec![])));
        assert!(cache.contains_key(&key));

        // Prefix invalidation bumps the generation and rejects stale fills.
        cache.invalidate_prefixes(&[(s3, Path::from("warehouse/t"))], "s1");
        assert!(!cache.contains_key(&key));
        assert!(!cache.put_if_generation(gen0, &key, CachedFileList::new(vec![])));
        assert!(!cache.contains_key(&key));

        // Fresh generation succeeds, then `drop_table_entries` and `clear` also bump generation.
        let gen1 = cache.generation();
        assert!(cache.put_if_generation(gen1, &key, CachedFileList::new(vec![])));
        cache.drop_table_entries(&scope)?;
        assert!(!cache.put_if_generation(gen1, &key, CachedFileList::new(vec![])));

        let gen2 = cache.generation();
        cache.clear();
        assert!(!cache.put_if_generation(gen2, &key, CachedFileList::new(vec![])));
        assert!(!cache.contains_key(&key));

        // Zero-capacity cache always rejects fills.
        let zero = MokaFileListingCache::new(None, Some(0));
        assert!(!zero.put_if_generation(zero.generation(), &key, CachedFileList::new(vec![])));
        Ok(())
    }

    #[test]
    fn test_invalidate_prefixes_evicts_vended_aliases_and_mixed_case() -> Result<()> {
        let cache = MokaFileListingCache::new(None, None);
        let put_raw = |raw_table: Option<&str>, path: &str| {
            let key = TableScopedPath {
                table: raw_table.map(TableReference::bare),
                path: Path::from(path),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            key
        };

        // Verbatim fill keys (preserving authority case) across ambient, Route, NotIssued, Subtree.
        let ambient_upper = put_raw(Some("s3://MY-BUCKET/"), "warehouse/tbl");
        let vended_route = put_raw(Some("s3://MY-BUCKET/ vended 1:2:7.1"), "warehouse/tbl/p=1");
        let vended_not_issued = put_raw(Some("s3://my-bucket/ vended 1:2:8.0"), "warehouse/tbl");
        let vended_subtree = put_raw(
            Some("s3://MY-BUCKET/ vended 1:2:sub:1.1:7.1,8.0"),
            "warehouse",
        );
        let vended_sibling = put_raw(Some("s3://MY-BUCKET/ vended 1:2:7.1"), "warehouse/other");
        let non_bare = TableScopedPath {
            table: Some(TableReference::partial("s3://my-bucket/", "vended")),
            path: Path::from("warehouse/tbl"),
        };
        cache.put(&non_bare, CachedFileList::new(vec![]));

        // Single-target invalidation via lowercase alias `s3n://my-bucket` evicts all matching
        // ambient and vended entries regardless of authority case, while keeping siblings intact.
        let gen_before = cache.generation();
        cache.invalidate_prefixes(
            &[(
                ObjectStoreUrl::parse("s3n://my-bucket")?,
                Path::from("warehouse/tbl"),
            )],
            "s1",
        );
        assert!(cache.generation() > gen_before);
        assert!(!cache.contains_key(&ambient_upper));
        assert!(!cache.contains_key(&vended_route));
        assert!(!cache.contains_key(&vended_not_issued));
        assert!(!cache.contains_key(&vended_subtree));
        assert!(cache.contains_key(&vended_sibling));
        assert!(cache.contains_key(&non_bare));

        // Single-target cross-scheme + DFS-vs-Blob Azure invalidation evicts `abfs`, `wasb`, and
        // `az` entries on the same account/container while keeping Fabric private links distinct.
        let abfs_dfs_single = put_raw(
            Some("abfs://Cont@Acct.DFS.core.windows.net/ vended 1:1:1.1"),
            "lake/single",
        );
        let wasb_blob_single = put_raw(
            Some("wasb://Cont@Acct.blob.core.windows.net/ vended 1:1:2.0"),
            "lake/single",
        );
        let fabric_plink_blob = put_raw(
            Some("https://workspace.z28.blob.fabric.microsoft.com/"),
            "cont/lake/single",
        );
        cache.invalidate_prefixes(
            &[(
                ObjectStoreUrl::parse("az://cont@acct.blob.core.windows.net")?,
                Path::from("lake/single"),
            )],
            "s1",
        );
        assert!(!cache.contains_key(&abfs_dfs_single));
        assert!(!cache.contains_key(&wasb_blob_single));
        cache.invalidate_prefixes(
            &[(
                ObjectStoreUrl::parse("https://workspace.z28.dfs.fabric.microsoft.com")?,
                Path::from("cont/lake/single"),
            )],
            "s1",
        );
        assert!(cache.contains_key(&fabric_plink_blob));

        // Multi-target invalidation across uppercase alias target vs lowercase fill key, cross-
        // scheme Azure aliases (qualified + container-only + HTTPS Fabric), and case-sensitive
        // per-session `memory://` authorities.
        let s3_lower_fill = put_raw(Some("s3://my-bucket/ vended 2:3:1.1"), "warehouse/other");
        let abfs_fill = put_raw(
            Some("abfs://Cont@Acct.DFS.core.windows.net/ vended 1:1:1.1"),
            "lake/t",
        );
        let wasb_fill = put_raw(
            Some("wasb://Cont@Acct.blob.core.windows.net/ vended 1:1:2.0"),
            "lake/t",
        );
        let azure_cont_fill = put_raw(Some("azure://Cont/"), "lake/c");
        let adl_cont_fill = put_raw(Some("adl://Cont/"), "lake/c");
        let https_fabric_blob = put_raw(
            Some("https://acct.blob.fabric.microsoft.com/"),
            "cont/lake/f",
        );
        let gs_fill = put_raw(Some("gs://Mixed-GCS/ vended 1:1:sub::3.1"), "lake");
        let mem_upper = put_raw(Some("memory://StoreA/ session s1 vended 1:1:1.1"), "lake/t");
        let mem_lower = put_raw(Some("memory://storea/ session s1 vended 1:1:1.1"), "lake/t");
        let mem_other_sess = put_raw(Some("memory://StoreA/ session s2"), "lake/t");

        cache.invalidate_prefixes(
            &[
                (
                    ObjectStoreUrl::parse("s3a://MY-BUCKET")?,
                    Path::from("warehouse/other"),
                ),
                (
                    ObjectStoreUrl::parse("wasbs://cont@acct.blob.core.windows.net")?,
                    Path::from("lake/t"),
                ),
                (ObjectStoreUrl::parse("abfss://cont")?, Path::from("lake/c")),
                (
                    ObjectStoreUrl::parse("https://acct.dfs.fabric.microsoft.com")?,
                    Path::from("cont/lake/f"),
                ),
                (
                    ObjectStoreUrl::parse("gcs://mixed-gcs")?,
                    Path::from("lake/t"),
                ),
                (
                    ObjectStoreUrl::parse("memory://StoreA")?,
                    Path::from("lake/t"),
                ),
            ],
            "s1",
        );
        assert!(!cache.contains_key(&vended_sibling));
        assert!(!cache.contains_key(&s3_lower_fill));
        assert!(!cache.contains_key(&abfs_fill));
        assert!(!cache.contains_key(&wasb_fill));
        assert!(!cache.contains_key(&azure_cont_fill));
        assert!(!cache.contains_key(&adl_cont_fill));
        assert!(!cache.contains_key(&https_fabric_blob));
        assert!(cache.contains_key(&fabric_plink_blob));
        assert!(!cache.contains_key(&gs_fill));
        assert!(!cache.contains_key(&mem_upper));
        assert!(cache.contains_key(&mem_lower));
        assert!(cache.contains_key(&mem_other_sess));
        Ok(())
    }
}
