// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileList;
use datafusion::execution::cache::{
    Cache as DataFusionCache, CacheEntryInfo, CacheValue, TableScopedPath,
};
use log::debug;
use moka::sync::Cache;

#[derive(Clone)]
struct CachedEntry {
    value: CachedFileList,
    size_bytes: usize,
}

pub struct MokaFileListingCache {
    objects: Cache<TableScopedPath, CachedEntry>,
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
            ttl,
            max_entries,
        }
    }
}

impl DataFusionCache<TableScopedPath, CachedFileList> for MokaFileListingCache {
    fn get(&self, k: &TableScopedPath) -> Option<CachedFileList> {
        self.objects.get(k).map(|entry| entry.value)
    }

    fn put(&self, key: &TableScopedPath, value: CachedFileList) -> Option<CachedFileList> {
        let previous = self.objects.get(key).map(|entry| entry.value);
        let size_bytes = value.size();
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
        self.objects.invalidate_all()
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
        let keys_to_drop: Vec<TableScopedPath> = self
            .objects
            .iter()
            .filter_map(|(key, _)| {
                (key.table.as_ref() == Some(table_ref)).then_some((*key).clone())
            })
            .collect();

        for key in keys_to_drop {
            self.objects.invalidate(&key);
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

    #[test]
    fn test_file_listing_cache() {
        let meta = ObjectMeta {
            location: object_store::path::Path::from("test"),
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
            location: object_store::path::Path::from("warehouse/table/part-0.parquet"),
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
            path: object_store::path::Path::from("warehouse/table"),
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
}
