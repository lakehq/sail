// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion::execution::cache::{Cache as DataFusionCache, CacheEntryInfo, CacheValue};
use log::debug;
use moka::notification::RemovalCause;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::path::Path;
use sail_telemetry::metrics::MetricRegistry;
use sail_telemetry::telemetry::global_metrics;

// Moka's weighted_size() may omit a batch of pending writes. Track their weight
// as well, so a handful of large footers cannot sit above capacity indefinitely.
struct CacheUsage {
    bytes: AtomicI64,
    entries: AtomicI64,
    metrics: Option<Arc<MetricRegistry>>,
}

impl CacheUsage {
    fn update(&self, bytes: i64, entries: i64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.entries.fetch_add(entries, Ordering::Relaxed);
        if let Some(metrics) = &self.metrics {
            metrics
                .parquet_file_metadata_cache_bytes
                .adder(bytes)
                .emit();
            metrics
                .parquet_file_metadata_cache_entries
                .adder(entries)
                .emit();
        }
    }

    fn evicted(&self) {
        if let Some(metrics) = &self.metrics {
            metrics
                .parquet_file_metadata_cache_evictions
                .adder(1)
                .emit();
        }
    }
}

impl Drop for CacheUsage {
    fn drop(&mut self) {
        // Moka does not notify removals on cache destruction. Withdraw this
        // cache's remaining contribution from the process-wide counters.
        if let Some(metrics) = &self.metrics {
            metrics
                .parquet_file_metadata_cache_bytes
                .adder(-*self.bytes.get_mut())
                .emit();
            metrics
                .parquet_file_metadata_cache_entries
                .adder(-*self.entries.get_mut())
                .emit();
        }
    }
}

#[derive(Clone)]
struct MetadataEntry {
    value: CachedFileMetadataEntry,
    // Computing this walks the decoded metadata. Do it once, outside Moka's locks.
    bytes: usize,
}

pub struct MokaFileMetadataCache {
    size_limit: Option<u64>,
    ttl: Option<Duration>,
    metadata: Cache<Path, MetadataEntry>,
    usage: Arc<CacheUsage>,
}

impl MokaFileMetadataCache {
    const NAME: &'static str = "MokaFileMetadataCache";

    pub fn new(ttl: Option<u64>, size_limit: Option<u64>) -> Self {
        let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());
        let usage = Arc::new(CacheUsage {
            bytes: AtomicI64::new(0),
            entries: AtomicI64::new(0),
            metrics: global_metrics().map(|manager| manager.registry),
        });
        if let Some(metrics) = &usage.metrics {
            usage.update(0, 0);
            metrics
                .parquet_file_metadata_cache_evictions
                .adder(0)
                .emit();
        }
        if size_limit.is_some() || usage.metrics.is_some() {
            let usage = Arc::clone(&usage);
            builder = builder.eviction_listener(move |_, entry: MetadataEntry, cause| {
                usage.update(-(entry.bytes as i64), -1);
                if cause == RemovalCause::Size {
                    usage.evicted();
                }
            });
        }

        let ttl = ttl.map(Duration::from_secs);
        if let Some(ttl) = ttl {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
            builder = builder.time_to_live(ttl);
        }
        if let Some(size_limit) = size_limit {
            debug!(
                "Setting size limit for {} to {size_limit} byte(s)",
                Self::NAME
            );
            builder = builder
                .weigher(|_: &Path, entry: &MetadataEntry| {
                    u32::try_from(entry.bytes).unwrap_or(u32::MAX)
                })
                .max_capacity(size_limit);
        } else {
            debug!("No size limit set for {}", Self::NAME);
        }

        Self {
            size_limit,
            ttl,
            metadata: builder.build(),
            usage,
        }
    }
}

impl DataFusionCache<Path, CachedFileMetadataEntry> for MokaFileMetadataCache {
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.metadata.get(key).map(|entry| entry.value)
    }

    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        if self.size_limit == Some(0) {
            return None;
        }
        let bytes = if self.size_limit.is_some() || self.usage.metrics.is_some() {
            let bytes = value.file_metadata.memory_size();
            // Moka's weigher is u32. Never truncate a large entry into a small weight.
            if self
                .size_limit
                .is_some_and(|limit| bytes as u64 > limit || bytes > u32::MAX as usize)
            {
                self.usage.evicted();
                return self.remove(key);
            }
            self.usage.update(bytes as i64, 1);
            bytes
        } else {
            0
        };
        let previous = self.get(key);
        self.metadata
            .insert(key.clone(), MetadataEntry { value, bytes });
        if self
            .size_limit
            .is_some_and(|limit| self.usage.bytes.load(Ordering::Relaxed) as u64 > limit)
        {
            self.metadata.run_pending_tasks();
        }
        previous
    }

    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        self.metadata.remove(key).map(|entry| entry.value)
    }

    fn contains_key(&self, key: &Path) -> bool {
        self.metadata.contains_key(key)
    }

    fn len(&self) -> usize {
        self.metadata.entry_count() as usize
    }

    fn clear(&self) {
        self.metadata.invalidate_all();
        self.metadata.run_pending_tasks();
    }

    fn name(&self) -> String {
        Self::NAME.to_string()
    }

    fn cache_limit(&self) -> usize {
        self.size_limit
            .map(|size| size as usize)
            .unwrap_or(usize::MAX)
    }

    fn update_cache_limit(&self, _limit: usize) {
        // TODO: support dynamic update of cache limit
    }

    fn cache_ttl(&self) -> Option<Duration> {
        self.ttl
    }

    fn update_cache_ttl(&self, _ttl: Option<Duration>) {
        // TODO: support dynamic update of cache ttl
    }

    fn drop_table_entries(&self, _table_ref: &TableReference) -> Result<()> {
        Ok(())
    }

    fn list_entries(&self) -> HashMap<Path, CacheEntryInfo<CachedFileMetadataEntry>> {
        self.metadata
            .iter()
            .map(|(path, entry)| {
                (
                    path.as_ref().clone(),
                    CacheEntryInfo {
                        size_bytes: entry.value.size(),
                        value: entry.value,
                        hits: 0,
                        expires: None,
                    },
                )
            })
            .collect()
    }
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use chrono::DateTime;
    use datafusion::execution::cache::cache_manager::FileMetadata;
    use object_store::ObjectMeta;
    use object_store::path::Path;

    use super::*;

    pub struct TestFileMetadata {
        metadata: String,
    }

    impl FileMetadata for TestFileMetadata {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn memory_size(&self) -> usize {
            self.metadata.len()
        }

        fn extra_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    fn entry(path: &str, metadata: &str) -> CachedFileMetadataEntry {
        let object_meta = ObjectMeta {
            location: Path::from(path),
            last_modified: DateTime::parse_from_rfc3339("2025-07-29T12:12:12+00:00")
                .unwrap()
                .into(),
            size: 1024,
            e_tag: None,
            version: None,
        };
        CachedFileMetadataEntry::new(
            object_meta,
            Arc::new(TestFileMetadata {
                metadata: metadata.to_owned(),
            }),
        )
    }

    #[test]
    fn bounded_cache_accounts_for_pending_writes_and_replacements() {
        let cache = MokaFileMetadataCache::new(None, Some(5));
        let a = Path::from("a");
        let b = Path::from("b");
        let usage = || {
            (
                cache.usage.bytes.load(Ordering::Relaxed),
                cache.usage.entries.load(Ordering::Relaxed),
            )
        };
        cache.put(&a, entry("a", "123"));
        cache.put(&a, entry("a", "1234"));
        assert_eq!(usage(), (4, 1));
        cache.put(&b, entry("b", "56"));
        assert_eq!(usage(), (2, 1));
        assert!(!cache.contains_key(&a));
        assert!(cache.contains_key(&b));
        cache.put(&b, entry("b", "oversized"));
        assert!(!cache.contains_key(&b));
        assert_eq!(usage(), (0, 0));
        cache.put(&a, entry("a", "123"));
        cache.clear();
        assert_eq!(usage(), (0, 0));
    }

    #[test]
    fn test_file_metadata_cache() {
        let entry = entry("test", "retrieved_metadata");
        let object_meta = entry.meta.clone();
        let cache = MokaFileMetadataCache::new(None, None);
        assert!(cache.get(&object_meta.location).is_none());

        // put
        cache.put(&object_meta.location, entry.clone());

        // get and contains of a valid entry
        assert!(cache.contains_key(&object_meta.location));
        let value = cache.get(&object_meta.location);
        assert!(value.is_some());
        let cached_entry = value.unwrap();
        assert!(cached_entry.is_valid_for(&object_meta));
        let test_meta = Arc::downcast::<TestFileMetadata>(cached_entry.file_metadata);
        assert!(test_meta.is_ok());
        assert_eq!(test_meta.unwrap().metadata, "retrieved_metadata");

        // different file
        let mut object_meta2 = object_meta.clone();
        object_meta2.location = Path::from("test2");
        assert!(cache.get(&object_meta2.location).is_none());
        assert!(!cache.contains_key(&object_meta2.location));

        // remove
        cache.remove(&object_meta.location);
        assert!(cache.get(&object_meta.location).is_none());
        assert!(!cache.contains_key(&object_meta.location));
    }
}
