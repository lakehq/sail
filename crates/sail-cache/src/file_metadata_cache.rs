// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use datafusion::common::{HashMap, Result, TableReference};
use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion::execution::cache::{Cache as DataFusionCache, CacheEntryInfo, CacheValue};
use log::debug;
use moka::notification::RemovalCause;
use moka::ops::compute::{CompResult, Op};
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
        let mut previous = None;
        let mut replaced = false;
        self.metadata.entry_by_ref(key).and_upsert_with(|current| {
            if self.size_limit.is_some() {
                // Never change an admitted entry's weight in place. A removal
                // can otherwise subtract its new weight before Moka applies the
                // update. A miss can still hide an expired or invalidated entry.
                replaced = match current.as_ref() {
                    Some(entry) if entry.value().bytes == bytes => true,
                    _ => self.metadata.remove(key).is_some(),
                };
            }
            previous = current.map(|entry| entry.into_value().value);
            MetadataEntry { value, bytes }
        });
        if let Some(limit) = self.size_limit {
            // Pending read and write records can still hold the old value.
            if replaced {
                self.metadata.run_pending_tasks();
            }
            // With a listener, Moka can time out mid-eviction. Keep draining
            // while making progress, without waiting on concurrent writers.
            let mut bytes = self.usage.bytes.load(Ordering::Relaxed) as u64;
            while bytes > limit {
                self.metadata.run_pending_tasks();
                let remaining = self.usage.bytes.load(Ordering::Relaxed) as u64;
                if remaining >= bytes {
                    break;
                }
                bytes = remaining;
            }
        }
        previous
    }

    fn remove(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        // Serialize removals with upserts for this key.
        let result = self
            .metadata
            .entry_by_ref(key)
            .and_compute_with(|_| Op::Remove);
        match result {
            CompResult::Removed(entry) => {
                // The pending removal itself retains the removed value.
                if self.size_limit.is_some() {
                    self.metadata.run_pending_tasks();
                }
                Some(entry.into_value().value)
            }
            _ => None,
        }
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
        // Pending records retain old values even after the listener runs.
        assert_eq!(cache.metadata.weighted_size(), 4);
        cache.put(&b, entry("b", "56"));
        assert_eq!(usage(), (2, 1));
        assert!(!cache.contains_key(&a));
        assert!(cache.contains_key(&b));
        cache.put(&b, entry("b", "oversized"));
        assert!(!cache.contains_key(&b));
        assert_eq!(usage(), (0, 0));
        assert_eq!(cache.metadata.weighted_size(), 0);
        cache.put(&a, entry("a", "123"));
        cache.clear();
        assert_eq!(usage(), (0, 0));
    }

    #[test]
    fn one_large_entry_evicts_many_small_entries() {
        const LIMIT: usize = 100_000;
        let cache = MokaFileMetadataCache::new(Some(1800), Some(LIMIT as u64));
        let small = entry("small", "x");
        for i in 0..LIMIT {
            cache.put(&Path::from(i.to_string()), small.clone());
        }

        let key = Path::from("large");
        cache.put(&key, entry("large", &"x".repeat(LIMIT)));
        assert_eq!(cache.usage.bytes.load(Ordering::Relaxed), LIMIT as i64);
        assert_eq!(cache.usage.entries.load(Ordering::Relaxed), 1);
        assert!(cache.contains_key(&key));
    }

    #[test]
    fn rejecting_an_entry_after_a_weight_change_preserves_capacity() {
        let cache = MokaFileMetadataCache::new(None, Some(5));
        let a = Path::from("a");
        let b = Path::from("b");
        let c = Path::from("c");
        cache.put(&a, entry("a", "1"));
        cache.put(&b, entry("b", "123"));
        cache.metadata.run_pending_tasks();

        cache.put(&a, entry("a", "12"));
        cache.put(&a, entry("a", "oversized"));
        cache.put(&c, entry("c", "123"));
        assert_eq!(cache.usage.bytes.load(Ordering::Relaxed), 3);
        assert!(!cache.contains_key(&b));
        assert!(cache.contains_key(&c));
    }

    #[test]
    fn refreshing_an_expired_entry_preserves_capacity() {
        let cache = MokaFileMetadataCache::new(Some(1800), Some(10));
        let a = Path::from("a");
        let b = Path::from("b");
        let c = Path::from("c");
        cache.put(&a, entry("a", "1"));
        cache.metadata.run_pending_tasks();

        // As with TTL expiry, the old value is hidden but still admitted.
        cache.metadata.invalidate_all();
        cache.put(&b, entry("b", "1234"));
        assert!(cache.put(&a, entry("a", "12345")).is_none());
        cache.put(&a, entry("a", "123456"));
        cache.put(&c, entry("c", "1234"));
        assert_eq!(cache.usage.bytes.load(Ordering::Relaxed), 10);
        assert!(!cache.contains_key(&b));
        assert!(cache.contains_key(&a));
        assert!(cache.contains_key(&c));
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
