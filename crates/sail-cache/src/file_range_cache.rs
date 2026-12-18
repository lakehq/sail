// SPDX-License-Identifier: Apache-2.0

//! Bounded LRU cache for immutable Parquet byte ranges fetched from object storage.
//!
//! Entries are keyed by `(scoped_path, file_size, last_modified_nanos, e_tag, version, start, end)`
//! so any file modification, session boundary, or vended-credential rotation automatically
//! isolates or invalidates cached ranges.

use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use log::debug;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use object_store::ObjectMeta;
use object_store::path::Path;
use sail_common_datafusion::extension::SessionExtension;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FileRangeCacheKey {
    scoped_path: Path,
    file_size: u64,
    last_modified_nanos: i64,
    e_tag: Option<String>,
    version: Option<String>,
    start: u64,
    end: u64,
}

impl FileRangeCacheKey {
    pub(crate) fn new(scoped_path: &Path, meta: &ObjectMeta, range: &Range<u64>) -> Self {
        Self {
            scoped_path: scoped_path.clone(),
            file_size: meta.size,
            last_modified_nanos: meta.last_modified.timestamp_nanos_opt().unwrap_or_else(|| {
                meta.last_modified
                    .timestamp_millis()
                    .saturating_mul(1_000_000)
            }),
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
            start: range.start,
            end: range.end,
        }
    }
}

#[derive(Debug)]
pub struct MokaFileRangeCache {
    max_entry_size: Option<usize>,
    cache: Cache<FileRangeCacheKey, Bytes>,
}

impl SessionExtension for MokaFileRangeCache {
    fn name() -> &'static str {
        "file range cache"
    }
}

impl MokaFileRangeCache {
    const NAME: &'static str = "MokaFileRangeCache";

    pub fn new(ttl: Option<u64>, size_limit: Option<u64>, max_entry_size: Option<u64>) -> Self {
        let mut builder = Cache::builder().eviction_policy(EvictionPolicy::lru());

        if let Some(ttl) = ttl.map(Duration::from_secs) {
            debug!("Setting TTL for {} to {ttl:?}", Self::NAME);
            builder = builder.time_to_live(ttl);
        }
        if let Some(size_limit) = size_limit {
            debug!(
                "Setting size limit for {} to {size_limit} byte(s)",
                Self::NAME
            );
            builder = builder
                .weigher(|_key: &FileRangeCacheKey, value: &Bytes| -> u32 {
                    u32::try_from(value.len()).unwrap_or(u32::MAX).max(1)
                })
                .max_capacity(size_limit);
        } else {
            debug!("No size limit set for {}", Self::NAME);
        }

        let max_entry_size = max_entry_size.and_then(|v| usize::try_from(v).ok());
        Self {
            max_entry_size,
            cache: builder.build(),
        }
    }

    pub(crate) fn get(&self, key: &FileRangeCacheKey) -> Option<Bytes> {
        self.cache.get(key)
    }

    pub(crate) fn insert(&self, key: FileRangeCacheKey, bytes: Bytes) {
        if self.max_entry_size.is_none_or(|limit| bytes.len() <= limit) {
            // Copy into an independently sized buffer so coalesced/batched reads do not retain
            // a larger backing allocation beyond what the cache weigher accounts for.
            self.cache.insert(key, Bytes::copy_from_slice(&bytes));
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    fn meta_with(e_tag: Option<&str>, version: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from("warehouse/t/part-0.parquet"),
            last_modified: Utc::now(),
            size: 16,
            e_tag: e_tag.map(str::to_string),
            version: version.map(str::to_string),
        }
    }

    #[test]
    fn key_distinguishes_version_and_etag() {
        let path = Path::from("s3://bucket/warehouse/t/part-0.parquet");
        let meta_v1 = meta_with(None, Some("v1"));
        let mut meta_v2 = meta_v1.clone();
        meta_v2.version = Some("v2".to_string());
        let mut meta_etag = meta_v1.clone();
        meta_etag.e_tag = Some("e1".to_string());

        let k1 = FileRangeCacheKey::new(&path, &meta_v1, &(0..4));
        let k2 = FileRangeCacheKey::new(&path, &meta_v2, &(0..4));
        let k3 = FileRangeCacheKey::new(&path, &meta_etag, &(0..4));

        assert_ne!(k1, k2);
        assert_ne!(k1, k3);
        assert_ne!(k2, k3);
    }

    #[test]
    fn zero_byte_entries_have_positive_weight() {
        let cache = MokaFileRangeCache::new(None, Some(2), None);
        let path = Path::from("s3://bucket/warehouse/t/part-0.parquet");
        let meta = meta_with(Some("e1"), None);

        for start in 0..5u64 {
            let key = FileRangeCacheKey::new(&path, &meta, &(start..start));
            cache.insert(key, Bytes::new());
        }
        cache.cache.run_pending_tasks();
        assert!(cache.cache.weighted_size() <= 2);
        assert!(cache.cache.entry_count() <= 2);
    }
}
