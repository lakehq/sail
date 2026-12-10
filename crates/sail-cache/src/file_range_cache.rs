// SPDX-License-Identifier: Apache-2.0

//! Bounded LRU cache for immutable Parquet byte ranges fetched from object storage.
//!
//! Entries are keyed by `(scoped_path, file_size, last_modified_nanos, e_tag, start, end)`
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
                    u32::try_from(value.len()).unwrap_or(u32::MAX)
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
