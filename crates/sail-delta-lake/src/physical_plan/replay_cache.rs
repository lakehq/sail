// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::{TryStreamExt, stream};
use moka::sync::Cache;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::DeltaMetadataStatsExec;
use crate::logical::table_source::DeltaTableSource;
use crate::snapshot::cache::replay_matches_snapshot;
use crate::table::DeltaSnapshot;

// The snapshot cache already validates credentials, table identity, version and
// log fingerprints. A Weak keeps the allocation address unique without retaining
// the snapshot's contents. Different projections need different parsed statistics.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct Key {
    snapshot: usize,
    schema: SchemaRef,
}

#[derive(Debug)]
struct Batches {
    _snapshot: Weak<DeltaSnapshot>,
    partitions: Vec<Vec<RecordBatch>>,
    bytes: u32,
}

/// Local, session-scoped cache of fully replayed files before predicate filtering.
#[derive(Debug)]
pub struct DeltaReplayCache {
    entries: Cache<Key, Arc<Batches>>,
    // Bound all in-flight fills together, separately from resident cache entries.
    staging: Arc<Semaphore>,
}

impl DeltaReplayCache {
    pub fn new(ttl: Option<u64>) -> Self {
        // Limit resident batches and concurrent fills to 256 MiB each per local session.
        Self::with_capacity(256 * 1024 * 1024, ttl)
    }

    fn with_capacity(max_bytes: u64, ttl: Option<u64>) -> Self {
        let mut builder = Cache::builder()
            .eviction_policy(moka::policy::EvictionPolicy::lru())
            .max_capacity(max_bytes)
            .weigher(|_: &Key, value: &Arc<Batches>| value.bytes);
        if let Some(seconds) = ttl {
            builder = builder.time_to_live(Duration::from_secs(seconds));
        }
        Self {
            entries: builder.build(),
            staging: Arc::new(Semaphore::new(
                max_bytes.min(Semaphore::MAX_PERMITS as u64) as usize
            )),
        }
    }

    pub(super) fn plan(
        self: &Arc<Self>,
        source: &DeltaTableSource,
        mut stats: DeltaMetadataStatsExec,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let snapshot = Arc::downgrade(source.snapshot());
        let key = Key {
            snapshot: snapshot.as_ptr() as usize,
            schema: stats.schema(),
        };
        if let Some(hit) = self.entries.get(&key) {
            log::debug!("Delta replay batch cache HIT");
            return Ok(MemorySourceConfig::try_new_exec(
                &hit.partitions,
                key.schema,
                None,
            )?);
        }
        stats.fill = Some(Arc::new(ReplayFill {
            cache: Arc::clone(self),
            key,
            snapshot,
            store: source.log_store().object_store(None),
            pending: Mutex::new(Some(Pending::default())),
        }));
        Ok(Arc::new(stats))
    }
}

#[derive(Debug, Default)]
struct Pending {
    partitions: Vec<Option<Vec<RecordBatch>>>,
    finished: usize,
    permits: Vec<OwnedSemaphorePermit>,
    bytes: u32,
}

#[derive(Debug)]
pub(super) struct ReplayFill {
    cache: Arc<DeltaReplayCache>,
    key: Key,
    snapshot: Weak<DeltaSnapshot>,
    store: Arc<dyn object_store::ObjectStore>,
    pending: Mutex<Option<Pending>>,
}

struct PartitionGuard(Option<Arc<ReplayFill>>);

impl Drop for PartitionGuard {
    fn drop(&mut self) {
        if let Some(fill) = self.0.take()
            && let Ok(mut pending) = fill.pending.lock()
        {
            *pending = None;
        }
    }
}

impl ReplayFill {
    pub(super) fn fresh(&self) -> Arc<Self> {
        Arc::new(Self {
            cache: Arc::clone(&self.cache),
            key: self.key.clone(),
            snapshot: self.snapshot.clone(),
            store: Arc::clone(&self.store),
            pending: Mutex::new(Some(Pending::default())),
        })
    }

    // Only publish after every partition has been drained to EOF. Cancellation,
    // LIMIT and stream errors must never turn a prefix into a complete snapshot.
    pub(super) fn wrap(
        self: &Arc<Self>,
        context: Arc<TaskContext>,
        partition: usize,
        count: usize,
        input: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        if !self.start(partition, count) {
            return input;
        }
        let schema = input.schema();
        let guard = PartitionGuard(Some(Arc::clone(self)));
        let stream = stream::try_unfold(
            (input, guard, context),
            move |(mut input, mut guard, context)| async move {
                let batch = input.try_next().await?;
                if let Some(fill) = &guard.0
                    && let Some(state) = fill.observe(partition, batch.as_ref())
                    && let Some(snapshot) = fill.snapshot.upgrade()
                    && replay_matches_snapshot(context.as_ref(), Arc::clone(&fill.store), &snapshot)
                        .await
                {
                    let value = Batches {
                        _snapshot: fill.snapshot.clone(),
                        partitions: state.partitions.into_iter().flatten().collect(),
                        bytes: state.bytes.max(1024),
                    };
                    fill.cache.entries.insert(fill.key.clone(), Arc::new(value));
                    fill.cache.entries.run_pending_tasks();
                }
                if batch.is_none() {
                    guard.0 = None;
                }
                Ok(batch.map(|batch| (batch, (input, guard, context))))
            },
        );
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }

    fn start(&self, partition: usize, count: usize) -> bool {
        let Ok(mut pending) = self.pending.lock() else {
            return false;
        };
        let Some(state) = pending.as_mut() else {
            return false;
        };
        if state.partitions.is_empty() {
            state.partitions.resize_with(count, || None);
        }
        // Never combine a retry with a partially consumed partition.
        if state.partitions.len() != count
            || partition >= count
            || state.partitions[partition].is_some()
        {
            *pending = None;
            return false;
        }
        state.partitions[partition] = Some(Vec::new());
        true
    }

    fn observe(&self, partition: usize, batch: Option<&RecordBatch>) -> Option<Pending> {
        let mut pending = self.pending.lock().ok()?;
        let state = pending.as_mut()?;
        if let Some(batch) = batch {
            if !state.push(&self.cache.staging, partition, batch) {
                *pending = None;
            }
            return None;
        }
        state.finished += 1;
        if state.finished == state.partitions.len() {
            pending.take()
        } else {
            None
        }
    }
}

impl Pending {
    fn push(&mut self, staging: &Arc<Semaphore>, partition: usize, batch: &RecordBatch) -> bool {
        let Ok(bytes) = u32::try_from(batch.get_array_memory_size()) else {
            return false;
        };
        let Some(total) = self.bytes.checked_add(bytes) else {
            return false;
        };
        let Ok(permit) = Arc::clone(staging).try_acquire_many_owned(bytes) else {
            return false;
        };
        let Some(batches) = &mut self.partitions[partition] else {
            return false;
        };
        self.permits.push(permit);
        self.bytes = total;
        batches.push(batch.clone());
        true
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_plan::memory::MemoryStream;

    use super::*;

    fn key(snapshot: usize) -> Key {
        Key {
            snapshot,
            schema: Arc::new(Schema::empty()),
        }
    }

    #[test]
    fn growing_snapshot_can_evict_a_smaller_entry() {
        let cache = DeltaReplayCache::with_capacity(100, None);
        for (id, bytes) in [(1, 60), (2, 70)] {
            cache.entries.insert(
                key(id),
                Arc::new(Batches {
                    _snapshot: Weak::new(),
                    partitions: vec![],
                    bytes,
                }),
            );
            cache.entries.run_pending_tasks();
        }
        assert!(!cache.entries.contains_key(&key(1)));
        assert!(cache.entries.contains_key(&key(2)));
    }

    #[tokio::test]
    async fn partial_fills_share_a_budget_and_release_it_on_cancellation() -> Result<()> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1])) as datafusion::arrow::array::ArrayRef,
        )])?;
        let bytes = batch.get_array_memory_size();
        let cache = Arc::new(DeltaReplayCache::with_capacity(bytes as u64, None));
        let fill = Arc::new(ReplayFill {
            cache: Arc::clone(&cache),
            key: key(1),
            snapshot: Weak::new(),
            store: Arc::new(object_store::memory::InMemory::new()),
            pending: Mutex::new(Some(Pending::default())),
        });
        let input = || MemoryStream::try_new(vec![batch.clone()], batch.schema(), None);
        let mut first = fill.wrap(Arc::new(TaskContext::default()), 0, 2, Box::pin(input()?));
        assert_eq!(first.try_next().await?, Some(batch.clone()));
        assert_eq!(cache.staging.available_permits(), 0);
        let other = fill.fresh();
        let mut second = other.wrap(Arc::new(TaskContext::default()), 0, 2, Box::pin(input()?));
        assert_eq!(second.try_next().await?, Some(batch.clone()));
        assert!(!other.start(1, 2));
        drop(first);
        assert_eq!(cache.staging.available_permits(), bytes);
        assert!(!fill.start(1, 2));
        assert!(!cache.entries.contains_key(&key(1)));
        Ok(())
    }
}
