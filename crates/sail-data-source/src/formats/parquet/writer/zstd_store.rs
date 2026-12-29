// SPDX-License-Identifier: Apache-2.0

//! Thread-local Zstandard page compression for [`super::encoder::ColumnEncoder`].
//!
//! `parquet-rs` allocates an independent C-heap `ZSTD_CCtx` inside every open
//! `ArrowColumnWriter` using `Compression::ZSTD(_)`. Across wide or multi-file
//! writes, thousands of simultaneously open leaf writers retain gigabytes of
//! duplicate compressor workspaces (`~0.73 MiB` per leaf at default level 3 and
//! `18–642 MiB` per leaf at levels `19..=22`).
//!
//! [`ZstdPageStoreFactory`] strips `Compression::ZSTD(level)` leaves to
//! `Compression::UNCOMPRESSED` on the `ArrowWriterOptions` copy of
//! `WriterProperties`, compresses finished pages in [`ZstdPageStore::put`]
//! through one `thread_local!` `zstd::zstd_safe::CCtx<'static>` per worker
//! thread (retaining contexts and scratch buffers up to `2 MiB` per thread and
//! pooling larger ones across active write tasks until those tasks finish), and
//! splices finalized chunks into [`SerializedRowGroupWriter::append_column`].
//! Note that C `libzstd` produces bit-identical frames across `CCtx` reuse at
//! levels `<= 4` (including default level `3`) and `13..=22`, while levels
//! `5..=12` advance `ms->hashSalt` across frames on a reused `CCtx` (producing
//! equally valid lossless RFC-8878 frames and identical Parquet metadata).
// TODO(apache/arrow-rs#12250): Remove ZstdPageStore once upstream parquet-rs shares ZSTD_CCtx per thread.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, PoisonError, TryLockError, Weak};

use bytes::Bytes;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::parquet::arrow::ArrowSchemaConverter;
use datafusion::parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowLeafColumn, ArrowRowGroupWriterFactory,
    ArrowWriterOptions, InMemoryPageStore, PageKey, PageStore, PageStoreArgs, PageStoreFactory,
};
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::column::writer::ColumnCloseResult;
use datafusion::parquet::errors::{ParquetError, Result};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::reader::{ChunkReader, Length};
use datafusion::parquet::file::writer::SerializedRowGroupWriter;
use zstd::zstd_safe::{self, CCtx, CParameter, ResetDirective};

/// Upper bound on the C-heap size of a cached thread-local `ZSTD_CCtx` or
/// scratch output buffer. Contexts for higher levels (e.g. `>= 4` on `> 256 KiB`
/// pages, `>= 6` on `> 128 KiB`, `>= 12` on `> 64 KiB`) or multi-MiB pages
/// route directly to core-affine per-thread slots in [`ZstdContextPool`] while
/// active, then drain when active tasks using them end (or drop immediately
/// when compressing without a lease).
const MAX_CACHED_ZSTD_BYTES: usize = 2 * 1024 * 1024;

/// Conservative predicate for whether compressing `src_len` bytes at `level`
/// can allocate a `ZSTD_CCtx` or scratch buffer larger than [`MAX_CACHED_ZSTD_BYTES`].
///
/// Mirrors `libzstd`'s `ZSTD_defaultCParameters` source-size tiers so default
/// `zstd(<= 3)` and small-page writes (`<= 64 KiB` at any level) stay on the
/// lock-free thread-local fast path and never contend on the oversized pool.
fn may_allocate_oversized(src_len: usize, compress_bound: usize, level: i32) -> bool {
    compress_bound > MAX_CACHED_ZSTD_BYTES
        || (level >= 4 && src_len > 256 * 1024)
        || (level >= 6 && src_len > 128 * 1024)
        || (level >= 12 && src_len > 64 * 1024)
}

/// Maximum nesting depth permitted when skipping unknown or statistics Thrift
/// structs inside a `PageHeader`, matching `parquet-rs`'s `DEFAULT_SKIP_DEPTH`.
const MAX_THRIFT_SKIP_DEPTH: u8 = 64;

#[derive(Default)]
struct CachedZstd {
    cctx: Option<CCtx<'static>>,
    scratch: Vec<u8>,
}

impl CachedZstd {
    fn is_oversized(&self) -> bool {
        self.cctx
            .as_ref()
            .is_some_and(|cctx| cctx.sizeof() > MAX_CACHED_ZSTD_BYTES)
            || self.scratch.capacity() > MAX_CACHED_ZSTD_BYTES
    }

    fn evict_oversized(&mut self) {
        if self
            .cctx
            .as_ref()
            .is_some_and(|cctx| cctx.sizeof() > MAX_CACHED_ZSTD_BYTES)
        {
            self.cctx = None;
        }
        if self.scratch.capacity() > MAX_CACHED_ZSTD_BYTES {
            self.scratch = Vec::new();
        }
    }
}

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

struct OversizedSlot {
    pool: Weak<ZstdContextPool>,
    entry: Mutex<Option<CachedZstd>>,
}

impl Drop for OversizedSlot {
    fn drop(&mut self) {
        // Keep `cached_count` exact if a worker thread exits while its slot
        // still holds a cached oversized context.
        if self
            .entry
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
            && let Some(pool) = self.pool.upgrade()
        {
            pool.cached_count.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

struct ReclaimPermit {
    pool: Weak<ZstdContextPool>,
    count: usize,
}

impl Drop for ReclaimPermit {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.upgrade() {
            pool.reclaiming_count
                .fetch_sub(self.count, Ordering::AcqRel);
        }
    }
}

struct PendingReclaim {
    // Rust drops struct fields in declaration order, ensuring every `ZSTD_CCtx`
    // in `drained` is freed before `_permit` decrements `reclaiming_count`
    // (including when Tokio drops an unexecuted task on runtime shutdown or panic).
    drained: Vec<CachedZstd>,
    _permit: ReclaimPermit,
}

/// Bounded core-affine pool of oversized (`> MAX_CACHED_ZSTD_BYTES`) Zstandard
/// contexts and scratch buffers shared across active writer tasks.
///
/// Each worker thread keeps its own [`OversizedSlot`] in `OVERSIZED_TLS` so
/// steady-state oversized pages reuse a core-affine context without taking a
/// global lock. Cold misses steal from another live slot via the `Weak`
/// registry and migrate the context to the caller's slot. Contexts are retained
/// only while at least one [`ZstdOversizedLease`] is active, and all live slots
/// are detached synchronously once the last active lease drops.
pub(super) struct ZstdContextPool {
    id: u64,
    max_cached: usize,
    active_tasks: AtomicUsize,
    cached_count: AtomicUsize,
    reclaiming_count: AtomicUsize,
    /// Registry of live per-thread slots, touched only on cold first-use per
    /// thread, cold-miss steal, and final lease drain (never on the hot path).
    slots: Mutex<Vec<Weak<OversizedSlot>>>,
}

impl fmt::Debug for ZstdContextPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZstdContextPool")
            .field("id", &self.id)
            .field("max_cached", &self.max_cached)
            .field("active_tasks", &self.active_tasks.load(Ordering::Relaxed))
            .field("cached", &self.cached_count.load(Ordering::Relaxed))
            .field("reclaiming", &self.reclaiming_count.load(Ordering::Relaxed))
            .finish()
    }
}

impl ZstdContextPool {
    pub(super) fn new(max_cached: usize) -> Self {
        Self {
            id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
            max_cached: max_cached.max(1),
            active_tasks: AtomicUsize::new(0),
            cached_count: AtomicUsize::new(0),
            reclaiming_count: AtomicUsize::new(0),
            slots: Mutex::new(Vec::new()),
        }
    }

    fn try_increment_cached(&self) -> bool {
        let mut count = self.cached_count.load(Ordering::Acquire);
        loop {
            if count >= self.max_cached {
                return false;
            }
            match self.cached_count.compare_exchange_weak(
                count,
                count + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => count = actual,
            }
        }
    }

    fn try_reserve_reclaim(self: &Arc<Self>, count: usize) -> Option<ReclaimPermit> {
        if count == 0 {
            return None;
        }
        let mut current = self.reclaiming_count.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(count)?;
            if next > self.max_cached {
                return None;
            }
            match self.reclaiming_count.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(ReclaimPermit {
                        pool: Arc::downgrade(self),
                        count,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn snapshot_live_slots(&self) -> Vec<Arc<OversizedSlot>> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let mut live = Vec::with_capacity(slots.len());
        slots.retain(|weak| match weak.upgrade() {
            Some(slot) => {
                live.push(slot);
                true
            }
            None => false,
        });
        live
    }

    fn register_thread_slot(self: &Arc<Self>) -> Arc<OversizedSlot> {
        let slot = Arc::new(OversizedSlot {
            pool: Arc::downgrade(self),
            entry: Mutex::new(None),
        });
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        slots.retain(|weak| weak.strong_count() > 0);
        slots.push(Arc::downgrade(&slot));
        slot
    }

    fn store_into_slot(&self, slot: &OversizedSlot, cached: &mut Option<CachedZstd>) {
        let mut guard = slot.entry.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() && cached.is_some() && self.try_increment_cached() {
            *guard = cached.take();
        }
    }

    fn take_local(&self) -> Option<CachedZstd> {
        OVERSIZED_TLS
            .try_with(|cell| {
                let slots = cell.try_borrow().ok()?;
                let slot = &slots.iter().find(|entry| entry.pool_id == self.id)?.slot;
                let mut guard = slot.entry.lock().unwrap_or_else(PoisonError::into_inner);
                let cached = guard.take()?;
                self.cached_count.fetch_sub(1, Ordering::AcqRel);
                Some(cached)
            })
            .ok()
            .flatten()
    }

    fn try_steal(&self) -> Option<CachedZstd> {
        for slot in self.snapshot_live_slots() {
            let mut guard = match slot.entry.try_lock() {
                Ok(guard) => guard,
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                Err(TryLockError::WouldBlock) => continue,
            };
            if let Some(cached) = guard.take() {
                self.cached_count.fetch_sub(1, Ordering::AcqRel);
                return Some(cached);
            }
        }
        None
    }

    fn drain_if_idle(&self) -> Vec<CachedZstd> {
        if self.active_tasks.load(Ordering::Acquire) != 0 {
            return Vec::new();
        }
        let mut drained = Vec::new();
        for slot in self.snapshot_live_slots() {
            if self.active_tasks.load(Ordering::Acquire) != 0 {
                break;
            }
            let taken = {
                let mut guard = slot.entry.lock().unwrap_or_else(PoisonError::into_inner);
                if self.active_tasks.load(Ordering::Acquire) == 0 {
                    guard.take().inspect(|_| {
                        self.cached_count.fetch_sub(1, Ordering::AcqRel);
                    })
                } else {
                    None
                }
            };
            if let Some(cached) = taken {
                drained.push(cached);
            }
        }
        drained
    }

    fn drop_oversized_contexts(self: &Arc<Self>, drained: Vec<CachedZstd>) {
        // Offload multi-context `munmap` / TLB shootdowns off the write critical path
        // on multi-thread runtimes while bounding in-flight async reclamation to
        // `max_cached`; single contexts, saturated pools, active panic unwinds, and
        // sync/current-thread runtimes drop synchronously for bounded backpressure.
        if drained.len() > 1
            && !std::thread::panicking()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
            && handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            && let Some(permit) = self.try_reserve_reclaim(drained.len())
        {
            let pending = PendingReclaim {
                drained,
                _permit: permit,
            };
            drop(handle.spawn_blocking(move || {
                let PendingReclaim { drained, _permit } = pending;
                drop(drained);
            }));
            return;
        }
        drop(drained);
    }

    #[cfg(test)]
    pub(super) fn cached_count(&self) -> usize {
        self.cached_count.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn reclaiming_count(&self) -> usize {
        self.reclaiming_count.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn cached_bytes(&self) -> usize {
        self.snapshot_live_slots()
            .into_iter()
            .filter_map(|slot| {
                let guard = slot.entry.lock().unwrap_or_else(PoisonError::into_inner);
                guard.as_ref().map(|entry| {
                    entry.cctx.as_ref().map_or(0, CCtx::sizeof) + entry.scratch.capacity()
                })
            })
            .sum()
    }
}

/// Per-writer-task lazy lease on a shared [`ZstdContextPool`].
///
/// Small pages whose contexts and scratch buffers stay within
/// [`MAX_CACHED_ZSTD_BYTES`] unconditionally bypass the lease and stay on the
/// lock-free `ZSTD_TLS` cache. Oversized pages activate the lease and reuse
/// core-affine per-thread slots without `mmap`/`munmap` churn or global lock
/// contention.
#[derive(Debug)]
pub(super) struct ZstdOversizedLease {
    pool: Arc<ZstdContextPool>,
    active: Once,
}

impl ZstdOversizedLease {
    pub(super) fn new(pool: Arc<ZstdContextPool>) -> Self {
        Self {
            pool,
            active: Once::new(),
        }
    }

    fn activate(&self) {
        self.active.call_once(|| {
            self.pool.active_tasks.fetch_add(1, Ordering::AcqRel);
        });
    }

    #[cfg(test)]
    fn is_active(&self) -> bool {
        self.active.is_completed()
    }

    fn try_take(&self) -> Option<CachedZstd> {
        if let Some(cached) = self.pool.take_local() {
            self.activate();
            return Some(cached);
        }
        if self.pool.active_tasks.load(Ordering::Acquire) == 0
            || self.pool.cached_count.load(Ordering::Acquire) == 0
        {
            return None;
        }
        let stolen = self.pool.try_steal()?;
        self.activate();
        Some(stolen)
    }

    fn store(&self, cached: CachedZstd) {
        // Activate strictly before slot registration and storage so
        // `active_tasks >= 1` happens-before insertion and guarantees the final
        // active lease drop will sweep this slot.
        self.activate();
        let mut cached = Some(cached);
        let _ = OVERSIZED_TLS.try_with(|cell| {
            let Ok(mut slots) = cell.try_borrow_mut() else {
                return;
            };
            if let Some(first) = slots.first()
                && first.pool_id == self.pool.id
            {
                self.pool.store_into_slot(&first.slot, &mut cached);
                return;
            }
            slots.retain(|entry| entry.slot.pool.strong_count() > 0);
            if let Some(existing) = slots.iter().find(|entry| entry.pool_id == self.pool.id) {
                self.pool.store_into_slot(&existing.slot, &mut cached);
                return;
            }
            let slot = self.pool.register_thread_slot();
            self.pool.store_into_slot(&slot, &mut cached);
            slots.push(ThreadOversizedSlot {
                pool_id: self.pool.id,
                slot,
            });
        });
        // Drop any unstored oversized context after releasing `slot.entry` and
        // `OVERSIZED_TLS` so `munmap` never runs while holding a lock.
        drop(cached);
    }
}

impl Drop for ZstdOversizedLease {
    fn drop(&mut self) {
        if self.active.is_completed() {
            let prev = self.pool.active_tasks.fetch_sub(1, Ordering::AcqRel);
            if prev == 1 {
                let drained = self.pool.drain_if_idle();
                self.pool.drop_oversized_contexts(drained);
            }
        }
    }
}

struct TlsGuard<'a, 'b> {
    cached: &'a mut CachedZstd,
    lease: Option<&'b ZstdOversizedLease>,
    pool_on_drop: bool,
}

impl Drop for TlsGuard<'_, '_> {
    fn drop(&mut self) {
        if self.pool_on_drop
            && !std::thread::panicking()
            && self.cached.is_oversized()
            && let Some(lease) = self.lease
        {
            lease.store(std::mem::take(self.cached));
            return;
        }
        self.cached.evict_oversized();
    }
}

struct ThreadOversizedSlot {
    pool_id: u64,
    slot: Arc<OversizedSlot>,
}

thread_local! {
    /// Small-page (`<= MAX_CACHED_ZSTD_BYTES`) cache, never touched by oversized pages.
    static ZSTD_TLS: RefCell<CachedZstd> = const {
        RefCell::new(CachedZstd {
            cctx: None,
            scratch: Vec::new(),
        })
    };
    /// Core-affine per-thread oversized slot bindings. Length is 1 in production
    /// (`EncodeLimits::of_process()`); dead test pools are pruned automatically.
    static OVERSIZED_TLS: RefCell<Vec<ThreadOversizedSlot>> = const { RefCell::new(Vec::new()) };
}

fn zstd_err(code: zstd_safe::ErrorCode) -> ParquetError {
    ParquetError::General(format!("zstd error: {}", zstd_safe::get_error_name(code)))
}

fn compress_with_cache<R>(
    lease: Option<&ZstdOversizedLease>,
    src: &[u8],
    level: i32,
    consume: impl FnOnce(&[u8]) -> Result<R>,
) -> Result<R> {
    let bound = zstd_safe::compress_bound(src.len());
    let mut consume = Some(consume);
    let mut run = |cached: &mut CachedZstd| -> Result<R> {
        let cctx = match &mut cached.cctx {
            Some(cctx) => cctx,
            slot @ None => {
                let created = CCtx::try_create().ok_or_else(|| {
                    ParquetError::General("failed to allocate ZSTD_CCtx".to_string())
                })?;
                slot.insert(created)
            }
        };
        cctx.set_parameter(CParameter::CompressionLevel(level))
            .map_err(zstd_err)?;
        cached.scratch.clear();
        if bound > cached.scratch.capacity() {
            let target = if bound <= MAX_CACHED_ZSTD_BYTES {
                cached
                    .scratch
                    .capacity()
                    .saturating_mul(2)
                    .max(bound)
                    .min(MAX_CACHED_ZSTD_BYTES)
            } else {
                bound
            };
            cached.scratch.try_reserve_exact(target).map_err(|e| {
                ParquetError::General(format!("failed to reserve Zstd buffer: {e}"))
            })?;
        }
        let compress_res = cctx.compress2(&mut cached.scratch, src);
        if compress_res.is_err() {
            let _ = cctx.reset(ResetDirective::SessionOnly);
        }
        let written = compress_res.map_err(zstd_err)?;
        let compressed = cached.scratch.get(..written).ok_or_else(|| {
            ParquetError::General("Zstd output length exceeded scratch buffer".to_string())
        })?;
        let Some(consume) = consume.take() else {
            return Err(ParquetError::General(
                "Zstd compression callback already consumed".to_string(),
            ));
        };
        consume(compressed)
    };

    if may_allocate_oversized(src.len(), bound, level) {
        if let Some(lease) = lease {
            let mut cached = lease.try_take().unwrap_or_default();
            let out = run(&mut cached);
            if out.is_ok() {
                lease.store(cached);
            }
            return out;
        }
        let mut cached = CachedZstd::default();
        return run(&mut cached);
    }

    ZSTD_TLS
        .try_with(|cell| match cell.try_borrow_mut() {
            Ok(mut cached) => {
                let mut guard = TlsGuard {
                    cached: &mut cached,
                    lease,
                    pool_on_drop: false,
                };
                let out = run(guard.cached);
                guard.pool_on_drop = out.is_ok();
                out
            }
            Err(_) => run(&mut CachedZstd::default()),
        })
        .unwrap_or_else(|_| run(&mut CachedZstd::default()))
}

#[cfg(test)]
fn reset_thread_local_zstd_cctx() {
    ZSTD_TLS.with(|cell| {
        if let Ok(mut cached) = cell.try_borrow_mut() {
            *cached = CachedZstd::default();
        }
    });
}

#[cfg(test)]
fn cached_zstd_context_bytes() -> usize {
    ZSTD_TLS.with(|cell| {
        cell.try_borrow()
            .ok()
            .and_then(|cached| cached.cctx.as_ref().map(CCtx::sizeof))
            .unwrap_or(0)
    })
}

#[cfg(test)]
fn cached_zstd_scratch_capacity() -> usize {
    ZSTD_TLS.with(|cell| {
        cell.try_borrow()
            .ok()
            .map(|cached| cached.scratch.capacity())
            .unwrap_or(0)
    })
}

#[derive(Debug, Clone, Copy)]
struct ZstdLeafSpec {
    level: ZstdLevel,
    v2_ratio_threshold: f64,
}

/// Strips `Compression::ZSTD(_)` leaves on `props` to `Compression::UNCOMPRESSED`
/// and builds the [`ArrowWriterOptions`] and [`ZstdPageStoreFactory`] used by
/// [`super::encoder::ColumnEncoder`]. Returns `None` for the factory when no leaf
/// column uses Zstandard.
pub(super) fn configure_zstd_page_store(
    schema: &SchemaRef,
    props: WriterProperties,
    skip_arrow_metadata: bool,
    zstd_lease: Arc<ZstdOversizedLease>,
) -> (ArrowWriterOptions, Option<Arc<ZstdPageStoreFactory>>) {
    let base_options = |props: WriterProperties| {
        ArrowWriterOptions::new()
            .with_properties(props)
            .with_skip_arrow_metadata(skip_arrow_metadata)
    };
    let Ok(parquet_schema) = ArrowSchemaConverter::new()
        .with_coerce_types(props.coerce_types())
        .convert(schema)
    else {
        return (base_options(props), None);
    };
    let mut specs = Vec::with_capacity(parquet_schema.num_columns());
    let mut has_zstd = false;
    for col in parquet_schema.columns() {
        if let Compression::ZSTD(level) = props.compression(col.path()) {
            has_zstd = true;
            specs.push(Some(ZstdLeafSpec {
                level,
                v2_ratio_threshold: props
                    .column_data_page_v2_compression_ratio_threshold(col.path()),
            }));
        } else {
            specs.push(None);
        }
    }
    if !has_zstd {
        return (
            base_options(props).with_parquet_schema(parquet_schema),
            None,
        );
    }
    let mut builder = props.into_builder();
    for (col, spec) in parquet_schema.columns().iter().zip(&specs) {
        if spec.is_some() {
            builder = builder.set_column_compression(col.path().clone(), Compression::UNCOMPRESSED);
        }
    }
    let factory = Arc::new(ZstdPageStoreFactory {
        specs,
        zstd_lease,
        created: Mutex::new(Vec::new()),
    });
    let store_factory = Arc::clone(&factory) as Arc<dyn PageStoreFactory>;
    let options = base_options(builder.build())
        .with_parquet_schema(parquet_schema)
        .with_page_store_factory(store_factory);
    (options, Some(factory))
}

#[derive(Debug)]
pub(super) struct ZstdPageStoreFactory {
    specs: Vec<Option<ZstdLeafSpec>>,
    zstd_lease: Arc<ZstdOversizedLease>,
    created: Mutex<Vec<Option<ZstdChunkHandle>>>,
}

impl ZstdPageStoreFactory {
    fn lock_created(&self) -> Result<std::sync::MutexGuard<'_, Vec<Option<ZstdChunkHandle>>>> {
        self.created
            .lock()
            .map_err(|_| ParquetError::General("Zstd page store factory lock poisoned".to_string()))
    }

    fn prepare_row_group(&self) -> Result<()> {
        let mut created = self.lock_created()?;
        created.clear();
        created.reserve(self.specs.len());
        Ok(())
    }

    fn take_row_group_handles(
        &self,
        expected_leaves: usize,
    ) -> Result<Vec<Option<ZstdChunkHandle>>> {
        let mut created = self.lock_created()?;
        let handles = std::mem::take(&mut *created);
        if handles.len() != expected_leaves {
            return Err(ParquetError::General(format!(
                "Zstd page store handle count mismatch: expected {expected_leaves}, got {}",
                handles.len()
            )));
        }
        Ok(handles)
    }
}

impl PageStoreFactory for ZstdPageStoreFactory {
    fn create(&self, args: &PageStoreArgs<'_>) -> Result<Box<dyn PageStore>> {
        let index = args.column_index();
        let spec = self.specs.get(index).copied().ok_or_else(|| {
            ParquetError::General(format!("Zstd leaf index {index} out of bounds"))
        })?;
        let mut created = self.lock_created()?;
        if created.len() != index {
            return Err(ParquetError::General(format!(
                "Zstd leaf creation order mismatch: expected {}, got {index}",
                created.len()
            )));
        }
        match spec {
            Some(spec) => {
                let deposit = Arc::new(Mutex::new(None));
                created.push(Some(ZstdChunkHandle(Arc::clone(&deposit))));
                Ok(Box::new(ZstdPageStore {
                    state: Some(ZstdChunkState::new(spec, Arc::clone(&self.zstd_lease))),
                    deposit,
                }))
            }
            None => {
                created.push(None);
                Ok(Box::new(InMemoryPageStore::default()))
            }
        }
    }
}

#[derive(Debug)]
struct ZstdChunkHandle(Arc<Mutex<Option<ZstdChunkState>>>);

impl ZstdChunkHandle {
    fn finalize(self, mut chunk: ArrowColumnChunk) -> Result<ZstdColumnChunk> {
        let src = chunk.close_mut();
        let close = ColumnCloseResult {
            bytes_written: src.bytes_written,
            rows_written: src.rows_written,
            metadata: src.metadata.clone(),
            bloom_filter: src.bloom_filter.take(),
            column_index: src.column_index.take(),
            offset_index: src.offset_index.take(),
        };
        // Dropping `chunk` drops `ZstdPageStore`, depositing its `ZstdChunkState`
        // and releasing the second `Arc` reference so `Arc::try_unwrap` succeeds.
        drop(chunk);
        let mutex = Arc::try_unwrap(self.0).map_err(|_| {
            ParquetError::General("Zstd page store deposit is still shared".to_string())
        })?;
        let state = mutex
            .into_inner()
            .map_err(|_| {
                ParquetError::General("Zstd page store deposit lock poisoned".to_string())
            })?
            .ok_or_else(|| {
                ParquetError::General("Zstd page store did not deposit chunk state".to_string())
            })?;
        state.finalize(close)
    }
}

/// Pairs an [`ArrowColumnWriter`] with its optional [`ZstdChunkHandle`].
pub(super) struct LeafWriter {
    writer: ArrowColumnWriter,
    zstd: Option<ZstdChunkHandle>,
}

impl LeafWriter {
    pub(super) fn create_row_group(
        row_group_factory: &ArrowRowGroupWriterFactory,
        row_group_index: usize,
        zstd_factory: Option<&ZstdPageStoreFactory>,
    ) -> Result<Vec<Self>> {
        if let Some(factory) = zstd_factory {
            factory.prepare_row_group()?;
        }
        let writers = row_group_factory.create_column_writers(row_group_index)?;
        match zstd_factory {
            Some(factory) => {
                let handles = factory.take_row_group_handles(writers.len())?;
                Ok(writers
                    .into_iter()
                    .zip(handles)
                    .map(|(writer, zstd)| Self { writer, zstd })
                    .collect())
            }
            None => Ok(writers
                .into_iter()
                .map(|writer| Self { writer, zstd: None })
                .collect()),
        }
    }

    pub(super) fn write(&mut self, leaf: &ArrowLeafColumn) -> Result<()> {
        self.writer.write(leaf)
    }

    pub(super) fn memory_size(&self) -> usize {
        self.writer.memory_size()
    }

    pub(super) fn close(self) -> Result<EncodedColumnChunk> {
        let chunk = self.writer.close()?;
        match self.zstd {
            None => Ok(EncodedColumnChunk::Arrow(chunk)),
            Some(handle) => handle.finalize(chunk).map(EncodedColumnChunk::Zstd),
        }
    }
}

/// Completed column chunk ready to be spliced into a [`SerializedRowGroupWriter`].
pub(super) enum EncodedColumnChunk {
    Arrow(ArrowColumnChunk),
    Zstd(ZstdColumnChunk),
}

impl EncodedColumnChunk {
    pub(super) fn bytes_written(&self) -> usize {
        match self {
            Self::Arrow(chunk) => chunk.close().bytes_written as usize,
            Self::Zstd(chunk) => chunk.close.bytes_written as usize,
        }
    }

    pub(super) fn append_to_row_group<W: Write + Send>(
        self,
        writer: &mut SerializedRowGroupWriter<'_, W>,
    ) -> Result<()> {
        match self {
            Self::Arrow(chunk) => chunk.append_to_row_group(writer),
            Self::Zstd(chunk) => writer.append_column(&chunk.reader, chunk.close),
        }
    }
}

pub(super) struct ZstdColumnChunk {
    reader: DrainChunkReader,
    close: ColumnCloseResult,
}

struct DrainChunkReader {
    blobs: Mutex<VecDeque<Bytes>>,
    total_len: u64,
}

struct DrainReader {
    blobs: VecDeque<Bytes>,
    current: Bytes,
}

impl Read for DrainReader {
    fn read(&mut self, mut out: &mut [u8]) -> std::io::Result<usize> {
        let mut written = 0;
        while !out.is_empty() {
            while self.current.is_empty() {
                let Some(next) = self.blobs.pop_front() else {
                    return Ok(written);
                };
                self.current = next;
            }
            let count = out.len().min(self.current.len());
            out[..count].copy_from_slice(&self.current[..count]);
            out = &mut out[count..];
            if count == self.current.len() {
                self.current = Bytes::new();
            } else {
                self.current = self.current.slice(count..);
            }
            written += count;
        }
        Ok(written)
    }
}

impl Length for DrainChunkReader {
    fn len(&self) -> u64 {
        self.total_len
    }
}

impl ChunkReader for DrainChunkReader {
    type T = DrainReader;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        if start > self.total_len {
            return Err(ParquetError::EOF(format!(
                "Start offset {start} exceeds Zstd column chunk length {}",
                self.total_len
            )));
        }
        let mut guard = self
            .blobs
            .lock()
            .map_err(|_| ParquetError::General("Zstd chunk reader lock poisoned".to_string()))?;
        let mut blobs = std::mem::take(&mut *guard);
        let mut skip = start;
        let mut current = Bytes::new();
        while skip > 0 {
            let Some(blob) = blobs.pop_front() else {
                return Err(ParquetError::EOF(
                    "Unexpected EOF while positioning Zstd chunk reader".to_string(),
                ));
            };
            if (blob.len() as u64) <= skip {
                skip -= blob.len() as u64;
            } else {
                let offset = usize::try_from(skip).map_err(|_| {
                    ParquetError::General("Zstd chunk reader skip overflow".to_string())
                })?;
                current = blob.slice(offset..);
                skip = 0;
            }
        }
        Ok(DrainReader { blobs, current })
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        let mut reader = self.get_read(start)?.take(length as u64);
        let mut buf = Vec::with_capacity(length);
        let read = reader.read_to_end(&mut buf)?;
        if read != length {
            return Err(ParquetError::EOF(format!(
                "Expected to read {length} bytes from Zstd chunk reader, read {read}"
            )));
        }
        Ok(Bytes::from(buf))
    }
}

struct ZstdPageStore {
    state: Option<ZstdChunkState>,
    deposit: Arc<Mutex<Option<ZstdChunkState>>>,
}

impl Drop for ZstdPageStore {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.deposit.lock() {
            *slot = self.state.take();
        }
    }
}

impl PageStore for ZstdPageStore {
    fn put(&mut self, value: Bytes) -> Result<PageKey> {
        let state = self.state.as_mut().ok_or_else(|| {
            ParquetError::General("ZstdPageStore state already taken".to_string())
        })?;
        state.put(value)
    }

    fn take(&mut self, _key: PageKey) -> Result<Bytes> {
        Err(ParquetError::General(
            "ZstdPageStore chunks must be spliced via SerializedRowGroupWriter::append_column"
                .to_string(),
        ))
    }

    fn memory_size(&self) -> usize {
        self.state.as_ref().map_or(0, |s| s.resident_bytes)
    }
}

#[derive(Debug)]
struct ZstdChunkState {
    spec: ZstdLeafSpec,
    zstd_lease: Arc<ZstdOversizedLease>,
    next_key: u64,
    pending_header: Option<(Bytes, ParsedPageHeader)>,
    dict_blobs: Vec<Bytes>,
    dict_compressed_bytes: u64,
    data_blobs: Vec<Bytes>,
    data_page_compressed_sizes: Vec<usize>,
    total_compressed_bytes: u64,
    total_uncompressed_bytes: u64,
    resident_bytes: usize,
}

impl ZstdChunkState {
    fn new(spec: ZstdLeafSpec, zstd_lease: Arc<ZstdOversizedLease>) -> Self {
        Self {
            spec,
            zstd_lease,
            next_key: 0,
            pending_header: None,
            dict_blobs: Vec::new(),
            dict_compressed_bytes: 0,
            data_blobs: Vec::new(),
            data_page_compressed_sizes: Vec::new(),
            total_compressed_bytes: 0,
            total_uncompressed_bytes: 0,
            resident_bytes: 0,
        }
    }

    fn mint_key(&mut self) -> PageKey {
        let key = PageKey::new(self.next_key);
        self.next_key += 1;
        key
    }

    fn put(&mut self, value: Bytes) -> Result<PageKey> {
        if let Some((header_bytes, parsed)) = self.pending_header.take() {
            self.resident_bytes = self.resident_bytes.saturating_sub(header_bytes.len());
            if value.len() != parsed.uncompressed_size {
                return Err(ParquetError::General(format!(
                    "PageHeader uncompressed_page_size ({}) does not match data blob length ({})",
                    parsed.uncompressed_size,
                    value.len()
                )));
            }
            self.compress_and_store(header_bytes, parsed, value)?;
            return Ok(self.mint_key());
        }

        let parsed = parse_uncompressed_page_header(&value)?;
        if parsed.header_end == value.len() {
            self.resident_bytes += value.len();
            self.pending_header = Some((value, parsed));
            Ok(self.mint_key())
        } else if parsed
            .header_end
            .checked_add(parsed.uncompressed_size)
            .is_some_and(|total| total == value.len())
        {
            let header_bytes = value.slice(..parsed.header_end);
            let data_bytes = value.slice(parsed.header_end..);
            self.compress_and_store(header_bytes, parsed, data_bytes)?;
            Ok(self.mint_key())
        } else {
            Err(ParquetError::General(format!(
                "Unexpected PageStore blob length {} (header_end={}, uncompressed_page_size={})",
                value.len(),
                parsed.header_end,
                parsed.uncompressed_size
            )))
        }
    }

    fn compress_and_store(
        &mut self,
        header: Bytes,
        parsed: ParsedPageHeader,
        data: Bytes,
    ) -> Result<()> {
        let level = self.spec.level.compression_level();
        let (new_header, new_data) = match parsed.kind {
            ParsedPageKind::DataPageV1 | ParsedPageKind::DictionaryPage => {
                let new_data =
                    compress_with_cache(Some(&self.zstd_lease), &data, level, |compressed| {
                        Ok(Bytes::copy_from_slice(compressed))
                    })?;
                let new_header = rewrite_page_header(&header, &parsed, new_data.len(), None)?;
                (new_header, new_data)
            }
            ParsedPageKind::DataPageV2 {
                levels_byte_len,
                is_compressed_offset,
            } => {
                let values = data.get(levels_byte_len..).ok_or_else(|| {
                    ParquetError::General("DataPageV2 levels exceed page payload".to_string())
                })?;
                let threshold = self.spec.v2_ratio_threshold;
                let uncompressed_size = parsed.uncompressed_size;
                let maybe_compressed =
                    compress_with_cache(Some(&self.zstd_lease), values, level, |compressed| {
                        // Match `parquet-60.2.0/src/column/writer/mod.rs:1610` exactly:
                        // compare `compressed_values_size` against whole-page `uncompressed_size`.
                        if (compressed.len() as f64) >= (uncompressed_size as f64) * threshold {
                            Ok(None)
                        } else {
                            let total_len = levels_byte_len
                                .checked_add(compressed.len())
                                .ok_or_else(|| {
                                    ParquetError::General(
                                        "DataPageV2 compressed size overflow".to_string(),
                                    )
                                })?;
                            let mut buf = Vec::with_capacity(total_len);
                            buf.extend_from_slice(&data[..levels_byte_len]);
                            buf.extend_from_slice(compressed);
                            Ok(Some(Bytes::from(buf)))
                        }
                    })?;
                match maybe_compressed {
                    None => (header, data),
                    Some(new_data) => {
                        let new_header = rewrite_page_header(
                            &header,
                            &parsed,
                            new_data.len(),
                            Some(is_compressed_offset),
                        )?;
                        (new_header, new_data)
                    }
                }
            }
        };

        let page_compressed = new_header
            .len()
            .checked_add(new_data.len())
            .ok_or_else(|| {
                ParquetError::General("Page total compressed size overflow".to_string())
            })?;
        let page_uncompressed = parsed
            .uncompressed_size
            .checked_add(new_header.len())
            .ok_or_else(|| {
                ParquetError::General("Page total uncompressed size overflow".to_string())
            })?;

        self.resident_bytes = self.resident_bytes.saturating_add(page_compressed);
        self.total_compressed_bytes = self
            .total_compressed_bytes
            .checked_add(page_compressed as u64)
            .ok_or_else(|| ParquetError::General("Chunk compressed size overflow".to_string()))?;
        self.total_uncompressed_bytes = self
            .total_uncompressed_bytes
            .checked_add(page_uncompressed as u64)
            .ok_or_else(|| ParquetError::General("Chunk uncompressed size overflow".to_string()))?;

        let target = if matches!(parsed.kind, ParsedPageKind::DictionaryPage) {
            if !self.dict_blobs.is_empty() {
                return Err(ParquetError::General(
                    "Multiple dictionary pages in a single column chunk".to_string(),
                ));
            }
            self.dict_compressed_bytes = page_compressed as u64;
            &mut self.dict_blobs
        } else {
            self.data_page_compressed_sizes.push(page_compressed);
            &mut self.data_blobs
        };
        if !new_header.is_empty() {
            target.push(new_header);
        }
        if !new_data.is_empty() {
            target.push(new_data);
        }
        Ok(())
    }

    fn finalize(self, mut close: ColumnCloseResult) -> Result<ZstdColumnChunk> {
        if self.pending_header.is_some() {
            return Err(ParquetError::General(
                "Dangling PageHeader without payload in ZstdPageStore".to_string(),
            ));
        }
        let dict_bytes = i64::try_from(self.dict_compressed_bytes)
            .map_err(|_| ParquetError::General("Dictionary page offset overflow".to_string()))?;
        let total_compressed = i64::try_from(self.total_compressed_bytes)
            .map_err(|_| ParquetError::General("Total compressed size overflow".to_string()))?;
        let total_uncompressed = i64::try_from(self.total_uncompressed_bytes)
            .map_err(|_| ParquetError::General("Total uncompressed size overflow".to_string()))?;

        close.bytes_written = self.total_compressed_bytes;
        close.metadata = close
            .metadata
            .into_builder()
            .set_compression(Compression::ZSTD(self.spec.level))
            .set_total_compressed_size(total_compressed)
            .set_total_uncompressed_size(total_uncompressed)
            .set_dictionary_page_offset((dict_bytes > 0).then_some(0))
            .set_data_page_offset(dict_bytes)
            .build()?;

        if let Some(offset_index) = close.offset_index.as_mut() {
            if offset_index.page_locations.len() != self.data_page_compressed_sizes.len() {
                return Err(ParquetError::General(format!(
                    "OffsetIndex page count ({}) does not match ZstdPageStore data page count ({})",
                    offset_index.page_locations.len(),
                    self.data_page_compressed_sizes.len()
                )));
            }
            let mut offset = dict_bytes;
            for (location, &page_size) in offset_index
                .page_locations
                .iter_mut()
                .zip(&self.data_page_compressed_sizes)
            {
                let page_size_i32 = i32::try_from(page_size).map_err(|_| {
                    ParquetError::General(format!("OffsetIndex page size overflow: {page_size}"))
                })?;
                location.offset = offset;
                location.compressed_page_size = page_size_i32;
                offset = offset
                    .checked_add(i64::from(page_size_i32))
                    .ok_or_else(|| {
                        ParquetError::General("OffsetIndex offset overflow".to_string())
                    })?;
            }
        }

        let mut blobs = VecDeque::with_capacity(self.dict_blobs.len() + self.data_blobs.len());
        blobs.extend(self.dict_blobs);
        blobs.extend(self.data_blobs);

        Ok(ZstdColumnChunk {
            reader: DrainChunkReader {
                blobs: Mutex::new(blobs),
                total_len: self.total_compressed_bytes,
            },
            close,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedPageKind {
    DataPageV1,
    DictionaryPage,
    DataPageV2 {
        levels_byte_len: usize,
        is_compressed_offset: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParsedPageHeader {
    kind: ParsedPageKind,
    uncompressed_size: usize,
    compressed_val_start: usize,
    compressed_val_end: usize,
    header_end: usize,
}

fn rewrite_page_header(
    header: &[u8],
    parsed: &ParsedPageHeader,
    compressed_len: usize,
    v2_flip_compressed_offset: Option<usize>,
) -> Result<Bytes> {
    let compressed_page_size = i32::try_from(compressed_len).map_err(|_| {
        ParquetError::General(format!("Page compressed size overflow: {compressed_len}"))
    })?;
    let mut out = Vec::with_capacity(header.len() + 4);
    out.extend_from_slice(&header[..parsed.compressed_val_start]);
    write_zig_zag_i32(compressed_page_size, &mut out);
    match v2_flip_compressed_offset {
        None => out.extend_from_slice(&header[parsed.compressed_val_end..]),
        Some(flip_offset) => {
            out.extend_from_slice(&header[parsed.compressed_val_end..flip_offset]);
            // Field 7 (`is_compressed`): flip `0x12` (`BooleanFalse`) -> `0x11` (`BooleanTrue`).
            out.push(0x11);
            out.extend_from_slice(&header[flip_offset + 1..]);
        }
    }
    Ok(Bytes::from(out))
}

fn write_zig_zag_i32(val: i32, out: &mut Vec<u8>) {
    let wide = i64::from(val);
    let mut v = ((wide << 1) ^ (wide >> 63)) as u64;
    while v > 0x7f {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

struct ThriftCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ThriftCursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_byte(&mut self) -> Result<u8> {
        let byte = *self.buf.get(self.pos).ok_or_else(|| {
            ParquetError::General("Unexpected EOF in Thrift PageHeader".to_string())
        })?;
        self.pos += 1;
        Ok(byte)
    }

    fn skip_bytes(&mut self, n: usize) -> Result<()> {
        let end = self.pos.checked_add(n).ok_or_else(|| {
            ParquetError::General("Thrift skip length overflow in PageHeader".to_string())
        })?;
        if end > self.buf.len() {
            return Err(ParquetError::General(
                "Unexpected EOF while skipping bytes in Thrift PageHeader".to_string(),
            ));
        }
        self.pos = end;
        Ok(())
    }

    fn read_vlq(&mut self) -> Result<u64> {
        let first = self.read_byte()?;
        if first & 0x80 == 0 {
            return Ok(u64::from(first));
        }
        let mut acc = u64::from(first & 0x7f);
        let mut shift = 7u32;
        loop {
            if shift >= 64 {
                return Err(ParquetError::General(
                    "Thrift varint overflow in PageHeader".to_string(),
                ));
            }
            let byte = self.read_byte()?;
            if shift == 63 && byte > 1 {
                return Err(ParquetError::General(
                    "Thrift varint overflow in PageHeader".to_string(),
                ));
            }
            acc |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(acc);
            }
            shift += 7;
        }
    }

    fn read_zig_zag_i64(&mut self) -> Result<i64> {
        let val = self.read_vlq()?;
        Ok(((val >> 1) as i64) ^ -((val & 1) as i64))
    }

    fn read_i16(&mut self) -> Result<i16> {
        i16::try_from(self.read_zig_zag_i64()?)
            .map_err(|_| ParquetError::General("Thrift i16 overflow in PageHeader".to_string()))
    }

    fn read_i32(&mut self) -> Result<i32> {
        i32::try_from(self.read_zig_zag_i64()?)
            .map_err(|_| ParquetError::General("Thrift i32 overflow in PageHeader".to_string()))
    }

    fn read_length(&mut self, kind: &str) -> Result<usize> {
        let len_i32 = i32::try_from(self.read_vlq()?).map_err(|_| {
            ParquetError::General(format!("Thrift {kind} length overflow in PageHeader"))
        })?;
        usize::try_from(len_i32).map_err(|_| {
            ParquetError::General(format!("Thrift {kind} length overflow in PageHeader"))
        })
    }

    fn read_field_begin(&mut self, last_field_id: i16) -> Result<(u8, i16)> {
        let raw = self.read_byte()?;
        let field_type = raw & 0x0f;
        if field_type == 0 {
            return Ok((0, 0));
        }
        let delta = (raw >> 4) & 0x0f;
        let id = if delta != 0 {
            last_field_id.checked_add(i16::from(delta)).ok_or_else(|| {
                ParquetError::General("Thrift field delta overflow in PageHeader".to_string())
            })?
        } else {
            self.read_i16()?
        };
        Ok((field_type, id))
    }

    fn skip_field(&mut self, field_type: u8, depth: u8) -> Result<()> {
        if depth == 0 {
            return Err(ParquetError::General(
                "Exceeded maximum Thrift nesting depth in PageHeader".to_string(),
            ));
        }
        match field_type {
            1 | 2 => Ok(()),
            3 => self.skip_bytes(1),
            4..=6 => self.read_vlq().map(|_| ()),
            7 => self.skip_bytes(8),
            8 => {
                let len = self.read_length("binary")?;
                self.skip_bytes(len)
            }
            9 | 10 => {
                let header = self.read_byte()?;
                if header == 0 {
                    return Ok(());
                }
                let elem_type = header & 0x0f;
                let high = header >> 4;
                let count = if high != 0x0f {
                    usize::from(high)
                } else {
                    self.read_length("list")?
                };
                self.skip_collection_elements(elem_type, count, depth - 1)
            }
            11 => {
                let count = self.read_length("map")?;
                if count > 0 {
                    let kv = self.read_byte()?;
                    let key_type = kv >> 4;
                    let val_type = kv & 0x0f;
                    for _ in 0..count {
                        self.skip_collection_elements(key_type, 1, depth - 1)?;
                        self.skip_collection_elements(val_type, 1, depth - 1)?;
                    }
                }
                Ok(())
            }
            12 => {
                let mut last_id = 0i16;
                loop {
                    let (nested_type, nested_id) = self.read_field_begin(last_id)?;
                    if nested_type == 0 {
                        return Ok(());
                    }
                    self.skip_field(nested_type, depth - 1)?;
                    last_id = nested_id;
                }
            }
            13 => self.skip_bytes(16),
            other => Err(ParquetError::General(format!(
                "Invalid Thrift field type {other} in PageHeader"
            ))),
        }
    }

    fn skip_collection_elements(&mut self, elem_type: u8, count: usize, depth: u8) -> Result<()> {
        if count > 0 && depth == 0 {
            return Err(ParquetError::General(
                "Exceeded maximum Thrift collection depth in PageHeader".to_string(),
            ));
        }
        match elem_type {
            // Collection booleans occupy 1 byte per element on the wire.
            1 | 2 => self.skip_bytes(count),
            3..=13 => {
                for _ in 0..count {
                    self.skip_field(elem_type, depth)?;
                }
                Ok(())
            }
            other => Err(ParquetError::General(format!(
                "Invalid Thrift collection element type {other} in PageHeader"
            ))),
        }
    }
}

/// Fail-closed Thrift Compact parser for uncompressed `PageHeader` blobs emitted
/// by `ArrowPageWriter::write_page`.
fn parse_uncompressed_page_header(buf: &[u8]) -> Result<ParsedPageHeader> {
    let mut cur = ThriftCursor::new(buf);

    // Field 1: `required PageType type` (`0x15` = delta 1, I32).
    if cur.read_byte()? != 0x15 {
        return Err(ParquetError::General(
            "Unexpected PageHeader field 1 header".to_string(),
        ));
    }
    let page_type = cur.read_i32()?;

    // Field 2: `required i32 uncompressed_page_size` (`0x15` = delta 1, I32).
    if cur.read_byte()? != 0x15 {
        return Err(ParquetError::General(
            "Unexpected PageHeader field 2 header".to_string(),
        ));
    }
    let uncompressed_i32 = cur.read_i32()?;
    let uncompressed_size = usize::try_from(uncompressed_i32).map_err(|_| {
        ParquetError::General(format!(
            "Negative PageHeader uncompressed_page_size: {uncompressed_i32}"
        ))
    })?;

    // Field 3: `required i32 compressed_page_size` (`0x15` = delta 1, I32).
    if cur.read_byte()? != 0x15 {
        return Err(ParquetError::General(
            "Unexpected PageHeader field 3 header".to_string(),
        ));
    }
    let compressed_val_start = cur.pos;
    let compressed_i32 = cur.read_i32()?;
    let compressed_val_end = cur.pos;
    if compressed_i32 != uncompressed_i32 {
        return Err(ParquetError::General(format!(
            "Expected uncompressed PageHeader (compressed_page_size {compressed_i32} != uncompressed_page_size {uncompressed_i32})"
        )));
    }

    // Sub-header struct directly follows Field 3 (`crc` Field 4 must be absent).
    let sub_header_tag = cur.read_byte()?;
    let kind = match (page_type, sub_header_tag) {
        // Field 5 (`DataPageHeader`): delta = 5 - 3 = 2, Struct (12) -> `0x2c`.
        (0, 0x2c) => {
            cur.skip_field(12, MAX_THRIFT_SKIP_DEPTH)?;
            ParsedPageKind::DataPageV1
        }
        // Field 7 (`DictionaryPageHeader`): delta = 7 - 3 = 4, Struct (12) -> `0x4c`.
        (2, 0x4c) => {
            cur.skip_field(12, MAX_THRIFT_SKIP_DEPTH)?;
            ParsedPageKind::DictionaryPage
        }
        // Field 8 (`DataPageHeaderV2`): delta = 8 - 3 = 5, Struct (12) -> `0x5c`.
        (3, 0x5c) => parse_data_page_header_v2(&mut cur, uncompressed_size)?,
        _ => {
            return Err(ParquetError::General(format!(
                "Unsupported or unexpected PageHeader layout (page_type={page_type}, tag=0x{sub_header_tag:02x})"
            )));
        }
    };

    // Outer `PageHeader` stop byte (`0x00`).
    let stop = cur.read_byte()?;
    if stop != 0x00 {
        return Err(ParquetError::General(format!(
            "Expected outer PageHeader stop byte 0x00, got 0x{stop:02x}"
        )));
    }

    Ok(ParsedPageHeader {
        kind,
        uncompressed_size,
        compressed_val_start,
        compressed_val_end,
        header_end: cur.pos,
    })
}

fn parse_data_page_header_v2(
    cur: &mut ThriftCursor<'_>,
    uncompressed_size: usize,
) -> Result<ParsedPageKind> {
    let mut last_id = 0i16;
    let mut def_len: Option<usize> = None;
    let mut rep_len: Option<usize> = None;
    let mut is_compressed_offset: Option<usize> = None;

    loop {
        let field_pos = cur.pos;
        let raw_tag = cur.buf.get(field_pos).copied();
        let (field_type, field_id) = cur.read_field_begin(last_id)?;
        if field_type == 0 {
            break;
        }
        match field_id {
            1..=4 if field_type == 5 => {
                let _ = cur.read_i32()?;
            }
            5 if field_type == 5 => {
                let val = cur.read_i32()?;
                def_len = Some(usize::try_from(val).map_err(|_| {
                    ParquetError::General(format!(
                        "Negative DataPageHeaderV2 definition_levels_byte_length: {val}"
                    ))
                })?);
            }
            6 if field_type == 5 => {
                let val = cur.read_i32()?;
                rep_len = Some(usize::try_from(val).map_err(|_| {
                    ParquetError::General(format!(
                        "Negative DataPageHeaderV2 repetition_levels_byte_length: {val}"
                    ))
                })?);
            }
            7 => {
                // Uncompressed V2 pages from `ArrowColumnWriter` encode Field 7 after Field 6
                // as `0x12` (`delta = 1`, `FieldType::BooleanFalse = 2`).
                if raw_tag != Some(0x12) {
                    return Err(ParquetError::General(format!(
                        "Expected uncompressed DataPageHeaderV2 field 7 tag 0x12, got {raw_tag:02x?}"
                    )));
                }
                is_compressed_offset = Some(field_pos);
            }
            8.. => {
                cur.skip_field(field_type, MAX_THRIFT_SKIP_DEPTH)?;
            }
            _ => {
                return Err(ParquetError::General(format!(
                    "Unexpected DataPageHeaderV2 field (id={field_id}, type={field_type})"
                )));
            }
        }
        last_id = field_id;
    }

    let (Some(def_len), Some(rep_len), Some(is_compressed_offset)) =
        (def_len, rep_len, is_compressed_offset)
    else {
        return Err(ParquetError::General(
            "Missing required levels/compression fields in DataPageHeaderV2".to_string(),
        ));
    };
    let levels_byte_len = rep_len.checked_add(def_len).ok_or_else(|| {
        ParquetError::General("DataPageHeaderV2 levels byte length overflow".to_string())
    })?;
    if levels_byte_len > uncompressed_size {
        return Err(ParquetError::General(format!(
            "DataPageHeaderV2 levels length ({levels_byte_len}) exceeds uncompressed_page_size ({uncompressed_size})"
        )));
    }
    Ok(ParsedPageKind::DataPageV2 {
        levels_byte_len,
        is_compressed_offset,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use datafusion::arrow::array::{
        ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
        DictionaryArray, DurationMicrosecondArray, DurationMillisecondArray,
        DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray, FixedSizeListArray,
        Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
        IntervalDayTimeArray, IntervalYearMonthArray, LargeBinaryArray, LargeListArray,
        LargeListViewArray, LargeStringArray, ListArray, ListViewArray, MapBuilder, NullArray,
        PrimitiveArray, RecordBatch, RunArray, StringArray, StringBuilder, StringViewArray,
        StructArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
        Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
        UInt64Array,
    };
    use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::compute::{cast, concat_batches};
    use datafusion::arrow::datatypes::{
        ArrowPrimitiveType, DataType, Field, Fields, Float16Type, Int32Type, IntervalDayTime,
        Schema, SchemaRef,
    };
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::arrow_reader::{
        ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
    };
    use datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions;
    use datafusion::parquet::basic::{Compression, Encoding, ZstdLevel};
    use datafusion::parquet::file::metadata::PageIndexPolicy;
    use datafusion::parquet::file::properties::{
        BloomFilterPosition, CdcOptions, EnabledStatistics, WriterProperties, WriterVersion,
    };
    use datafusion::parquet::schema::types::ColumnPath;
    use datafusion_common::Result;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    use super::*;
    use crate::formats::parquet::writer::encoder::logical_size;
    use crate::formats::parquet::writer::resources::EncodeLimits;
    use crate::formats::parquet::writer::tests::default_file_writer;

    fn native_arrow_writer_bytes(
        schema: &SchemaRef,
        batches: &[RecordBatch],
        props: WriterProperties,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let options = ArrowWriterOptions::new()
            .with_properties(props)
            .with_skip_arrow_metadata(false);
        let mut writer = ArrowWriter::try_new_with_options(&mut out, Arc::clone(schema), options)?;
        for batch in batches {
            writer.write(batch)?;
        }
        writer.close()?;
        Ok(out)
    }

    async fn sail_file_writer_bytes(
        schema: &SchemaRef,
        batches: &[RecordBatch],
        props: WriterProperties,
        limits: Arc<EncodeLimits>,
    ) -> Result<Vec<u8>> {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let mut writer =
            default_file_writer(Arc::clone(&store), Arc::clone(schema), props, limits)?;
        for batch in batches {
            writer.write(batch).await?;
        }
        let staged = writer.close().await?;
        Ok(store.get(&staged.location).await?.bytes().await?.to_vec())
    }

    async fn assert_byte_identical(
        schema: &SchemaRef,
        batches: &[RecordBatch],
        props: WriterProperties,
        limits: Arc<EncodeLimits>,
    ) -> Result<Vec<u8>> {
        reset_thread_local_zstd_cctx();
        let native = native_arrow_writer_bytes(schema, batches, props.clone())?;
        reset_thread_local_zstd_cctx();
        let sail = sail_file_writer_bytes(schema, batches, props, limits).await?;
        assert_eq!(native, sail);
        // Also verify full page-index + data round-trip readability.
        let reader_opts =
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(sail.clone()),
            reader_opts,
        )?;
        let out_schema = Arc::clone(builder.schema());
        let decoded: Vec<RecordBatch> = builder.build()?.collect::<std::result::Result<_, _>>()?;
        if batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
            assert!(decoded.is_empty());
        } else {
            let merged = concat_batches(&out_schema, &decoded)?;
            let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(merged.num_rows(), total_rows);
        }
        Ok(sail)
    }

    fn compressible_and_random_batch(rows: usize) -> Result<(SchemaRef, RecordBatch)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("seq", DataType::Int64, true),
            Field::new("dict_str", DataType::Utf8, true),
            Field::new("rand_bin", DataType::Binary, true),
            Field::new(
                "nested_list",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ]));
        let mut rng = 0x517c_c1b7_2722_0a95_u64;
        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let seq: ArrayRef = Arc::new(Int64Array::from_iter((0..rows).map(|i| {
            if i % 7 == 0 {
                None
            } else {
                Some((i / 4) as i64)
            }
        })));
        let dict_str: ArrayRef = Arc::new(StringArray::from_iter((0..rows).map(|i| {
            if i % 11 == 0 {
                None
            } else {
                Some(format!("bucket-{:02}", i % 8))
            }
        })));
        let rand_vecs: Vec<Option<Vec<u8>>> = (0..rows)
            .map(|i| {
                if i % 13 == 0 {
                    None
                } else {
                    let mut v = Vec::with_capacity(64);
                    for _ in 0..8 {
                        v.extend_from_slice(&next_u64().to_le_bytes());
                    }
                    Some(v)
                }
            })
            .collect();
        let rand_bin: ArrayRef = Arc::new(BinaryArray::from_iter(
            rand_vecs.iter().map(|opt| opt.as_deref()),
        ));
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..rows).map(|i| {
                if i % 5 == 0 {
                    None
                } else {
                    Some(vec![Some(i as i32), None, Some((i * 3) as i32)])
                }
            }),
        ));

        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![seq, dict_str, rand_bin, list])?;
        Ok((schema, batch))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_byte_identical_matrix_versions_stats_indexes_bloom() -> Result<()> {
        let (schema, batch) = compressible_and_random_batch(2048)?;
        let batches = [batch];
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dict_enabled in [true, false] {
                for stats in [
                    EnabledStatistics::None,
                    EnabledStatistics::Chunk,
                    EnabledStatistics::Page,
                ] {
                    for page_header_stats in [false, true] {
                        for offset_index_disabled in [false, true] {
                            for bloom_pos in [
                                None,
                                Some(BloomFilterPosition::AfterRowGroup),
                                Some(BloomFilterPosition::End),
                            ] {
                                let mut builder = WriterProperties::builder()
                                    .set_writer_version(version)
                                    .set_compression(Compression::ZSTD(ZstdLevel::default()))
                                    .set_dictionary_enabled(dict_enabled)
                                    .set_statistics_enabled(stats)
                                    .set_write_page_header_statistics(page_header_stats)
                                    .set_offset_index_disabled(offset_index_disabled)
                                    .set_data_page_row_count_limit(512)
                                    .set_write_batch_size(256)
                                    .set_max_row_group_row_count(Some(1024));
                                if let Some(pos) = bloom_pos {
                                    builder = builder
                                        .set_bloom_filter_enabled(true)
                                        .set_bloom_filter_position(pos);
                                }
                                assert_byte_identical(
                                    &schema,
                                    &batches,
                                    builder.build(),
                                    EncodeLimits::new(),
                                )
                                .await?;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_byte_identical_v2_ratio_threshold_and_mid_chunk_dict_fallback() -> Result<()> {
        // 1. V2 compression ratio threshold with custom values (0.5 and 1.0) on nullable nested data.
        let (schema, batch) = compressible_and_random_batch(1536)?;
        for threshold in [0.5, 0.9, 1.0] {
            let props = WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_dictionary_enabled(false)
                .set_data_page_v2_compression_ratio_threshold(threshold)
                .set_data_page_row_count_limit(512)
                .set_write_batch_size(256)
                .build();
            assert_byte_identical(
                &schema,
                std::slice::from_ref(&batch),
                props,
                EncodeLimits::new(),
            )
            .await?;
        }

        // 2. Mid-chunk dictionary fallback (`dictionary_page_size_limit = 64`):
        // First 64 rows have 2 short strings -> flushes a RLE_DICTIONARY data page (< 64B dict).
        // Next 64 rows have long distinct strings -> exceeds 64B dict limit -> triggers `dict_fallback()`
        // so one column chunk contains DICTIONARY_PAGE + RLE_DICTIONARY page + PLAIN fallback page.
        let fb_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let values: Vec<Option<String>> = (0..128)
            .map(|i| {
                if i < 64 {
                    Some(if i % 2 == 0 {
                        "aa".to_string()
                    } else {
                        "bb".to_string()
                    })
                } else {
                    Some(format!("unique-fallback-string-payload-{i:06}"))
                }
            })
            .collect();
        let fb_batch = RecordBatch::try_new(
            Arc::clone(&fb_schema),
            vec![Arc::new(StringArray::from(values)) as ArrayRef],
        )?;

        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .set_dictionary_enabled(true)
                .set_dictionary_page_size_limit(64)
                .set_data_page_row_count_limit(32)
                .set_write_batch_size(16)
                .build();
            let bytes = assert_byte_identical(
                &fb_schema,
                std::slice::from_ref(&fb_batch),
                props,
                EncodeLimits::new(),
            )
            .await?;
            let meta = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?
                .metadata()
                .clone();
            let col_meta = meta.row_group(0).column(0);
            assert!(col_meta.dictionary_page_offset().is_some());
            assert!(col_meta.encodings().any(|e| e == Encoding::RLE_DICTIONARY));
            assert!(col_meta.encodings().any(|e| e == Encoding::PLAIN));
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "slow test"]
    async fn test_byte_identical_zstd_levels_and_ultra_context_eviction() -> Result<()> {
        let single_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            true,
        )]));
        // 1. Multi-page chunk (`4096` rows across 4 pages of `1024` rows) across fast..ultra levels.
        let values: Vec<Option<String>> = (0..4096)
            .map(|i| Some(format!("compressible-row-payload-{:04}-{}", i % 64, i)))
            .collect();
        let multi_page_batch = RecordBatch::try_new(
            Arc::clone(&single_schema),
            vec![Arc::new(StringArray::from(values)) as ArrayRef],
        )?;

        for level_num in [-3, 1, 3, 9, 19, 22] {
            let level = ZstdLevel::try_new(level_num)?;
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(level))
                .set_dictionary_enabled(false)
                .set_data_page_row_count_limit(1024)
                .set_write_batch_size(512)
                .build();
            assert_byte_identical(
                &single_schema,
                std::slice::from_ref(&multi_page_batch),
                props,
                EncodeLimits::new(),
            )
            .await?;
        }

        // 2. Single ~640 KiB page (`> 256 KiB` so `libzstd` uses `windowLog = 20` rather than
        // clamping to `<= 17`): levels `>= 9` allocate `10.5..17.3 MiB > MAX_CACHED_ZSTD_BYTES`,
        // move out of TLS into `ZstdContextPool`, and must drain to `0 B` once the write ends,
        // while levels `<= 3` stay cached in TLS.
        let large_page_prefix = "x".repeat(288);
        let large_values: Vec<Option<String>> = (0..2048)
            .map(|i| Some(format!("{large_page_prefix}-{:04}-{i:06}", i % 64)))
            .collect();
        let large_page_batch = RecordBatch::try_new(
            Arc::clone(&single_schema),
            vec![Arc::new(StringArray::from(large_values)) as ArrayRef],
        )?;

        for level_num in [-3, 1, 3, 9, 19, 22] {
            let level = ZstdLevel::try_new(level_num)?;
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(level))
                .set_dictionary_enabled(false)
                .set_data_page_row_count_limit(4096)
                .set_write_batch_size(512)
                .build();
            let limits = EncodeLimits::new();
            assert_byte_identical(
                &single_schema,
                std::slice::from_ref(&large_page_batch),
                props,
                Arc::clone(&limits),
            )
            .await?;
            assert_eq!(limits.zstd_pool().cached_count(), 0);
            assert_eq!(limits.zstd_pool().cached_bytes(), 0);
            let cached = cached_zstd_context_bytes();
            if level_num >= 9 {
                assert_eq!(cached, 0, "level {level_num} context was not evicted");
            } else {
                assert!(
                    cached > 0 && cached <= MAX_CACHED_ZSTD_BYTES,
                    "level {level_num} unexpected cached context size: {cached}"
                );
            }
        }
        Ok(())
    }

    fn oversized_test_payload() -> Vec<u8> {
        (0..(1_150_000 / 32))
            .flat_map(|i| format!("row-{i:07}-alpha-beta-gamma-0123").into_bytes())
            .collect()
    }

    #[test]
    fn test_oversized_zstd_pool_reuses_across_pages_and_evicts_on_lease_drop() -> Result<()> {
        reset_thread_local_zstd_cctx();
        // ~1.1 MiB compressible payload: at `zstd(15)` libzstd allocates a >2 MiB `ZSTD_CCtx`.
        let payload = oversized_test_payload();
        let small_payload = b"small-zstd-level-3-payload-repeated-several-times".repeat(64);

        let pool = Arc::new(ZstdContextPool::new(4));

        // 1. Standalone (`None` lease) evicts oversized `ZSTD_CCtx` immediately after one page.
        let standalone = compress_with_cache(None, &payload, 15, |c| Ok(c.to_vec()))?;
        assert!(!standalone.is_empty());
        assert_eq!(cached_zstd_context_bytes(), 0);
        assert_eq!(pool.cached_count(), 0);

        // 2. Active lease retains the oversized `ZSTD_CCtx` in `pool` across multiple pages
        //    and checks out that exact pooled context instead of allocating per page.
        let lease1 = ZstdOversizedLease::new(Arc::clone(&pool));
        let page1 = compress_with_cache(Some(&lease1), &payload, 15, |c| Ok(c.to_vec()))?;
        assert_eq!(page1, standalone);
        assert_eq!(cached_zstd_context_bytes(), 0);
        assert_eq!(pool.cached_count(), 1);
        assert!(pool.cached_bytes() > MAX_CACHED_ZSTD_BYTES);

        let mut checked_out_count = usize::MAX;
        let page2 = compress_with_cache(Some(&lease1), &payload, 15, |c| {
            checked_out_count = pool.cached_count();
            Ok(c.to_vec())
        })?;
        assert_eq!(page2, standalone);
        assert_eq!(checked_out_count, 0);
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(cached_zstd_context_bytes(), 0);

        // 3. Overlapping oversized lease immediately reuses `lease1`'s pooled context
        //    without duplicating it, and keeps the pool alive until both leases drop.
        let lease2 = ZstdOversizedLease::new(Arc::clone(&pool));
        let mut lease2_checked_out = usize::MAX;
        let _ = compress_with_cache(Some(&lease2), &payload, 15, |c| {
            lease2_checked_out = pool.cached_count();
            Ok(c.len())
        })?;
        assert_eq!(lease2_checked_out, 0);
        assert_eq!(pool.cached_count(), 1);

        drop(lease1);
        assert_eq!(pool.cached_count(), 1);

        // 4. Sibling low-level `zstd(3)` lease never activates or keeps the oversized pool alive.
        let lease_low = ZstdOversizedLease::new(Arc::clone(&pool));
        let _ = compress_with_cache(Some(&lease_low), &small_payload, 3, |c| Ok(c.len()))?;
        let tls_bytes = cached_zstd_context_bytes();
        assert!(tls_bytes > 0 && tls_bytes <= MAX_CACHED_ZSTD_BYTES);
        assert_eq!(pool.cached_count(), 1);

        drop(lease2);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        drop(lease_low);

        // 5. Panic unwind during `zstd(15)` drops the temporary oversized context,
        //    leaves `ZSTD_TLS` untouched, and does not leak to the pool.
        let lease_panic = ZstdOversizedLease::new(Arc::clone(&pool));
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = compress_with_cache(
                Some(&lease_panic),
                &payload,
                15,
                |_| -> datafusion::parquet::errors::Result<()> {
                    #[expect(clippy::panic)]
                    {
                        panic!("simulated panic during page consume");
                    }
                },
            );
        }));
        assert!(panic_res.is_err());
        assert_eq!(cached_zstd_context_bytes(), tls_bytes);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        drop(lease_panic);
        Ok(())
    }

    #[test]
    fn test_oversized_zstd_lease_cross_task_try_take_and_sibling_isolation() -> Result<()> {
        reset_thread_local_zstd_cctx();
        let payload = oversized_test_payload();
        let small_payload = vec![b'a'; 16 * 1024];
        let pool = Arc::new(ZstdContextPool::new(4));

        // 1. `lease1` populates the pool with one oversized `zstd(15)` context.
        let lease1 = ZstdOversizedLease::new(Arc::clone(&pool));
        let _ = compress_with_cache(Some(&lease1), &payload, 15, |c| Ok(c.len()))?;
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 1);

        // Even an already-active lease unconditionally bypasses the pool for small pages.
        let mut count_during_active_small = usize::MAX;
        let _ = compress_with_cache(Some(&lease1), &small_payload, 15, |c| {
            count_during_active_small = pool.cached_count();
            Ok(c.len())
        })?;
        assert_eq!(count_during_active_small, 1);
        assert_eq!(pool.cached_count(), 1);

        // 2. Fresh `lease3` compressing a small page bypasses the pool and does not activate.
        let lease3 = ZstdOversizedLease::new(Arc::clone(&pool));
        let mut count_during_fresh_small = usize::MAX;
        let _ = compress_with_cache(Some(&lease3), &small_payload, 15, |c| {
            count_during_fresh_small = pool.cached_count();
            Ok(c.len())
        })?;
        assert_eq!(count_during_fresh_small, 1);
        assert!(!lease3.is_active());
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 1);

        // 3. Fresh `lease2` calling `try_take()` takes the pooled context and activates.
        let lease2 = ZstdOversizedLease::new(Arc::clone(&pool));
        assert!(!lease2.is_active());
        let Some(reused) = lease2.try_take() else {
            return Err(ParquetError::General(
                "expected fresh oversized lease to reuse pooled context".to_string(),
            )
            .into());
        };
        assert!(reused.is_oversized());
        assert!(lease2.is_active());
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 2);
        lease2.store(reused);
        assert_eq!(pool.cached_count(), 1);

        // 4. Dropping `lease1` and inactive `lease3` keeps the pool alive until `lease2` drops.
        drop(lease1);
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 1);
        drop(lease3);
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 1);
        drop(lease2);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);

        // 5. Verify `may_allocate_oversized` boundaries and <= 64 KiB level-22 TLS residency.
        let oversized = |n, lvl| may_allocate_oversized(n, zstd_safe::compress_bound(n), lvl);
        assert!(!oversized(1024 * 1024, 3));
        assert!(oversized(3 * 1024 * 1024, 3));
        assert!(!oversized(200 * 1024, 5));
        assert!(oversized(200 * 1024, 6));
        assert!(oversized(640 * 1024, 9));
        assert!(!oversized(100 * 1024, 11));
        assert!(oversized(64 * 1024 + 1, 12));
        assert!(oversized(128 * 1024, 15));
        assert!(oversized(1024 * 1024, 19));
        assert!(!oversized(16 * 1024, 22));
        assert!(!oversized(64 * 1024, 22));
        reset_thread_local_zstd_cctx();
        let small_64k_payload = vec![b'a'; 64 * 1024];
        let _ = compress_with_cache(None, &small_64k_payload, 22, |c| Ok(c.len()))?;
        let small_tls_bytes = cached_zstd_context_bytes();
        assert!(small_tls_bytes > 0 && small_tls_bytes <= MAX_CACHED_ZSTD_BYTES);
        Ok(())
    }

    #[test]
    fn test_zstd_scratch_growth_clamped_at_cached_limit_preserves_sibling_isolation() -> Result<()>
    {
        reset_thread_local_zstd_cctx();
        let page1 = vec![b'a'; 1_050_000];
        let page2 = vec![b'b'; 1_180_000];
        let bound1 = zstd_safe::compress_bound(page1.len());
        let bound2 = zstd_safe::compress_bound(page2.len());
        assert!(bound1 <= MAX_CACHED_ZSTD_BYTES);
        assert!(bound2 <= MAX_CACHED_ZSTD_BYTES);

        let pool = Arc::new(ZstdContextPool::new(4));
        let lease_low = ZstdOversizedLease::new(Arc::clone(&pool));

        // Sequential >1 MiB zstd(3) pages must cap scratch growth at `MAX_CACHED_ZSTD_BYTES`
        // rather than 2x-doubling past the limit and falsely activating `ZstdOversizedLease`.
        let c1 = compress_with_cache(Some(&lease_low), &page1, 3, |c| Ok(c.len()))?;
        assert!(c1 > 0);
        assert!(cached_zstd_scratch_capacity() >= bound1);
        assert!(cached_zstd_scratch_capacity() <= MAX_CACHED_ZSTD_BYTES);
        let tls_bytes_1 = cached_zstd_context_bytes();
        assert!(tls_bytes_1 > 0 && tls_bytes_1 <= MAX_CACHED_ZSTD_BYTES);
        assert!(!lease_low.is_active());
        assert_eq!(pool.cached_count(), 0);

        let c2 = compress_with_cache(Some(&lease_low), &page2, 3, |c| Ok(c.len()))?;
        assert!(c2 > 0);
        assert!(cached_zstd_scratch_capacity() >= bound2);
        assert!(cached_zstd_scratch_capacity() <= MAX_CACHED_ZSTD_BYTES);
        let tls_bytes_2 = cached_zstd_context_bytes();
        assert!(tls_bytes_2 > 0 && tls_bytes_2 <= MAX_CACHED_ZSTD_BYTES);
        assert!(!lease_low.is_active());
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);
        assert_eq!(pool.cached_count(), 0);

        // Even while a concurrent sibling `zstd(15)` task has populated the shared pool,
        // growing `zstd(3)`'s TLS scratch across 1.05 MiB -> 1.18 MiB never activates
        // `lease_low`, so dropping `lease_high` drains the pool immediately.
        let lease_high = ZstdOversizedLease::new(Arc::clone(&pool));
        let _ = compress_with_cache(Some(&lease_high), &page2, 15, |c| Ok(c.len()))?;
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 1);

        reset_thread_local_zstd_cctx();
        let _ = compress_with_cache(Some(&lease_low), &page1, 3, |c| Ok(c.len()))?;
        let _ = compress_with_cache(Some(&lease_low), &page2, 3, |c| Ok(c.len()))?;
        assert!(cached_zstd_scratch_capacity() <= MAX_CACHED_ZSTD_BYTES);
        let tls_bytes_3 = cached_zstd_context_bytes();
        assert!(tls_bytes_3 > 0 && tls_bytes_3 <= MAX_CACHED_ZSTD_BYTES);
        assert!(!lease_low.is_active());
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 1);

        drop(lease_high);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);
        drop(lease_low);
        Ok(())
    }

    #[test]
    fn test_oversized_active_lease_isolates_small_pages_and_preserves_tls() -> Result<()> {
        reset_thread_local_zstd_cctx();
        let big_payload = oversized_test_payload();
        let small_payload = b"small-dict-or-index-page-payload".repeat(128);

        let pool = Arc::new(ZstdContextPool::new(4));
        let lease = ZstdOversizedLease::new(Arc::clone(&pool));

        // 1. Warm `ZSTD_TLS` with a small page first.
        let _ = compress_with_cache(Some(&lease), &small_payload, 3, |c| Ok(c.len()))?;
        let initial_tls_bytes = cached_zstd_context_bytes();
        assert!(initial_tls_bytes > 0 && initial_tls_bytes <= MAX_CACHED_ZSTD_BYTES);
        assert!(!lease.is_active());

        // 2. Oversized `zstd(15)` activates `lease` and populates its core-affine slot
        //    without clobbering `ZSTD_TLS`.
        let _ = compress_with_cache(Some(&lease), &big_payload, 15, |c| Ok(c.len()))?;
        assert!(lease.is_active());
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(cached_zstd_context_bytes(), initial_tls_bytes);

        // 3. A subsequent small page under the SAME active lease must NOT borrow or
        //    contend on the oversized slot (pool count stays 1 inside `consume`).
        let mut count_during_small = usize::MAX;
        let _ = compress_with_cache(Some(&lease), &small_payload, 15, |c| {
            count_during_small = pool.cached_count();
            Ok(c.len())
        })?;
        assert_eq!(count_during_small, 1);
        assert_eq!(pool.cached_count(), 1);
        let tls_after_small = cached_zstd_context_bytes();
        assert!(tls_after_small > 0 && tls_after_small <= MAX_CACHED_ZSTD_BYTES);

        // 4. Subsequent oversized page reuses the slot and still preserves `ZSTD_TLS`.
        let mut count_during_big = usize::MAX;
        let _ = compress_with_cache(Some(&lease), &big_payload, 15, |c| {
            count_during_big = pool.cached_count();
            Ok(c.len())
        })?;
        assert_eq!(count_during_big, 0);
        assert_eq!(pool.cached_count(), 1);
        assert_eq!(cached_zstd_context_bytes(), tls_after_small);

        drop(lease);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        assert_eq!(cached_zstd_context_bytes(), tls_after_small);
        Ok(())
    }

    #[test]
    fn test_oversized_pool_core_affinity_steal_and_thread_exit_decrement() -> Result<()> {
        let payload = Arc::new(oversized_test_payload());
        let pool = Arc::new(ZstdContextPool::new(4));
        let lease = Arc::new(ZstdOversizedLease::new(Arc::clone(&pool)));

        // Synchronize two persistent worker threads inside their first `consume`
        // callback so both allocate distinct core-affine slots concurrently and
        // then keep reusing their own scratch buffers across subsequent pages.
        let inside_first_compress = Arc::new(std::sync::Barrier::new(2));
        let both_warmed = Arc::new(std::sync::Barrier::new(2));
        let after_loop = Arc::new(std::sync::Barrier::new(3));
        let release_workers = Arc::new(std::sync::Barrier::new(3));

        let spawn_worker = || {
            let payload = Arc::clone(&payload);
            let lease = Arc::clone(&lease);
            let inside_first_compress = Arc::clone(&inside_first_compress);
            let both_warmed = Arc::clone(&both_warmed);
            let after_loop = Arc::clone(&after_loop);
            let release_workers = Arc::clone(&release_workers);
            std::thread::spawn(move || -> Result<usize> {
                let first_ptr = compress_with_cache(Some(&lease), &payload, 15, |c| {
                    inside_first_compress.wait();
                    Ok(c.as_ptr() as usize)
                })?;
                both_warmed.wait();
                for _ in 0..8 {
                    let ptr = compress_with_cache(Some(&lease), &payload, 15, |c| {
                        Ok(c.as_ptr() as usize)
                    })?;
                    assert_eq!(ptr, first_ptr, "oversized slot migrated across threads");
                }
                after_loop.wait();
                release_workers.wait();
                Ok(first_ptr)
            })
        };

        let h1 = spawn_worker();
        let h2 = spawn_worker();
        after_loop.wait();
        assert_eq!(pool.cached_count(), 2);
        release_workers.wait();

        let p1 = h1
            .join()
            .map_err(|_| ParquetError::General("worker 1 thread panicked".to_string()))??;
        let p2 = h2
            .join()
            .map_err(|_| ParquetError::General("worker 2 thread panicked".to_string()))??;
        assert_ne!(p1, p2);
        // Both worker threads exited while holding their cached oversized slots;
        // `OversizedSlot::drop` must have decremented `cached_count` back to 0.
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);

        // Now verify cold-miss stealing + migration to the stealer's own slot +
        // exact decrement when the stealer thread exits.
        let holder_ready = Arc::new(std::sync::Barrier::new(2));
        let holder_exit = Arc::new(std::sync::Barrier::new(2));
        let h_holder = {
            let payload = Arc::clone(&payload);
            let lease = Arc::clone(&lease);
            let holder_ready = Arc::clone(&holder_ready);
            let holder_exit = Arc::clone(&holder_exit);
            std::thread::spawn(move || -> Result<usize> {
                let ptr =
                    compress_with_cache(Some(&lease), &payload, 15, |c| Ok(c.as_ptr() as usize))?;
                holder_ready.wait();
                holder_exit.wait();
                Ok(ptr)
            })
        };
        holder_ready.wait();
        assert_eq!(pool.cached_count(), 1);

        let h_stealer = {
            let payload = Arc::clone(&payload);
            let lease = Arc::clone(&lease);
            std::thread::spawn(move || -> Result<(usize, usize)> {
                let stolen_ptr =
                    compress_with_cache(Some(&lease), &payload, 15, |c| Ok(c.as_ptr() as usize))?;
                let local_ptr =
                    compress_with_cache(Some(&lease), &payload, 15, |c| Ok(c.as_ptr() as usize))?;
                Ok((stolen_ptr, local_ptr))
            })
        };
        let (stolen_ptr, local_ptr) = h_stealer
            .join()
            .map_err(|_| ParquetError::General("stealer thread panicked".to_string()))??;
        assert_eq!(stolen_ptr, local_ptr);
        // Stealer thread exited while holding the migrated context -> count back to 0.
        assert_eq!(pool.cached_count(), 0);

        holder_exit.wait();
        let holder_ptr = h_holder
            .join()
            .map_err(|_| ParquetError::General("holder thread panicked".to_string()))??;
        assert_eq!(stolen_ptr, holder_ptr);

        drop(lease);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);
        Ok(())
    }

    #[test]
    fn test_oversized_pool_enforces_max_cached_bound() -> Result<()> {
        let payload = Arc::new(oversized_test_payload());
        let max_cached = 2;
        let threads = 5;
        let pool = Arc::new(ZstdContextPool::new(max_cached));
        let lease = Arc::new(ZstdOversizedLease::new(Arc::clone(&pool)));

        let inside_compress = Arc::new(std::sync::Barrier::new(threads));
        let after_store = Arc::new(std::sync::Barrier::new(threads + 1));
        let release = Arc::new(std::sync::Barrier::new(threads + 1));

        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let payload = Arc::clone(&payload);
                let lease = Arc::clone(&lease);
                let inside_compress = Arc::clone(&inside_compress);
                let after_store = Arc::clone(&after_store);
                let release = Arc::clone(&release);
                std::thread::spawn(move || -> Result<()> {
                    let _ = compress_with_cache(Some(&lease), &payload, 15, |c| {
                        inside_compress.wait();
                        Ok(c.len())
                    })?;
                    after_store.wait();
                    release.wait();
                    Ok(())
                })
            })
            .collect();

        after_store.wait();
        assert_eq!(pool.cached_count(), max_cached);
        release.wait();

        for handle in handles {
            handle
                .join()
                .map_err(|_| ParquetError::General("worker thread panicked".to_string()))??;
        }
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        drop(lease);
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_oversized_pool_multithread_tokio_drain_and_panic_safety() -> Result<()> {
        let payload = Arc::new(oversized_test_payload());
        let pool = Arc::new(ZstdContextPool::new(4));

        // 1. Spawn concurrent tasks holding separate leases on a multi-thread runtime
        //    so all 4 slots are populated and the final drop exercises `spawn_blocking`.
        let mut leases = Vec::new();
        let mut tasks = Vec::new();
        let inside_compress = Arc::new(std::sync::Barrier::new(4));
        for _ in 0..4 {
            let lease = Arc::new(ZstdOversizedLease::new(Arc::clone(&pool)));
            leases.push(Arc::clone(&lease));
            let payload = Arc::clone(&payload);
            let inside_compress = Arc::clone(&inside_compress);
            tasks.push(tokio::task::spawn_blocking(move || -> Result<()> {
                let _ = compress_with_cache(Some(&lease), &payload, 15, |c| {
                    inside_compress.wait();
                    Ok(c.len())
                })?;
                let _ = compress_with_cache(Some(&lease), &payload, 15, |c| Ok(c.len()))?;
                Ok(())
            }));
        }
        for task in tasks {
            task.await
                .map_err(|e| ParquetError::General(format!("blocking task join error: {e}")))??;
        }
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 4);
        assert_eq!(pool.cached_count(), 4);

        // 2. Panic while a slot is checked out must not poison the slot or corrupt `cached_count`.
        let panic_lease = Arc::clone(&leases[0]);
        let panic_payload = Arc::clone(&payload);
        let panic_res = tokio::task::spawn_blocking(move || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = compress_with_cache(
                    Some(&panic_lease),
                    &panic_payload,
                    15,
                    |_| -> datafusion::parquet::errors::Result<()> {
                        #[expect(clippy::panic)]
                        {
                            panic!("simulated panic with active oversized slots");
                        }
                    },
                );
            }))
        })
        .await
        .map_err(|e| ParquetError::General(format!("panic task join error: {e}")))?;
        assert!(panic_res.is_err());
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 4);
        assert_eq!(pool.cached_count(), 3);

        // 3. Drop leases one by one; pool remains alive until the last active lease drops,
        //    at which point all slots detach synchronously (`cached_count == 0`).
        while leases.len() > 1 {
            leases.pop();
            assert_eq!(pool.active_tasks.load(Ordering::Acquire), leases.len());
        }
        leases.clear();
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        Ok(())
    }

    #[test]
    fn test_may_allocate_oversized_boundaries_zero_false_negatives_and_no_dead_zone() -> Result<()>
    {
        let buf = vec![b'a'; 256 * 1024 + 1];
        // Exhaustively verify all levels `-3..=22` across `libzstd`'s tier boundaries:
        // - `!may_allocate_oversized`: stays in `ZSTD_TLS <= MAX_CACHED_ZSTD_BYTES` (0 false negatives)
        // - `may_allocate_oversized`: caches in `OversizedSlot` across consecutive calls (0 dead zone)
        for level in -3..=22 {
            for &size in &[64 * 1024, 128 * 1024, 256 * 1024] {
                let slice = &buf[..size];
                let bound = zstd_safe::compress_bound(size);
                let pool = Arc::new(ZstdContextPool::new(2));
                let lease = ZstdOversizedLease::new(Arc::clone(&pool));
                if may_allocate_oversized(size, bound, level) {
                    let p1 = compress_with_cache(Some(&lease), slice, level, |c| {
                        Ok(c.as_ptr() as usize)
                    })?;
                    assert_eq!(
                        pool.cached_count(),
                        1,
                        "dead-zone miss at level {level}, size {size}"
                    );
                    let p2 = compress_with_cache(Some(&lease), slice, level, |c| {
                        Ok(c.as_ptr() as usize)
                    })?;
                    assert_eq!(p1, p2, "no reuse at level {level}, size {size}");
                    assert_eq!(pool.cached_count(), 1);
                    drop(lease);
                    assert_eq!(pool.cached_count(), 0);
                    assert_eq!(pool.cached_bytes(), 0);
                } else {
                    reset_thread_local_zstd_cctx();
                    let _ = compress_with_cache(Some(&lease), slice, level, |c| Ok(c.len()))?;
                    let tls_bytes = cached_zstd_context_bytes();
                    assert!(
                        tls_bytes > 0 && tls_bytes <= MAX_CACHED_ZSTD_BYTES,
                        "false negative at level {level}, size {size}: tls_bytes={tls_bytes}"
                    );
                    assert!(!lease.is_active());
                    assert_eq!(pool.cached_count(), 0);
                }
            }
        }

        // Explicitly verify tightened non-oversized bands (`zstd(5)` at 200 KiB,
        // `zstd(11)` at 100 KiB) stay lock-free in `ZSTD_TLS`, while crossover sizes
        // (`zstd(12)` and `zstd(13)` at 70 KiB) cache cleanly in `OversizedSlot`.
        for &(level, size, expect_oversized) in &[
            (5, 200 * 1024, false),
            (11, 100 * 1024, false),
            (12, 70 * 1024, true),
            (13, 70 * 1024, true),
            (4, 256 * 1024 + 1, true),
        ] {
            let slice = &buf[..size];
            let bound = zstd_safe::compress_bound(size);
            assert_eq!(may_allocate_oversized(size, bound, level), expect_oversized);
            let pool = Arc::new(ZstdContextPool::new(2));
            let lease = ZstdOversizedLease::new(Arc::clone(&pool));
            if expect_oversized {
                let p1 =
                    compress_with_cache(Some(&lease), slice, level, |c| Ok(c.as_ptr() as usize))?;
                let p2 =
                    compress_with_cache(Some(&lease), slice, level, |c| Ok(c.as_ptr() as usize))?;
                assert_eq!(p1, p2);
                assert_eq!(pool.cached_count(), 1);
                drop(lease);
                assert_eq!(pool.cached_count(), 0);
            } else {
                reset_thread_local_zstd_cctx();
                let _ = compress_with_cache(Some(&lease), slice, level, |c| Ok(c.len()))?;
                let tls_bytes = cached_zstd_context_bytes();
                assert!(tls_bytes > 0 && tls_bytes <= MAX_CACHED_ZSTD_BYTES);
                assert!(!lease.is_active());
                assert_eq!(pool.cached_count(), 0);
            }
        }
        Ok(())
    }

    #[test]
    fn test_oversized_slot_cross_level_reuse_error_recovery_and_dead_pool_pruning() -> Result<()> {
        let payload = oversized_test_payload();
        let pool = Arc::new(ZstdContextPool::new(2));
        let lease = ZstdOversizedLease::new(Arc::clone(&pool));

        // 1. Reuse one `OversizedSlot` across descending and ascending high levels,
        //    verifying exact pointer reuse and valid RFC-8878 decompression on every frame.
        let slice = &payload[..300 * 1024];
        let mut expected_ptr = None;
        for level in [19, 6, 15, 9, 22] {
            let (ptr, frame) = compress_with_cache(Some(&lease), slice, level, |c| {
                Ok((c.as_ptr() as usize, c.to_vec()))
            })?;
            assert_eq!(pool.cached_count(), 1);
            if let Some(prev) = expected_ptr {
                assert_eq!(ptr, prev, "slot was not reused across level {level}");
            } else {
                expected_ptr = Some(ptr);
            }
            let decoded = zstd::bulk::decompress(&frame, slice.len() + 64)
                .map_err(|e| ParquetError::General(format!("zstd decompress failed: {e}")))?;
            assert_eq!(decoded, slice);
        }

        // 2. Callback returning `Err` on oversized path drops the checked-out context
        //    without poisoning the slot, and a subsequent oversized call succeeds.
        let err_res: datafusion::parquet::errors::Result<()> =
            compress_with_cache(Some(&lease), slice, 15, |_| {
                Err(ParquetError::General(
                    "simulated consume failure".to_string(),
                ))
            });
        assert!(err_res.is_err());
        assert_eq!(pool.cached_count(), 0);
        let recovered = compress_with_cache(Some(&lease), slice, 15, |c| Ok(c.to_vec()))?;
        assert_eq!(pool.cached_count(), 1);
        let decoded = zstd::bulk::decompress(&recovered, slice.len() + 64)
            .map_err(|e| ParquetError::General(format!("zstd decompress failed: {e}")))?;
        assert_eq!(decoded, slice);
        drop(lease);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);

        // 3. Creating and dropping multiple `ZstdContextPool`s on one dedicated thread
        //    prunes dead `ThreadOversizedSlot` entries in `OVERSIZED_TLS`.
        let handle = std::thread::spawn(move || -> Result<()> {
            for _ in 0..8 {
                let p = Arc::new(ZstdContextPool::new(2));
                let l = ZstdOversizedLease::new(Arc::clone(&p));
                let _ = compress_with_cache(Some(&l), &payload, 15, |c| Ok(c.len()))?;
                assert_eq!(p.cached_count(), 1);
                let tls_len = OVERSIZED_TLS.with(|cell| cell.borrow().len());
                assert_eq!(tls_len, 1, "dead pools were not pruned from OVERSIZED_TLS");
                drop(l);
                assert_eq!(p.cached_count(), 0);
            }
            Ok(())
        });
        handle.join().map_err(|_| {
            ParquetError::General("dead-pool pruning thread panicked".to_string())
        })??;
        Ok(())
    }

    #[test]
    fn test_oversized_pool_concurrent_active_tasks_lifecycle_stress() -> Result<()> {
        let data = Arc::new(vec![b'x'; 300 * 1024]);
        let max_cached = 3;
        let pool = Arc::new(ZstdContextPool::new(max_cached));
        let start = Arc::new(std::sync::Barrier::new(6));

        let handles: Vec<_> = (0..6)
            .map(|worker_idx| {
                let data = Arc::clone(&data);
                let pool = Arc::clone(&pool);
                let start = Arc::clone(&start);
                std::thread::spawn(move || -> Result<()> {
                    start.wait();
                    for iter in 0..16 {
                        let lease = ZstdOversizedLease::new(Arc::clone(&pool));
                        let level = if (worker_idx + iter) % 2 == 0 { 6 } else { 9 };
                        let pages = if iter % 3 == 0 { 2 } else { 1 };
                        for _ in 0..pages {
                            let _ =
                                compress_with_cache(Some(&lease), &data, level, |c| Ok(c.len()))?;
                            assert!(pool.cached_count() <= max_cached);
                        }
                        drop(lease);
                        assert!(pool.cached_count() <= max_cached);
                    }
                    Ok(())
                })
            })
            .collect();

        // Concurrently spawn short-lived transient threads that exit while leases cycle.
        let transient_handles: Vec<_> = (0..4)
            .map(|_| {
                let data = Arc::clone(&data);
                let pool = Arc::clone(&pool);
                std::thread::spawn(move || -> Result<()> {
                    let lease = ZstdOversizedLease::new(Arc::clone(&pool));
                    let _ = compress_with_cache(Some(&lease), &data, 6, |c| Ok(c.len()))?;
                    assert!(pool.cached_count() <= max_cached);
                    Ok(())
                })
            })
            .collect();

        for handle in handles.into_iter().chain(transient_handles) {
            handle.join().map_err(|_| {
                ParquetError::General("stress worker thread panicked".to_string())
            })??;
        }
        assert_eq!(pool.active_tasks.load(Ordering::Acquire), 0);
        assert_eq!(pool.cached_count(), 0);
        assert_eq!(pool.cached_bytes(), 0);
        Ok(())
    }

    #[test]
    fn test_zstd_oversized_reclaim_bounded_under_blocking_saturation() -> Result<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .build()
            .map_err(|e| ParquetError::General(format!("failed to build tokio runtime: {e}")))?;

        let entered = Arc::new(std::sync::Barrier::new(2));
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let blocker = {
            let entered = Arc::clone(&entered);
            rt.spawn_blocking(move || {
                entered.wait();
                let _ = release_rx.recv();
            })
        };
        entered.wait();

        let pool = Arc::new(ZstdContextPool::new(2));
        let guard = rt.enter();

        // Batch 1 fills the async reclaim budget (`2 == max_cached`) and queues behind
        // the occupied blocking thread.
        pool.drop_oversized_contexts(vec![CachedZstd::default(), CachedZstd::default()]);
        assert_eq!(pool.reclaiming_count(), 2);

        // Batch 2 exceeds the in-flight reclaim cap and must drop synchronously without
        // increasing `reclaiming_count`.
        pool.drop_oversized_contexts(vec![CachedZstd::default(), CachedZstd::default()]);
        assert_eq!(pool.reclaiming_count(), 2);

        drop(guard);
        let _ = release_tx.send(());
        rt.block_on(blocker)
            .map_err(|e| ParquetError::General(format!("blocker task join error: {e}")))?;
        rt.shutdown_timeout(std::time::Duration::from_secs(5));
        assert_eq!(pool.reclaiming_count(), 0);
        Ok(())
    }

    #[test]
    fn test_zstd_oversized_reclaim_releases_permit_on_runtime_shutdown() -> Result<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .build()
            .map_err(|e| ParquetError::General(format!("failed to build tokio runtime: {e}")))?;

        let handle = rt.handle().clone();
        rt.shutdown_timeout(std::time::Duration::from_secs(5));

        let pool = Arc::new(ZstdContextPool::new(2));
        let _guard = handle.enter();
        pool.drop_oversized_contexts(vec![CachedZstd::default(), CachedZstd::default()]);
        assert_eq!(pool.reclaiming_count(), 0);
        Ok(())
    }

    #[test]
    fn test_zstd_oversized_reclaim_overflow_batch_drops_synchronously() -> Result<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .build()
            .map_err(|e| ParquetError::General(format!("failed to build tokio runtime: {e}")))?;

        let entered = Arc::new(std::sync::Barrier::new(2));
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let blocker = {
            let entered = Arc::clone(&entered);
            rt.spawn_blocking(move || {
                entered.wait();
                let _ = release_rx.recv();
            })
        };
        entered.wait();

        let pool = Arc::new(ZstdContextPool::new(2));
        let guard = rt.enter();

        // Simulate `active_tasks` `0 -> 1 -> 0` ABA race producing `drained.len() > max_cached`:
        // must fall back to synchronous drop without panicking or underflowing.
        pool.drop_oversized_contexts(vec![
            CachedZstd::default(),
            CachedZstd::default(),
            CachedZstd::default(),
        ]);
        assert_eq!(pool.reclaiming_count(), 0);

        drop(guard);
        let _ = release_tx.send(());
        rt.block_on(blocker)
            .map_err(|e| ParquetError::General(format!("blocker task join error: {e}")))?;
        rt.shutdown_timeout(std::time::Duration::from_secs(5));
        assert_eq!(pool.reclaiming_count(), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_column_encoder_reuses_and_evicts_oversized_zstd_across_slabs() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let chunk = "alpha-beta-gamma-delta-".repeat(4);
        let rows_per_batch = 8192usize;
        let batches: Vec<RecordBatch> = (0..4)
            .map(|b| {
                let base = b * rows_per_batch;
                let vals: Vec<String> = (base..(base + rows_per_batch))
                    .map(|i| format!("r0-{i:07}-{chunk}-{:04}", (i * 7) % 9973))
                    .collect();
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(StringArray::from(vals)) as ArrayRef],
                )
            })
            .collect::<std::result::Result<_, _>>()?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(15)?))
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(1024 * 1024)
            .build();
        let limits = EncodeLimits::with_slab_bytes(1024 * 1024);
        assert_byte_identical(&schema, &batches, props, Arc::clone(&limits)).await?;
        assert_eq!(limits.zstd_pool().cached_count(), 0);
        assert_eq!(limits.zstd_pool().cached_bytes(), 0);
        assert_eq!(cached_zstd_context_bytes(), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_byte_identical_mixed_codecs_zero_rows_multi_row_group_and_slabs() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c_snappy", DataType::Int64, true),
            Field::new("c_zstd3", DataType::Utf8, true),
            Field::new("c_zstd19", DataType::Binary, true),
            Field::new("c_uncompressed", DataType::Float64, false),
        ]));
        let build_props = || -> Result<WriterProperties> {
            Ok(WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
                .set_column_compression(ColumnPath::from("c_snappy"), Compression::SNAPPY)
                .set_column_compression(
                    ColumnPath::from("c_zstd19"),
                    Compression::ZSTD(ZstdLevel::try_new(19)?),
                )
                .set_column_compression(
                    ColumnPath::from("c_uncompressed"),
                    Compression::UNCOMPRESSED,
                )
                .set_max_row_group_row_count(Some(2048))
                .set_data_page_row_count_limit(512)
                .set_write_batch_size(512)
                .build())
        };

        // 0-row file (no batches and empty batch).
        assert_byte_identical(&schema, &[], build_props()?, EncodeLimits::new()).await?;
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        assert_byte_identical(&schema, &[empty], build_props()?, EncodeLimits::new()).await?;

        // Multi-row-group + multi-slab write: 6 batches of 1024 rows (`6144` rows -> 3 row groups
        // of 2048 rows, 2 batches per row group, aligned to `write_batch_size = 512`).
        let mut batches = Vec::with_capacity(6);
        for b in 0..6usize {
            let base = b * 1024;
            let range = base..(base + 1024);
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter(range.clone().map(|i| Some(i as i64))))
                        as ArrayRef,
                    Arc::new(StringArray::from_iter(
                        range.clone().map(|i| Some(format!("val-{:02}", i % 32))),
                    )) as ArrayRef,
                    Arc::new(BinaryArray::from_iter_values(
                        range.clone().map(|i| format!("bin-{i:05}").into_bytes()),
                    )) as ArrayRef,
                    Arc::new(Float64Array::from_iter_values(
                        range.map(|i| (i as f64) * 0.25),
                    )) as ArrayRef,
                ],
            )?;
            batches.push(batch);
        }
        let one_batch_bytes: usize = batches[0]
            .columns()
            .iter()
            .map(|col| logical_size(col.as_ref()))
            .sum();

        // Both single-slab-per-row-group and 2-slabs-per-row-group must be byte-for-byte identical.
        for limits in [
            EncodeLimits::new(),
            EncodeLimits::with_slab_bytes(one_batch_bytes),
        ] {
            let bytes = assert_byte_identical(&schema, &batches, build_props()?, limits).await?;
            let meta = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?
                .metadata()
                .clone();
            assert_eq!(meta.num_row_groups(), 3);
        }

        // Also verify unaligned slab slicing (`12 KiB`) preserves all 6144 rows, 3 row groups,
        // and per-column compression codecs (`SNAPPY`, `ZSTD(3)`, `ZSTD(19)`, `UNCOMPRESSED`).
        let full_batch = concat_batches(&schema, &batches)?;
        let unaligned_bytes = sail_file_writer_bytes(
            &schema,
            std::slice::from_ref(&full_batch),
            build_props()?,
            EncodeLimits::with_slab_bytes(12 * 1024),
        )
        .await?;
        let reader_opts =
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(unaligned_bytes),
            reader_opts,
        )?;
        let meta = builder.metadata().clone();
        assert_eq!(meta.num_row_groups(), 3);
        for rg_idx in 0..3 {
            let rg = meta.row_group(rg_idx);
            assert_eq!(rg.column(0).compression(), Compression::SNAPPY);
            assert!(matches!(rg.column(1).compression(), Compression::ZSTD(_)));
            assert!(matches!(rg.column(2).compression(), Compression::ZSTD(_)));
            assert_eq!(rg.column(3).compression(), Compression::UNCOMPRESSED);
        }
        let decoded: Vec<RecordBatch> = builder.build()?.collect::<std::result::Result<_, _>>()?;
        let merged = concat_batches(&schema, &decoded)?;
        assert_eq!(merged, full_batch);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_byte_identical_all_supported_arrow_types_and_cdc() -> Result<()> {
        let n = 8usize;
        let struct_fields = Fields::from(vec![
            Field::new("sf_int", DataType::Int32, true),
            Field::new("sf_str", DataType::Utf8, true),
        ]);
        let struct_arr = StructArray::try_new(
            struct_fields,
            vec![
                Arc::new(Int32Array::from_iter((0..n).map(|i| Some(i as i32)))) as ArrayRef,
                Arc::new(StringArray::from_iter(
                    (0..n).map(|i| (i % 2 == 0).then(|| format!("s{i}"))),
                )) as ArrayRef,
            ],
            Some(NullBuffer::from_iter((0..n).map(|i| i != 3))),
        )?;

        let list_item = Arc::new(Field::new("item", DataType::Int64, true));
        let list_arr = ListArray::try_new(
            Arc::clone(&list_item),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 2, 5, 6, 8, 8, 10, 12])),
            Arc::new(Int64Array::from_iter(
                (0..12).map(|i| (i % 4 != 0).then_some(i as i64)),
            )) as ArrayRef,
            Some(NullBuffer::from_iter((0..n).map(|i| i != 1))),
        )?;

        let large_list_arr = LargeListArray::try_new(
            Arc::clone(&list_item),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 3, 3, 5, 6, 7, 8, 10])),
            Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
            None,
        )?;

        let fsl_item = Arc::new(Field::new("item", DataType::Float32, true));
        let fsl_arr = FixedSizeListArray::try_new(
            Arc::clone(&fsl_item),
            2,
            Arc::new(Float32Array::from_iter_values(
                (0..(n * 2)).map(|i| i as f32),
            )) as ArrayRef,
            None,
        )?;

        let lv_item = Arc::new(Field::new("item", DataType::Utf8, true));
        let lv_arr = ListViewArray::try_new(
            Arc::clone(&lv_item),
            ScalarBuffer::from(vec![0, 2, 3, 3, 5, 6, 7, 8]),
            ScalarBuffer::from(vec![2, 1, 0, 2, 1, 1, 1, 2]),
            Arc::new(StringArray::from_iter_values(
                (0..10).map(|i| format!("lv{i}")),
            )) as ArrayRef,
            None,
        )?;

        let llv_arr = LargeListViewArray::try_new(
            Arc::clone(&lv_item),
            ScalarBuffer::from(vec![0i64, 1, 2, 3, 4, 5, 6, 7]),
            ScalarBuffer::from(vec![1i64, 1, 1, 1, 1, 1, 1, 1]),
            Arc::new(StringArray::from_iter_values(
                (0..8).map(|i| format!("llv{i}")),
            )) as ArrayRef,
            None,
        )?;

        let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int32Array::builder(16));
        for i in 0..n {
            map_builder.keys().append_value(format!("k{i}"));
            map_builder.values().append_value(i as i32);
            map_builder.append(true)?;
        }
        let map_arr = map_builder.finish();

        let dict_str_arr = DictionaryArray::<Int32Type>::from_iter(
            (0..n).map(|i| Some(if i % 2 == 0 { "alpha" } else { "beta" })),
        );
        let ree_arr = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![3, 6, 8]),
            &StringArray::from(vec![Some("run-a"), None, Some("run-b")]),
        )?;

        let base_i64: ArrayRef = Arc::new(Int64Array::from_iter_values((0..n).map(|i| i as i64)));
        let dec32 = cast(&base_i64, &DataType::Decimal32(7, 2))?;
        let dec64 = cast(&base_i64, &DataType::Decimal64(15, 3))?;
        let dec128 = cast(&base_i64, &DataType::Decimal128(28, 4))?;
        let dec256 = cast(&base_i64, &DataType::Decimal256(50, 5))?;
        let dict_int = cast(
            &base_i64,
            &DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
        )?;

        let fsb = FixedSizeBinaryArray::try_from_iter((0..n).map(|i| [i as u8; 8]))?;

        let columns: Vec<(&str, ArrayRef, bool)> = vec![
            ("c_null", Arc::new(NullArray::new(n)), true),
            (
                "c_bool",
                Arc::new(BooleanArray::from_iter((0..n).map(|i| Some(i % 2 == 0)))),
                true,
            ),
            (
                "c_i8",
                Arc::new(Int8Array::from_iter_values((0..n).map(|i| i as i8))),
                false,
            ),
            (
                "c_i16",
                Arc::new(Int16Array::from_iter_values((0..n).map(|i| i as i16))),
                false,
            ),
            (
                "c_i32",
                Arc::new(Int32Array::from_iter_values((0..n).map(|i| i as i32))),
                false,
            ),
            (
                "c_i64",
                Arc::new(Int64Array::from_iter_values((0..n).map(|i| i as i64))),
                false,
            ),
            (
                "c_u8",
                Arc::new(UInt8Array::from_iter_values((0..n).map(|i| i as u8))),
                false,
            ),
            (
                "c_u16",
                Arc::new(UInt16Array::from_iter_values((0..n).map(|i| i as u16))),
                false,
            ),
            (
                "c_u32",
                Arc::new(UInt32Array::from_iter_values((0..n).map(|i| i as u32))),
                false,
            ),
            (
                "c_u64",
                Arc::new(UInt64Array::from_iter_values((0..n).map(|i| i as u64))),
                false,
            ),
            (
                "c_f16",
                Arc::new(PrimitiveArray::<Float16Type>::from_iter_values((0..n).map(
                    |i| <Float16Type as ArrowPrimitiveType>::Native::from_f32(i as f32),
                ))),
                false,
            ),
            (
                "c_f32",
                Arc::new(Float32Array::from_iter_values((0..n).map(|i| i as f32))),
                false,
            ),
            (
                "c_f64",
                Arc::new(Float64Array::from_iter_values((0..n).map(|i| i as f64))),
                false,
            ),
            ("c_dec32", dec32, false),
            ("c_dec64", dec64, false),
            ("c_dec128", dec128, false),
            ("c_dec256", dec256, false),
            ("c_dict_int", dict_int, false),
            (
                "c_date32",
                Arc::new(Date32Array::from_iter_values((0..n).map(|i| i as i32))),
                false,
            ),
            (
                "c_date64",
                Arc::new(Date64Array::from_iter_values(
                    (0..n).map(|i| (i as i64) * 86_400_000),
                )),
                false,
            ),
            (
                "c_t32s",
                Arc::new(Time32SecondArray::from_iter_values(
                    (0..n).map(|i| i as i32),
                )),
                false,
            ),
            (
                "c_t32ms",
                Arc::new(Time32MillisecondArray::from_iter_values(
                    (0..n).map(|i| i as i32),
                )),
                false,
            ),
            (
                "c_t64us",
                Arc::new(Time64MicrosecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_t64ns",
                Arc::new(Time64NanosecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_ts_s",
                Arc::new(
                    TimestampSecondArray::from_iter_values((0..n).map(|i| i as i64))
                        .with_timezone("UTC"),
                ),
                false,
            ),
            (
                "c_ts_ms",
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_ts_us",
                Arc::new(TimestampMicrosecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_ts_ns",
                Arc::new(TimestampNanosecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_dur_s",
                Arc::new(DurationSecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_dur_ms",
                Arc::new(DurationMillisecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_dur_us",
                Arc::new(DurationMicrosecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_dur_ns",
                Arc::new(DurationNanosecondArray::from_iter_values(
                    (0..n).map(|i| i as i64),
                )),
                false,
            ),
            (
                "c_iv_ym",
                Arc::new(IntervalYearMonthArray::from_iter_values(
                    (0..n).map(|i| i as i32),
                )),
                false,
            ),
            (
                "c_iv_dt",
                Arc::new(IntervalDayTimeArray::from_iter_values(
                    (0..n).map(|i| IntervalDayTime::new(i as i32, (i * 10) as i32)),
                )),
                false,
            ),
            (
                "c_utf8",
                Arc::new(StringArray::from_iter_values(
                    (0..n).map(|i| format!("str-{i}")),
                )),
                false,
            ),
            (
                "c_large_utf8",
                Arc::new(LargeStringArray::from_iter_values(
                    (0..n).map(|i| format!("lstr-{i}")),
                )),
                false,
            ),
            (
                "c_utf8_view",
                Arc::new(StringViewArray::from_iter_values(
                    (0..n).map(|i| format!("long-string-view-payload-{i:04}")),
                )),
                false,
            ),
            (
                "c_bin",
                Arc::new(BinaryArray::from_iter_values(
                    (0..n).map(|i| vec![i as u8; 4]),
                )),
                false,
            ),
            (
                "c_large_bin",
                Arc::new(LargeBinaryArray::from_iter_values(
                    (0..n).map(|i| vec![i as u8; 6]),
                )),
                false,
            ),
            (
                "c_bin_view",
                Arc::new(BinaryViewArray::from_iter_values(
                    (0..n).map(|i| vec![i as u8; 20]),
                )),
                false,
            ),
            ("c_fsb", Arc::new(fsb), false),
            ("c_dict_str", Arc::new(dict_str_arr), true),
            ("c_ree", Arc::new(ree_arr), true),
            ("c_struct", Arc::new(struct_arr), true),
            ("c_list", Arc::new(list_arr), true),
            ("c_large_list", Arc::new(large_list_arr), false),
            ("c_fsl", Arc::new(fsl_arr), false),
            ("c_list_view", Arc::new(lv_arr), false),
            ("c_large_list_view", Arc::new(llv_arr), false),
            ("c_map", Arc::new(map_arr), false),
        ];

        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, arr, nullable)| Field::new(*name, arr.data_type().clone(), *nullable))
            .collect();
        let arrays: Vec<ArrayRef> = columns.into_iter().map(|(_, arr, _)| arr).collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;

        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(Compression::ZSTD(ZstdLevel::default()))
                .build();
            assert_byte_identical(
                &schema,
                std::slice::from_ref(&batch),
                props,
                EncodeLimits::new(),
            )
            .await?;
        }

        // Also verify CDC (`FileEncoder::Arrow` path) produces byte-identical Zstd output.
        let cdc_props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_content_defined_chunking(Some(CdcOptions {
                min_chunk_size: 4096,
                max_chunk_size: 16384,
                norm_level: 0,
            }))
            .build();
        assert_byte_identical(
            &schema,
            std::slice::from_ref(&batch),
            cdc_props,
            EncodeLimits::new(),
        )
        .await?;
        Ok(())
    }

    #[test]
    fn test_page_header_scanner_fails_closed_on_malformed_inputs() {
        // 1. Empty or truncated buffer.
        assert!(parse_uncompressed_page_header(&[]).is_err());
        assert!(parse_uncompressed_page_header(&[0x15, 0x00]).is_err());

        // 2. Valid minimal DATA_PAGE header: type=0, uncomp=10 (zigzag 20=0x14), comp=10 (0x14),
        //    DataPageHeader (0x2c): f1=1(0x15,0x02), f2=0(0x15,0x00), f3=0(0x15,0x00), f4=0(0x15,0x00), stop(0x00),
        //    outer stop(0x00).
        let valid_v1 = [
            0x15, 0x00, 0x15, 0x14, 0x15, 0x14, 0x2c, 0x15, 0x02, 0x15, 0x00, 0x15, 0x00, 0x15,
            0x00, 0x00, 0x00,
        ];
        let parsed = parse_uncompressed_page_header(&valid_v1);
        assert!(parsed.is_ok());

        // 3. Mismatched compressed != uncompressed size -> rejected.
        let mut mismatch = valid_v1;
        mismatch[5] = 0x12;
        assert!(parse_uncompressed_page_header(&mismatch).is_err());

        // 4. CRC field 4 present (`0x15` after field 3 instead of `0x2c`) -> rejected.
        let crc_present = [
            0x15, 0x00, 0x15, 0x14, 0x15, 0x14, 0x15, 0x00, 0x1c, 0x00, 0x00,
        ];
        assert!(parse_uncompressed_page_header(&crc_present).is_err());

        // 5. Trailing garbage instead of outer 0x00 stop byte -> rejected.
        let mut bad_stop = valid_v1;
        bad_stop[16] = 0x15;
        assert!(parse_uncompressed_page_header(&bad_stop).is_err());

        // 6. V2 header with `is_compressed = true` (`0x11` instead of `0x12`) -> rejected.
        let v2_already_compressed = [
            0x15, 0x06, 0x15, 0x14, 0x15, 0x14, 0x5c, 0x15, 0x02, 0x15, 0x00, 0x15, 0x02, 0x15,
            0x00, 0x15, 0x04, 0x15, 0x04, 0x11, 0x00, 0x00,
        ];
        assert!(parse_uncompressed_page_header(&v2_already_compressed).is_err());

        // 7. V2 header where `def_len + rep_len > uncompressed_page_size` -> rejected.
        let v2_overflow_levels = [
            0x15, 0x06, 0x15, 0x04, 0x15, 0x04, 0x5c, 0x15, 0x02, 0x15, 0x00, 0x15, 0x02, 0x15,
            0x00, 0x15, 0x10, 0x15, 0x10, 0x12, 0x00, 0x00,
        ];
        assert!(parse_uncompressed_page_header(&v2_overflow_levels).is_err());
    }

    #[test]
    fn test_drain_chunk_reader_releases_blobs_monotonically() -> Result<()> {
        let b0 = Bytes::from(vec![1u8; 4096]);
        let b1 = Bytes::from(vec![2u8; 4096]);
        let w0 = b0.clone();
        let w1 = b1.clone();
        let mut blobs = VecDeque::new();
        blobs.push_back(b0);
        blobs.push_back(b1);
        let reader = DrainChunkReader {
            blobs: Mutex::new(blobs),
            total_len: 8192,
        };
        assert_eq!(reader.len(), 8192);
        let mut stream = reader.get_read(0)?;
        let mut buf = [0u8; 4096];
        assert_eq!(stream.read(&mut buf)?, 4096);
        assert!(buf.iter().all(|&b| b == 1));
        // `b0` was popped and emptied; `w0` is now the sole owner (`try_into_mut` succeeds).
        assert!(w0.try_into_mut().is_ok());
        assert!(w1.clone().try_into_mut().is_err());

        assert_eq!(stream.read(&mut buf)?, 4096);
        assert!(buf.iter().all(|&b| b == 2));
        assert!(w1.try_into_mut().is_ok());
        assert_eq!(stream.read(&mut buf)?, 0);
        Ok(())
    }
}
