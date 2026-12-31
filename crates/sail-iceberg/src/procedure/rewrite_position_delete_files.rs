// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::{
    Array, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StringBuilder,
    StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{
    DFSchema, DataFusionError, Result, exec_err, not_impl_err, plan_err, resources_err,
};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ProjectionMask};
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;
use sail_common::utils::parquet::SAIL_PARQUET_CREATED_BY;
use sail_common_datafusion::datasource::SourceInfo;
use sail_common_datafusion::lakeprocedure::{LakeProcedureInvocation, LakeProcedurePredicate};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use url::Url;

use super::arguments::optional_string_map;
use super::is_fatal_partial_progress_error;
use super::manifest::{
    MAX_ENTRIES, MAX_INPUT_BYTES, MAX_OUTPUT_BYTES, missing_counts, populate_counts, read_entries,
};
use super::snapshot::operation::PreparedSnapshotOperation;
use super::snapshot::{commit_snapshot_operation, load_commit_metadata};
use crate::IcebergWriterExecOptions;
use crate::datasource::predicate::Predicate;
use crate::io::deletion_vector::{DeletionVector, DeletionVectorEncoder, read_deletion_vector};
use crate::io::{DEFAULT_MANIFEST_FETCH_CONCURRENCY, ManifestReadBudget, StoreContext};
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::operations::snapshot::{CreatedPathCleanup, assign_manifest_row_ids};
use crate::operations::write::arrow_parquet::ArrowParquetWriter;
use crate::operations::write::base_writer::DataFileWriter;
use crate::operations::write::file_writer::location_generator::DataLocation;
use crate::options::session_snapshot_properties;
use crate::physical_plan::write_location;
use crate::spec::delete_index::{PartitionKey, PositionDeleteFile};
use crate::spec::manifest::{DELETE_FILE_PATH_ID, DELETE_FILE_POS_ID};
use crate::spec::manifest_list::{ManifestListWriteContext, ManifestListWriter};
use crate::spec::snapshots::{SnapshotRetention, Summary, summary as summary_keys};
use crate::spec::types::PrimitiveType;
use crate::spec::types::values::{Literal, PrimitiveLiteral};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, DeleteFileIdentity, FormatVersion,
    MAIN_BRANCH, ManifestContentType, ManifestEntry, ManifestFile, ManifestMetadata,
    ManifestStatus, ManifestWriter, Operation, PartitionSpec, Schema as IcebergSchema,
    SnapshotBuilder, SnapshotReference, TableMetadata, TableRequirement, TableUpdate, Transform,
};
use crate::table::files::{
    EntrySelection, ManifestScope, SnapshotScope, scan_manifests_with_budget,
};

const TARGET_FILE_SIZE_PROPERTY: &str = "write.delete.target-file-size-bytes";
const DELETE_FORMAT_PROPERTY: &str = "write.delete.format.default";
const TABLE_FORMAT_PROPERTY: &str = "write.format.default";
const DELETE_GRANULARITY_PROPERTY: &str = "write.delete.granularity";
const DELETE_PARQUET_COMPRESSION_CODEC_PROPERTY: &str = "write.delete.parquet.compression-codec";
const DELETE_PARQUET_COMPRESSION_LEVEL_PROPERTY: &str = "write.delete.parquet.compression-level";
const PARQUET_COMPRESSION_CODEC_PROPERTY: &str = "write.parquet.compression-codec";
const PARQUET_COMPRESSION_LEVEL_PROPERTY: &str = "write.parquet.compression-level";

const DEFAULT_TARGET_FILE_SIZE: u64 = 64 * 1024 * 1024;
const DEFAULT_MIN_INPUT_FILES: usize = 5;
const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024;
const DEFAULT_MAX_FILE_GROUP_INPUT_FILES: usize = usize::MAX;
const DEFAULT_MAX_CONCURRENT_FILE_GROUPS: usize = 5;
const DEFAULT_PARTIAL_PROGRESS_MAX_COMMITS: usize = 10;
const MAX_MATERIALIZED_BYTES: usize = 256 * 1024 * 1024;

const POS_DELETE_FILE_PATH_COL: &str = "file_path";
const POS_DELETE_POS_COL: &str = "pos";
const POS_DELETE_ROW_COL: &str = "row";
const POS_DELETE_FILE_PATH_FIELD_ID_STR: &str = "2147483546";
const POS_DELETE_POS_FIELD_ID_STR: &str = "2147483545";
const POS_DELETE_ROW_FIELD_ID_STR: &str = "2147483544";

struct CoordinatorMemoryTracker {
    state: Mutex<(MemoryReservation, usize)>,
    limit: usize,
    peak_bytes: AtomicUsize,
}

impl CoordinatorMemoryTracker {
    fn new(pool: &Arc<dyn MemoryPool>, limit: usize) -> Arc<Self> {
        let reservation = MemoryConsumer::new("IcebergRewritePositionDeleteFiles").register(pool);
        Arc::new(Self {
            state: Mutex::new((reservation, 0)),
            limit,
            peak_bytes: AtomicUsize::new(0),
        })
    }

    fn try_grow(&self, delta: usize) -> Result<()> {
        if delta == 0 {
            return Ok(());
        }
        let mut guard = self
            .state
            .lock()
            .map_err(|_| DataFusionError::Internal("Poisoned memory tracker mutex".into()))?;
        let next = guard.1.checked_add(delta).filter(|&sum| sum <= self.limit);
        let Some(next) = next else {
            return resources_err!(
                "rewrite_position_delete_files coordinator memory limit ({}) exceeded",
                self.limit
            );
        };
        guard.0.try_grow(delta)?;
        guard.1 = next;
        self.peak_bytes.fetch_max(next, AtomicOrdering::Relaxed);
        Ok(())
    }

    fn shrink(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        if let Ok(mut guard) = self.state.lock() {
            let actual = delta.min(guard.1);
            guard.0.shrink(actual);
            guard.1 -= actual;
        }
    }

    #[cfg(test)]
    fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(AtomicOrdering::Relaxed)
    }
}

pub(crate) struct MemoryGuard {
    tracker: Arc<CoordinatorMemoryTracker>,
    bytes: usize,
}

impl std::fmt::Debug for MemoryGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryGuard")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl MemoryGuard {
    fn new(tracker: Arc<CoordinatorMemoryTracker>) -> Self {
        Self { tracker, bytes: 0 }
    }

    fn absorb(&mut self, mut other: MemoryGuard) {
        self.bytes = self.bytes.saturating_add(other.bytes);
        other.bytes = 0;
    }

    fn try_grow(&mut self, delta: usize) -> Result<()> {
        if delta == 0 {
            return Ok(());
        }
        let next = self.bytes.checked_add(delta).ok_or_else(|| {
            DataFusionError::Execution("Coordinator memory reservation overflow".into())
        })?;
        self.tracker.try_grow(delta)?;
        self.bytes = next;
        Ok(())
    }

    fn try_resize(&mut self, target_bytes: usize) -> Result<()> {
        if target_bytes > self.bytes {
            let delta = target_bytes - self.bytes;
            self.tracker.try_grow(delta)?;
            self.bytes = target_bytes;
        } else if target_bytes < self.bytes {
            let delta = self.bytes - target_bytes;
            self.tracker.shrink(delta);
            self.bytes = target_bytes;
        }
        Ok(())
    }

    fn shrink_by(&mut self, delta: usize) {
        let actual = delta.min(self.bytes);
        if actual > 0 {
            self.tracker.shrink(actual);
            self.bytes -= actual;
        }
    }
}

impl Drop for MemoryGuard {
    fn drop(&mut self) {
        self.tracker.shrink(self.bytes);
        self.bytes = 0;
    }
}

struct SharedStagedBudget {
    used: Mutex<usize>,
    limit: usize,
    memory_tracker: Arc<CoordinatorMemoryTracker>,
}

impl SharedStagedBudget {
    fn new(limit: usize, memory_tracker: Arc<CoordinatorMemoryTracker>) -> Arc<Self> {
        Arc::new(Self {
            used: Mutex::new(0),
            limit,
            memory_tracker,
        })
    }

    fn try_grow(&self, add: usize) -> Result<()> {
        if add == 0 {
            return Ok(());
        }
        let mut guard = self
            .used
            .lock()
            .map_err(|_| DataFusionError::Internal("Poisoned staged budget mutex".into()))?;
        let next = guard
            .checked_add(add)
            .filter(|total| *total <= self.limit)
            .ok_or_else(|| {
                DataFusionError::ResourcesExhausted(format!(
                    "rewrite_position_delete_files staged output byte limit ({}) exceeded",
                    self.limit
                ))
            })?;
        self.memory_tracker.try_grow(add)?;
        *guard = next;
        Ok(())
    }

    fn try_reserve(self: &Arc<Self>, add: usize) -> Result<StagedBytesGuard> {
        self.try_grow(add)?;
        Ok(StagedBytesGuard {
            budget: Arc::clone(self),
            bytes: add,
        })
    }

    fn remaining(&self) -> usize {
        self.used
            .lock()
            .map(|used| self.limit.saturating_sub(*used))
            .unwrap_or(0)
    }

    fn release(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        if let Ok(mut guard) = self.used.lock() {
            let actual = delta.min(*guard);
            *guard -= actual;
            self.memory_tracker.shrink(actual);
        }
    }
}

struct StagedBytesGuard {
    budget: Arc<SharedStagedBudget>,
    bytes: usize,
}

pub(crate) struct PreparedPositionDeleteRewrite {
    pub(crate) operation: PreparedSnapshotOperation,
    pub(crate) cleanup: CreatedPathCleanup,
    pub(crate) cleanup_guard: MemoryGuard,
}

struct TrackedCleanup {
    cleanup: CreatedPathCleanup,
    guard: MemoryGuard,
}

impl TrackedCleanup {
    fn new(store: StoreContext, tracker: Arc<CoordinatorMemoryTracker>) -> Self {
        Self {
            cleanup: CreatedPathCleanup::new(store),
            guard: MemoryGuard::new(tracker),
        }
    }

    fn take(&mut self, store: StoreContext, tracker: Arc<CoordinatorMemoryTracker>) -> Self {
        std::mem::replace(self, Self::new(store, tracker))
    }
}

async fn stage_object_now(
    store: &StoreContext,
    cleanup: &Mutex<TrackedCleanup>,
    path: &str,
    payload: impl Into<object_store::PutPayload>,
    guard: StagedBytesGuard,
) -> Result<()> {
    let (base, object_path) = store.resolve(path)?;
    // Reserve cleanup registry metadata bytes before uploading so the registration cannot fail
    // after the object has already been created.
    let reg_bytes = object_path.as_ref().len().saturating_add(64);
    let mut reg_guard = MemoryGuard::new(Arc::clone(&guard.budget.memory_tracker));
    reg_guard.try_grow(reg_bytes)?;
    let result = base
        .put_opts(
            &object_path,
            payload.into(),
            object_store::PutOptions {
                mode: object_store::PutMode::Create,
                ..Default::default()
            },
        )
        .await;
    drop(guard);
    match result {
        Ok(_) => {
            let mut locked = cleanup
                .lock()
                .map_err(|_| DataFusionError::Internal("Poisoned cleanup mutex".into()))?;
            locked.guard.absorb(reg_guard);
            locked.cleanup.register_at(base.clone(), object_path);
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

fn estimate_literal_bytes(lit: &Literal) -> usize {
    match lit {
        Literal::Null => 0,
        Literal::Primitive(PrimitiveLiteral::String(s)) => s.len(),
        Literal::Primitive(PrimitiveLiteral::Binary(b)) => b.len(),
        Literal::Primitive(_) => 0,
        Literal::Struct(fields) => fields
            .iter()
            .map(|(name, inner)| {
                name.len()
                    .saturating_add(inner.as_ref().map_or(0, estimate_literal_bytes))
                    .saturating_add(std::mem::size_of::<(String, Option<Literal>)>())
            })
            .sum(),
        Literal::List(items) => items
            .iter()
            .map(|item| {
                item.as_ref()
                    .map_or(0, estimate_literal_bytes)
                    .saturating_add(std::mem::size_of::<Option<Literal>>())
            })
            .sum(),
        Literal::Map(entries) => entries
            .iter()
            .map(|(k, v)| {
                estimate_literal_bytes(k)
                    .saturating_add(v.as_ref().map_or(0, estimate_literal_bytes))
                    .saturating_add(std::mem::size_of::<(Literal, Option<Literal>)>())
            })
            .sum(),
    }
}

fn estimate_data_file_bytes(df: &DataFile) -> usize {
    let mut bytes = std::mem::size_of::<DataFile>()
        .saturating_add(df.file_path.len())
        .saturating_add(df.referenced_data_file.as_ref().map_or(0, String::len))
        .saturating_add(df.key_metadata.as_ref().map_or(0, Vec::len))
        .saturating_add(df.split_offsets.len().saturating_mul(8))
        .saturating_add(df.equality_ids.len().saturating_mul(4))
        .saturating_add(
            df.column_sizes
                .len()
                .saturating_add(df.value_counts.len())
                .saturating_add(df.null_value_counts.len())
                .saturating_add(df.nan_value_counts.len())
                .saturating_mul(24),
        );
    for value in &df.partition {
        bytes = bytes
            .saturating_add(std::mem::size_of::<Option<Literal>>())
            .saturating_add(value.as_ref().map_or(0, estimate_literal_bytes));
    }
    for datum in df.lower_bounds.values().chain(df.upper_bounds.values()) {
        bytes = bytes.saturating_add(std::mem::size_of::<(i32, Datum)>());
        match &datum.literal {
            PrimitiveLiteral::String(s) => bytes = bytes.saturating_add(s.len()),
            PrimitiveLiteral::Binary(b) => bytes = bytes.saturating_add(b.len()),
            _ => {}
        }
    }
    bytes
}

fn estimate_manifest_entry_bytes(entry: &ManifestEntry) -> usize {
    std::mem::size_of::<ManifestEntry>().saturating_add(estimate_data_file_bytes(&entry.data_file))
}

fn estimate_candidate_bytes(candidate: &CandidateDeleteEntry) -> usize {
    std::mem::size_of::<CandidateDeleteEntry>()
        .saturating_add(candidate.key.manifest_path.len())
        .saturating_add(estimate_data_file_bytes(&candidate.data_file))
}

fn estimate_live_data_file_bytes(file_path: &str) -> usize {
    std::mem::size_of::<(String, LiveDataFile)>()
        .saturating_add(file_path.len())
        .saturating_add(32)
}

impl StagedBytesGuard {
    fn empty(budget: Arc<SharedStagedBudget>) -> Self {
        Self { budget, bytes: 0 }
    }

    fn try_grow(&mut self, add: usize) -> Result<()> {
        self.budget.try_grow(add)?;
        self.bytes = self.bytes.saturating_add(add);
        Ok(())
    }
}

impl Drop for StagedBytesGuard {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
        self.bytes = 0;
    }
}

/// Budget-aware chunked Parquet sink that reserves each flushed `Bytes` chunk against both the
/// shared staged output budget and the coordinator memory tracker without copying into a growing
/// contiguous `Vec<u8>`.
struct BudgetedParquetBuffer {
    chunks: Vec<Bytes>,
    guard: StagedBytesGuard,
}

impl BudgetedParquetBuffer {
    fn new(budget: Arc<SharedStagedBudget>) -> Self {
        Self {
            chunks: Vec::new(),
            guard: StagedBytesGuard::empty(budget),
        }
    }

    fn into_parts(self) -> (object_store::PutPayload, StagedBytesGuard) {
        (object_store::PutPayload::from_iter(self.chunks), self.guard)
    }
}

impl AsyncFileWriter for BudgetedParquetBuffer {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            self.guard
                .try_grow(bs.len())
                .map_err(|error| ParquetError::External(Box::new(error)))?;
            self.chunks.push(bs);
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

struct TrackedPositionMap {
    entries: BTreeMap<String, (RoaringTreemap, usize)>,
    total_bytes: usize,
    guard: MemoryGuard,
}

impl TrackedPositionMap {
    fn new(tracker: Arc<CoordinatorMemoryTracker>) -> Self {
        Self {
            entries: BTreeMap::new(),
            total_bytes: 0,
            guard: MemoryGuard::new(tracker),
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn estimate_entry_bytes(path: &str, bitmap: &RoaringTreemap) -> usize {
        path.len()
            .saturating_add(64)
            .saturating_add(bitmap.serialized_size())
    }

    fn union_bitmap(&mut self, target_path: &str, bitmap: RoaringTreemap) -> Result<()> {
        if bitmap.is_empty() {
            return Ok(());
        }
        match self.entries.get_mut(target_path) {
            Some((existing, prev_bytes)) => {
                *existing |= bitmap;
                let new_bytes = Self::estimate_entry_bytes(target_path, existing);
                let next_total = self
                    .total_bytes
                    .saturating_sub(*prev_bytes)
                    .checked_add(new_bytes)
                    .ok_or_else(|| {
                        DataFusionError::Execution("Position map byte accounting overflow".into())
                    })?;
                self.guard.try_resize(next_total)?;
                *prev_bytes = new_bytes;
                self.total_bytes = next_total;
            }
            None => {
                let new_bytes = Self::estimate_entry_bytes(target_path, &bitmap);
                let next_total = self.total_bytes.checked_add(new_bytes).ok_or_else(|| {
                    DataFusionError::Execution("Position map byte accounting overflow".into())
                })?;
                self.guard.try_resize(next_total)?;
                self.entries
                    .insert(target_path.to_string(), (bitmap, new_bytes));
                self.total_bytes = next_total;
            }
        }
        Ok(())
    }

    fn insert_batch_positions(
        &mut self,
        batch_map: BTreeMap<String, RoaringTreemap>,
    ) -> Result<()> {
        for (path, bitmap) in batch_map {
            self.union_bitmap(&path, bitmap)?;
        }
        Ok(())
    }

    fn into_parts(
        self,
    ) -> (
        std::collections::btree_map::IntoIter<String, (RoaringTreemap, usize)>,
        MemoryGuard,
    ) {
        (self.entries.into_iter(), self.guard)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RewriteJobOrder {
    None,
    BytesAsc,
    BytesDesc,
    FilesAsc,
    FilesDesc,
}

impl RewriteJobOrder {
    fn parse(raw: &str) -> Result<Self> {
        let normalized = raw.replacen('-', "_", 1).to_ascii_uppercase();
        match normalized.as_str() {
            "NONE" => Ok(Self::None),
            "BYTES_ASC" => Ok(Self::BytesAsc),
            "BYTES_DESC" => Ok(Self::BytesDesc),
            "FILES_ASC" => Ok(Self::FilesAsc),
            "FILES_DESC" => Ok(Self::FilesDesc),
            _ => plan_err!("Invalid rewrite job order name: {raw}"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PositionDeleteGranularity {
    File,
    Partition,
}

impl PositionDeleteGranularity {
    fn from_properties(properties: &HashMap<String, String>) -> Result<Self> {
        match properties
            .get(DELETE_GRANULARITY_PROPERTY)
            .map(String::as_str)
        {
            None => Ok(Self::Partition),
            Some(value) if value.eq_ignore_ascii_case("file") => Ok(Self::File),
            Some(value) if value.eq_ignore_ascii_case("partition") => Ok(Self::Partition),
            Some(value) => plan_err!("Unknown delete granularity: {value}"),
        }
    }
}

#[derive(Clone, Debug)]
struct RawRewriteOptions {
    rewrite_all: bool,
    target_file_size: Option<u64>,
    min_file_size: Option<u64>,
    max_file_size: Option<u64>,
    min_input_files: usize,
    max_file_group_size: u64,
    max_file_group_input_files: usize,
    max_concurrent_file_groups: usize,
    job_order: RewriteJobOrder,
    partial_progress_enabled: bool,
    partial_progress_max_commits: usize,
}

#[derive(Clone, Debug)]
struct ResolvedRewriteOptions {
    rewrite_all: bool,
    target_file_size: u64,
    min_file_size: u64,
    max_file_size: u64,
    write_max_file_size: u64,
    min_input_files: usize,
    max_file_group_size: u64,
    max_file_group_input_files: usize,
    max_concurrent_file_groups: usize,
    job_order: RewriteJobOrder,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DeleteEntryKey {
    manifest_path: String,
    manifest_ordinal: usize,
}

#[derive(Clone, Debug)]
struct CandidateDeleteEntry {
    key: DeleteEntryKey,
    data_file: DataFile,
    size_bytes: u64,
    data_sequence_number: i64,
}

#[derive(Clone, Debug)]
struct PlannedDeleteGroup {
    partition_key: PartitionKey,
    spec_id: i32,
    partition: Vec<Option<Literal>>,
    entries: Vec<CandidateDeleteEntry>,
    input_bytes: u64,
    max_data_sequence_number: i64,
}

#[derive(Clone, Copy, Debug)]
struct LiveDataFile {
    sequence_number: i64,
    record_count: u64,
}

struct GroupCollectedDeletes {
    group: PlannedDeleteGroup,
    tracked: TrackedPositionMap,
}

struct AddedDeleteEntry {
    data_file: DataFile,
    data_sequence_number: i64,
}

pub(crate) struct RewritePositionDeleteFiles {
    raw_options: RawRewriteOptions,
    predicate: Option<Predicate>,
    batch_filter: Option<Vec<Vec<DeleteFileIdentity>>>,
    memory_tracker: Option<Arc<CoordinatorMemoryTracker>>,
}

#[derive(Default)]
struct PartialProgressSummary {
    total_rewritten_files: usize,
    total_added_files: usize,
    total_rewritten_bytes: u64,
    total_added_bytes: u64,
    succeeded_batches: usize,
    first_error: Option<DataFusionError>,
}

impl PartialProgressSummary {
    fn record_success(
        &mut self,
        rewritten_files: usize,
        added_files: usize,
        rewritten_bytes: u64,
        added_bytes: u64,
    ) -> Result<()> {
        self.total_rewritten_files = self
            .total_rewritten_files
            .checked_add(rewritten_files)
            .ok_or_else(|| {
                DataFusionError::Execution("Rewritten delete file count overflow".into())
            })?;
        self.total_added_files = self
            .total_added_files
            .checked_add(added_files)
            .ok_or_else(|| DataFusionError::Execution("Added delete file count overflow".into()))?;
        self.total_rewritten_bytes = self
            .total_rewritten_bytes
            .checked_add(rewritten_bytes)
            .ok_or_else(|| {
                DataFusionError::Execution("Rewritten delete byte count overflow".into())
            })?;
        self.total_added_bytes = self
            .total_added_bytes
            .checked_add(added_bytes)
            .ok_or_else(|| DataFusionError::Execution("Added delete byte count overflow".into()))?;
        if rewritten_files > 0 || added_files > 0 {
            self.succeeded_batches += 1;
        }
        Ok(())
    }

    fn record_failure(&mut self, error: DataFusionError) {
        if self.first_error.is_none() {
            self.first_error = Some(error);
        }
    }

    fn finish(self) -> Result<(usize, usize, u64, u64)> {
        if self.succeeded_batches == 0
            && let Some(error) = self.first_error
        {
            return Err(error);
        }
        Ok((
            self.total_rewritten_files,
            self.total_added_files,
            self.total_rewritten_bytes,
            self.total_added_bytes,
        ))
    }
}

struct TrackedPartialProgressBatches {
    batches: VecDeque<(Vec<Vec<DeleteFileIdentity>>, usize)>,
    guard: MemoryGuard,
}

impl TrackedPartialProgressBatches {
    fn empty(tracker: Arc<CoordinatorMemoryTracker>) -> Self {
        Self {
            batches: VecDeque::new(),
            guard: MemoryGuard::new(tracker),
        }
    }

    fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }
}

fn estimate_delete_file_identity_bytes(id: &DeleteFileIdentity) -> usize {
    std::mem::size_of::<DeleteFileIdentity>().saturating_add(id.file_path.len())
}

pub(super) async fn plan_predicate(
    session: &dyn Session,
    info: SourceInfo,
    mut predicates: Vec<LakeProcedurePredicate>,
    invocation: &LakeProcedureInvocation,
) -> Result<Option<Predicate>> {
    let _ = parse_raw_options(invocation)?;
    if predicates.len() > 1 {
        return plan_err!("rewrite_position_delete_files accepts at most one where predicate");
    }
    let Some(predicate) = predicates.pop() else {
        return Ok(None);
    };
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let current_schema = table.metadata().current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata is missing the current schema".to_string())
    })?;
    let df_schema = Arc::new(DFSchema::try_from(predicate.schema)?);
    let context = SimplifyContextBuilder::default()
        .with_schema(Arc::clone(&df_schema))
        .with_config_options(Arc::new(session.config_options().clone()))
        .with_query_execution_start_time(session.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
    let simplified = simplifier.simplify(simplifier.coerce(predicate.expr, &df_schema)?)?;
    let converted = Predicate::new(current_schema, &simplified);
    if !converted.supported() {
        return plan_err!(
            "Cannot convert Spark filter to Iceberg predicate: {}",
            simplified
        );
    }
    Ok(Some(converted))
}

impl RewritePositionDeleteFiles {
    pub(super) fn from_invocation(
        invocation: &LakeProcedureInvocation,
        predicate: Option<Predicate>,
    ) -> Result<Self> {
        let raw_options = parse_raw_options(invocation)?;
        Ok(Self {
            raw_options,
            predicate,
            batch_filter: None,
            memory_tracker: None,
        })
    }

    pub(crate) async fn execute(
        self,
        ctx: &TaskContext,
        table_url: &Url,
        table_properties: &[(String, String)],
        lakehouse_table: Option<&sail_common_datafusion::catalog::LakehouseExecutionContext>,
        output_schema: SchemaRef,
    ) -> Result<RecordBatch> {
        if !self.raw_options.partial_progress_enabled {
            return commit_snapshot_operation(
                ctx,
                table_url,
                table_properties,
                lakehouse_table,
                self,
                output_schema,
            )
            .await;
        }
        let memory_tracker =
            CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);
        let (store, metadata) =
            load_commit_metadata(ctx, table_url, table_properties, lakehouse_table).await?;
        let mut planned = self
            .plan_partial_progress_batches(&store, &metadata, Arc::clone(&memory_tracker))
            .await?;
        if planned.is_empty() {
            return build_output(output_schema, 0, 0, 0, 0);
        }
        let mut summary = PartialProgressSummary::default();

        while let Some((batch_groups, batch_bytes)) = planned.batches.pop_front() {
            let batch_op = Self {
                raw_options: self.raw_options.clone(),
                predicate: self.predicate.clone(),
                batch_filter: Some(batch_groups),
                memory_tracker: Some(Arc::clone(&memory_tracker)),
            };
            let result = commit_snapshot_operation(
                ctx,
                table_url,
                table_properties,
                lakehouse_table,
                batch_op,
                output_schema.clone(),
            )
            .await;
            planned.guard.shrink_by(batch_bytes);
            match result {
                Ok(batch_output) => {
                    let (rewritten_files, added_files, rewritten_bytes, added_bytes) =
                        extract_output_counts(&batch_output)?;
                    summary.record_success(
                        rewritten_files,
                        added_files,
                        rewritten_bytes,
                        added_bytes,
                    )?;
                }
                Err(error) => {
                    if is_fatal_partial_progress_error(&error) {
                        return Err(error);
                    }
                    log::warn!(
                        "rewrite_position_delete_files partial-progress batch failed and will be skipped: {error}"
                    );
                    summary.record_failure(error);
                }
            }
        }
        drop(planned);
        let (total_rewritten_files, total_added_files, total_rewritten_bytes, total_added_bytes) =
            summary.finish()?;
        build_output(
            output_schema,
            total_rewritten_files,
            total_added_files,
            total_rewritten_bytes,
            total_added_bytes,
        )
    }

    async fn plan_partial_progress_batches(
        &self,
        store: &StoreContext,
        metadata: &TableMetadata,
        memory_tracker: Arc<CoordinatorMemoryTracker>,
    ) -> Result<TrackedPartialProgressBatches> {
        let Some(parent) = metadata.current_snapshot() else {
            return Ok(TrackedPartialProgressBatches::empty(memory_tracker));
        };
        if parent.key_id.is_some() || !metadata.encryption_keys.is_empty() {
            return not_impl_err!(
                "rewrite_position_delete_files does not support encrypted table metadata"
            );
        }
        let options = resolve_options(&self.raw_options, &metadata.properties)?;
        if metadata.format_version == FormatVersion::V1 {
            return Ok(TrackedPartialProgressBatches::empty(memory_tracker));
        }
        if metadata.format_version != FormatVersion::V3 {
            validate_v2_delete_format(&metadata.properties)?;
            PositionDeleteGranularity::from_properties(&metadata.properties)?;
        }
        let specs_by_id: HashMap<i32, _> = metadata
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let read_budget = ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES);
        let delete_manifests = scan_manifests_with_budget(
            store,
            metadata,
            &ManifestScope {
                snapshots: SnapshotScope::Current,
                content: Some(ManifestContentType::Deletes),
            },
            &read_budget,
        )
        .await?;
        if delete_manifests.is_empty() {
            return Ok(TrackedPartialProgressBatches::empty(memory_tracker));
        }
        let mut to_read = Vec::new();
        for descriptor in delete_manifests {
            let spec = specs_by_id
                .get(&descriptor.partition_spec_id)
                .copied()
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Delete manifest {} references unknown partition spec {}",
                        descriptor.manifest_path, descriptor.partition_spec_id
                    ))
                })?;
            let manifest_may_match = match (&self.predicate, descriptor.partitions.as_deref()) {
                (Some(predicate), Some(summaries)) => {
                    predicate.manifest(spec, summaries).may_match()
                }
                _ => true,
            };
            if manifest_may_match {
                to_read.push((descriptor, spec));
            }
        }
        let mut matching_candidates = Vec::new();
        let mut candidates_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
        let mut loaded = futures::stream::iter(
            to_read
                .into_iter()
                .map(|(descriptor, spec)| {
                    let read_budget = &read_budget;
                    let tracker = Arc::clone(&memory_tracker);
                    async move {
                        let (_, entries, _) = read_entries(store, &descriptor, read_budget).await?;
                        let mut manifest_guard = MemoryGuard::new(tracker);
                        let manifest_bytes: usize =
                            entries.iter().map(estimate_manifest_entry_bytes).sum();
                        manifest_guard.try_grow(manifest_bytes)?;
                        Ok::<_, DataFusionError>((descriptor, spec, entries, manifest_guard))
                    }
                })
                .collect::<Vec<_>>(),
        )
        .buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        while let Some((descriptor, spec, entries, manifest_guard)) = loaded.try_next().await? {
            for (ordinal, entry) in entries.into_iter().enumerate() {
                if !EntrySelection::live().matches(&entry)
                    || entry.data_file.content != DataContentType::PositionDeletes
                {
                    continue;
                }
                let seq = entry.sequence_number.ok_or_else(|| {
                    DataFusionError::Execution(
                        "Live position delete manifest entry is missing data sequence number"
                            .into(),
                    )
                })?;
                let size_bytes = delete_entry_size(&entry.data_file)?;
                let candidate = CandidateDeleteEntry {
                    key: DeleteEntryKey {
                        manifest_path: descriptor.manifest_path.clone(),
                        manifest_ordinal: ordinal,
                    },
                    data_file: entry.data_file,
                    size_bytes,
                    data_sequence_number: seq,
                };
                if !(metadata.format_version == FormatVersion::V3
                    && candidate.data_file.is_deletion_vector())
                    && self.predicate.as_ref().is_none_or(|pred| {
                        pred.partition(spec, &candidate.data_file.partition)
                            .may_match()
                    })
                {
                    candidates_guard.try_grow(estimate_candidate_bytes(&candidate))?;
                    matching_candidates.push(candidate);
                }
            }
            drop(manifest_guard);
        }
        drop(loaded);
        if matching_candidates.is_empty() {
            return Ok(TrackedPartialProgressBatches::empty(memory_tracker));
        }
        let planned_groups = select_delete_groups(matching_candidates, &options)?;
        partition_groups_for_partial_progress_tracked(
            planned_groups,
            self.raw_options.partial_progress_max_commits,
            candidates_guard,
            memory_tracker,
        )
    }

    pub(crate) async fn prepare(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        table_url: &Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
    ) -> Result<PreparedPositionDeleteRewrite> {
        let tracker = self.memory_tracker.clone().unwrap_or_else(|| {
            CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES)
        });
        self.prepare_with_limits(
            ctx,
            store,
            table_url,
            metadata,
            output_schema,
            ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
            tracker,
            MAX_OUTPUT_BYTES,
        )
        .await
    }

    #[expect(clippy::too_many_arguments)]
    async fn prepare_with_limits(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        table_url: &Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
        read_budget: ManifestReadBudget,
        memory_tracker: Arc<CoordinatorMemoryTracker>,
        max_output_bytes: usize,
    ) -> Result<PreparedPositionDeleteRewrite> {
        let cleanup = Arc::new(Mutex::new(TrackedCleanup::new(
            store.clone(),
            Arc::clone(&memory_tracker),
        )));
        match self
            .prepare_with_limits_inner(
                ctx,
                store,
                table_url,
                metadata,
                output_schema,
                read_budget,
                Arc::clone(&memory_tracker),
                max_output_bytes,
                &cleanup,
            )
            .await
        {
            Ok(operation) => {
                let taken = {
                    let mut guard = cleanup
                        .lock()
                        .map_err(|_| DataFusionError::Internal("Poisoned cleanup mutex".into()))?;
                    guard.take(store.clone(), Arc::clone(&memory_tracker))
                };
                Ok(PreparedPositionDeleteRewrite {
                    operation,
                    cleanup: taken.cleanup,
                    cleanup_guard: taken.guard,
                })
            }
            Err(error) => {
                let taken = cleanup
                    .lock()
                    .ok()
                    .map(|mut guard| guard.take(store.clone(), Arc::clone(&memory_tracker)));
                if let Some(mut tracked) = taken {
                    tracked.cleanup.cleanup().await;
                    drop(tracked.guard);
                }
                Err(error)
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn prepare_with_limits_inner(
        &self,
        ctx: &TaskContext,
        store: &StoreContext,
        table_url: &Url,
        metadata: &TableMetadata,
        output_schema: SchemaRef,
        read_budget: ManifestReadBudget,
        memory_tracker: Arc<CoordinatorMemoryTracker>,
        max_output_bytes: usize,
        cleanup: &Arc<Mutex<TrackedCleanup>>,
    ) -> Result<PreparedSnapshotOperation> {
        let custom_snapshot_properties = session_snapshot_properties(ctx.session_config())
            .map_err(|error| DataFusionError::Plan(error.to_string()))?;
        let empty = || -> Result<PreparedSnapshotOperation> {
            Ok(PreparedSnapshotOperation {
                changed: false,
                requirements: vec![],
                updates: vec![],
                staged_files: vec![],
                output: build_output(output_schema.clone(), 0, 0, 0, 0)?,
            })
        };

        let Some(parent) = metadata.current_snapshot() else {
            return empty();
        };
        if parent.key_id.is_some() || !metadata.encryption_keys.is_empty() {
            return not_impl_err!(
                "rewrite_position_delete_files does not support encrypted table metadata"
            );
        }

        let options = resolve_options(&self.raw_options, &metadata.properties)?;
        if metadata.format_version == FormatVersion::V1 {
            return empty();
        }
        let granularity = if metadata.format_version == FormatVersion::V3 {
            PositionDeleteGranularity::File
        } else {
            validate_v2_delete_format(&metadata.properties)?;
            PositionDeleteGranularity::from_properties(&metadata.properties)?
        };
        let data_url =
            write_location::resolve_data_location_from_properties(&metadata.properties, table_url)?;
        let data_url = DataLocation::new(data_url, table_url, &metadata.properties);

        let current_schema = metadata.current_schema().ok_or_else(|| {
            DataFusionError::Execution("Iceberg table metadata is missing current schema".into())
        })?;
        let specs_by_id: HashMap<i32, _> = metadata
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();

        let manifests = scan_manifests_with_budget(
            store,
            metadata,
            &ManifestScope {
                snapshots: SnapshotScope::Current,
                content: None,
            },
            &read_budget,
        )
        .await?;

        let mut data_manifests = Vec::new();
        let mut delete_manifests = Vec::new();
        for manifest in manifests {
            match manifest.content {
                ManifestContentType::Data => data_manifests.push(manifest),
                ManifestContentType::Deletes => delete_manifests.push(manifest),
            }
        }
        if delete_manifests.is_empty() {
            return empty();
        }

        let mut loaded_delete_manifests = Vec::with_capacity(delete_manifests.len());
        let mut manifests_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
        let mut untouched_delete_manifests = Vec::new();
        let mut source_schema_by_spec: HashMap<i32, (Arc<IcebergSchema>, i32)> = HashMap::new();
        let mut matching_candidates = Vec::new();
        let mut all_live_puffin_by_partition: HashMap<PartitionKey, Vec<CandidateDeleteEntry>> =
            HashMap::new();
        let mut all_live_legacy_by_partition: HashMap<PartitionKey, Vec<CandidateDeleteEntry>> =
            HashMap::new();
        let mut candidates_guard = MemoryGuard::new(Arc::clone(&memory_tracker));

        enum DeleteManifestLoad {
            Untouched(ManifestFile),
            Loaded {
                descriptor: ManifestFile,
                spec: PartitionSpec,
                manifest_metadata: ManifestMetadata,
                entries: Vec<ManifestEntry>,
                entries_bytes: usize,
                guard: MemoryGuard,
            },
        }

        let mut delete_tasks = Vec::with_capacity(delete_manifests.len());
        for descriptor in delete_manifests {
            let spec = specs_by_id
                .get(&descriptor.partition_spec_id)
                .copied()
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Delete manifest {} references unknown partition spec {}",
                        descriptor.manifest_path, descriptor.partition_spec_id
                    ))
                })?;
            let manifest_may_match = match (&self.predicate, descriptor.partitions.as_deref()) {
                (Some(predicate), Some(summaries)) => {
                    predicate.manifest(spec, summaries).may_match()
                }
                _ => true,
            };
            delete_tasks.push((descriptor, spec, manifest_may_match));
        }

        let delete_futures: Vec<_> = delete_tasks
            .into_iter()
            .map(|(mut descriptor, spec, manifest_may_match)| {
                let read_budget = &read_budget;
                let tracker = Arc::clone(&memory_tracker);
                async move {
                    if !manifest_may_match {
                        if missing_counts(&descriptor) {
                            let (_, entries, _) =
                                read_entries(store, &descriptor, read_budget).await?;
                            let mut temp_guard = MemoryGuard::new(tracker);
                            let entry_bytes: usize =
                                entries.iter().map(estimate_manifest_entry_bytes).sum();
                            temp_guard.try_grow(entry_bytes)?;
                            populate_counts(&mut descriptor, &entries)?;
                        }
                        return Ok::<_, DataFusionError>(DeleteManifestLoad::Untouched(descriptor));
                    }
                    let (manifest_metadata, entries, _) =
                        read_entries(store, &descriptor, read_budget).await?;
                    let entries_bytes: usize =
                        entries.iter().map(estimate_manifest_entry_bytes).sum();
                    let mut guard = MemoryGuard::new(tracker);
                    guard.try_grow(entries_bytes)?;
                    if missing_counts(&descriptor) {
                        populate_counts(&mut descriptor, &entries)?;
                    }
                    Ok(DeleteManifestLoad::Loaded {
                        descriptor,
                        spec: spec.clone(),
                        manifest_metadata,
                        entries,
                        entries_bytes,
                        guard,
                    })
                }
            })
            .collect();
        let mut delete_stream =
            futures::stream::iter(delete_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);

        while let Some(item) = delete_stream.try_next().await? {
            let (descriptor, spec, mut manifest_metadata, entries, manifest_entries_bytes, guard) =
                match item {
                    DeleteManifestLoad::Untouched(descriptor) => {
                        untouched_delete_manifests.push(descriptor);
                        continue;
                    }
                    DeleteManifestLoad::Loaded {
                        descriptor,
                        spec,
                        manifest_metadata,
                        entries,
                        entries_bytes,
                        guard,
                    } => (
                        descriptor,
                        spec,
                        manifest_metadata,
                        entries,
                        entries_bytes,
                        guard,
                    ),
                };
            manifests_guard.absorb(guard);
            manifest_metadata.format_version = metadata.format_version;
            if spec_sources_present(&spec, &manifest_metadata.schema) {
                source_schema_by_spec
                    .entry(descriptor.partition_spec_id)
                    .or_insert_with(|| {
                        (
                            Arc::clone(&manifest_metadata.schema),
                            manifest_metadata.schema_id,
                        )
                    });
            }

            for (ordinal, entry) in entries.iter().enumerate() {
                if !EntrySelection::live().matches(entry) {
                    continue;
                }
                if entry.data_file.content != DataContentType::PositionDeletes {
                    continue;
                }
                let seq = entry.sequence_number.ok_or_else(|| {
                    DataFusionError::Execution(
                        "Live position delete manifest entry is missing data sequence number"
                            .into(),
                    )
                })?;
                let size_bytes = delete_entry_size(&entry.data_file)?;
                let candidate = CandidateDeleteEntry {
                    key: DeleteEntryKey {
                        manifest_path: descriptor.manifest_path.clone(),
                        manifest_ordinal: ordinal,
                    },
                    data_file: entry.data_file.clone(),
                    size_bytes,
                    data_sequence_number: seq,
                };
                let candidate_bytes = estimate_candidate_bytes(&candidate);
                if candidate.data_file.is_deletion_vector() {
                    let pkey = PartitionKey::new(
                        candidate.data_file.partition_spec_id,
                        &candidate.data_file.partition,
                    );
                    candidates_guard.try_grow(candidate_bytes)?;
                    all_live_puffin_by_partition
                        .entry(pkey)
                        .or_default()
                        .push(candidate.clone());
                } else if metadata.format_version == FormatVersion::V3 {
                    let pkey = PartitionKey::new(
                        candidate.data_file.partition_spec_id,
                        &candidate.data_file.partition,
                    );
                    candidates_guard.try_grow(candidate_bytes)?;
                    all_live_legacy_by_partition
                        .entry(pkey)
                        .or_default()
                        .push(candidate.clone());
                }
                // In format-version 3, native Puffin deletion vectors are excluded from initial
                // rewrite candidates and only merged when an applicable legacy delete file is
                // upgraded for the same target data file.
                if !(metadata.format_version == FormatVersion::V3
                    && candidate.data_file.is_deletion_vector())
                    && self.predicate.as_ref().is_none_or(|pred| {
                        pred.partition(&spec, &entry.data_file.partition)
                            .may_match()
                    })
                {
                    candidates_guard.try_grow(candidate_bytes)?;
                    matching_candidates.push(candidate);
                }
            }
            loaded_delete_manifests.push((
                descriptor,
                manifest_metadata,
                entries,
                manifest_entries_bytes,
            ));
        }

        if matching_candidates.is_empty() {
            return empty();
        }

        let planned_groups = match self.batch_filter.as_deref() {
            Some(batch_groups) => select_batch_groups(matching_candidates, batch_groups)?,
            None => select_delete_groups(matching_candidates, &options)?,
        };
        if planned_groups.is_empty() {
            return empty();
        }
        let retained_candidate_bytes: usize = planned_groups
            .iter()
            .flat_map(|group| group.entries.iter())
            .chain(all_live_puffin_by_partition.values().flatten())
            .chain(all_live_legacy_by_partition.values().flatten())
            .map(estimate_candidate_bytes)
            .sum();
        candidates_guard.try_resize(retained_candidate_bytes)?;

        let affected_partitions: HashSet<PartitionKey> = planned_groups
            .iter()
            .map(|group| group.partition_key.clone())
            .collect();
        let affected_spec_ids: HashSet<i32> =
            planned_groups.iter().map(|group| group.spec_id).collect();

        // Read each required data manifest at most once through `read_budget`, populating any
        // missing counts and indexing live data files for affected partitions in a single pass.
        let mut live_data_files: HashMap<PartitionKey, HashMap<String, LiveDataFile>> =
            HashMap::new();
        let mut live_data_files_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
        let mut data_tasks = Vec::new();
        for (idx, descriptor) in data_manifests.iter().enumerate() {
            let needs_counts = missing_counts(descriptor);
            let manifest_may_match = match (
                &self.predicate,
                specs_by_id.get(&descriptor.partition_spec_id).copied(),
                descriptor.partitions.as_deref(),
            ) {
                (Some(predicate), Some(spec), Some(summaries)) => {
                    predicate.manifest(spec, summaries).may_match()
                }
                _ => true,
            };
            let needs_index =
                affected_spec_ids.contains(&descriptor.partition_spec_id) && manifest_may_match;
            if needs_counts || needs_index {
                data_tasks.push((idx, descriptor.clone(), needs_counts, needs_index));
            }
        }
        let data_futures: Vec<_> = data_tasks
            .into_iter()
            .map(|(idx, descriptor, needs_counts, needs_index)| {
                let read_budget = &read_budget;
                let tracker = Arc::clone(&memory_tracker);
                async move {
                    let (_, entries, _) = read_entries(store, &descriptor, read_budget).await?;
                    let mut data_manifest_guard = MemoryGuard::new(tracker);
                    let manifest_bytes: usize =
                        entries.iter().map(estimate_manifest_entry_bytes).sum();
                    data_manifest_guard.try_grow(manifest_bytes)?;
                    Ok::<_, DataFusionError>((
                        idx,
                        needs_counts,
                        needs_index,
                        entries,
                        data_manifest_guard,
                    ))
                }
            })
            .collect();
        let mut data_stream =
            futures::stream::iter(data_futures).buffered(DEFAULT_MANIFEST_FETCH_CONCURRENCY);
        while let Some((idx, needs_counts, needs_index, entries, data_manifest_guard)) =
            data_stream.try_next().await?
        {
            if needs_counts {
                populate_counts(&mut data_manifests[idx], &entries)?;
            }
            if needs_index {
                for entry in entries {
                    if !EntrySelection::live().matches(&entry)
                        || entry.data_file.content != DataContentType::Data
                    {
                        continue;
                    }
                    let pkey = PartitionKey::new(
                        entry.data_file.partition_spec_id,
                        &entry.data_file.partition,
                    );
                    if !affected_partitions.contains(&pkey) {
                        continue;
                    }
                    let seq = entry.sequence_number.unwrap_or(0);
                    let entry_bytes = estimate_live_data_file_bytes(&entry.data_file.file_path);
                    let partition_map = live_data_files.entry(pkey).or_default();
                    if !partition_map.contains_key(&entry.data_file.file_path) {
                        live_data_files_guard.try_grow(entry_bytes)?;
                    }
                    partition_map.insert(
                        entry.data_file.file_path,
                        LiveDataFile {
                            sequence_number: seq,
                            record_count: entry.data_file.record_count,
                        },
                    );
                }
            }
            drop(data_manifest_guard);
        }

        let format_version = metadata.format_version;
        let live_data_files = Arc::new(live_data_files);
        let staged_budget = SharedStagedBudget::new(max_output_bytes, Arc::clone(&memory_tracker));
        let mut replaced_keys: HashSet<DeleteEntryKey> = HashSet::new();
        let mut rewritten_files_count: usize = 0;
        let mut rewritten_bytes_count: u64 = 0;
        let mut added_entries: Vec<AddedDeleteEntry> = Vec::new();
        let mut added_entries_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
        let mut changed_partitions: HashSet<PartitionKey> = HashSet::new();

        if metadata.format_version == FormatVersion::V3 {
            // Stream V3 groups incrementally and flush/drop each partition's merged bitmaps as
            // soon as the final group in that partition completes.
            struct PartitionDvState {
                spec_id: i32,
                partition: Vec<Option<Literal>>,
                tracked: TrackedPositionMap,
                max_seq_by_file: HashMap<String, i64>,
            }

            let mut remaining_in_partition: HashMap<PartitionKey, usize> = HashMap::new();
            for group in &planned_groups {
                *remaining_in_partition
                    .entry(group.partition_key.clone())
                    .or_insert(0) += 1;
            }

            let group_futures: Vec<_> = planned_groups
                .into_iter()
                .map(|group| {
                    let store = store.clone();
                    let live_data_files = Arc::clone(&live_data_files);
                    let tracker = Arc::clone(&memory_tracker);
                    async move {
                        let live_in_partition = live_data_files.get(&group.partition_key);
                        let tracked = collect_group_positions(
                            &store,
                            &group,
                            live_in_partition,
                            format_version,
                            tracker,
                        )
                        .await?;
                        Ok::<_, DataFusionError>(GroupCollectedDeletes { group, tracked })
                    }
                })
                .collect();

            let puffin_target = usize::try_from(options.write_max_file_size).unwrap_or(usize::MAX);
            let mut by_partition: HashMap<PartitionKey, PartitionDvState> = HashMap::new();
            let mut group_stream =
                futures::stream::iter(group_futures).buffered(options.max_concurrent_file_groups);

            while let Some(item) = group_stream.try_next().await? {
                record_replaced_entries(
                    &item.group.entries,
                    &mut replaced_keys,
                    &mut rewritten_files_count,
                    &mut rewritten_bytes_count,
                )?;
                let pkey = item.group.partition_key.clone();
                changed_partitions.insert(pkey.clone());

                let state = by_partition
                    .entry(pkey.clone())
                    .or_insert_with(|| PartitionDvState {
                        spec_id: item.group.spec_id,
                        partition: item.group.partition.clone(),
                        tracked: TrackedPositionMap::new(Arc::clone(&memory_tracker)),
                        max_seq_by_file: HashMap::new(),
                    });
                let group_max_seq = item.group.max_data_sequence_number;
                let (mut entries_iter, mut item_guard) = item.tracked.into_parts();
                for (file_path, (positions, entry_bytes)) in &mut entries_iter {
                    item_guard.shrink_by(entry_bytes);
                    if !positions.is_empty() {
                        state
                            .max_seq_by_file
                            .entry(file_path.clone())
                            .and_modify(|seq| *seq = (*seq).max(group_max_seq))
                            .or_insert(group_max_seq);
                        state.tracked.union_bitmap(&file_path, positions)?;
                    }
                }
                drop(item_guard);

                let rem = remaining_in_partition.get_mut(&pkey).ok_or_else(|| {
                    DataFusionError::Internal("Missing V3 partition group counter".into())
                })?;
                *rem -= 1;
                if *rem > 0 {
                    continue;
                }

                let Some(mut state) = by_partition.remove(&pkey) else {
                    continue;
                };
                if let Some(existing_legacy) = all_live_legacy_by_partition.get(&pkey)
                    && !state.max_seq_by_file.is_empty()
                {
                    let target_paths: HashSet<String> =
                        state.max_seq_by_file.keys().cloned().collect();
                    let live_in_partition = live_data_files.get(&pkey);
                    for legacy_entry in existing_legacy {
                        if replaced_keys.contains(&legacy_entry.key) {
                            continue;
                        }
                        if let Some(ref_path) =
                            legacy_entry.data_file.referenced_data_file.as_deref()
                            && !target_paths.contains(ref_path)
                        {
                            continue;
                        }
                        let PositionDeleteFile::File {
                            path,
                            size,
                            file_format,
                        } = PositionDeleteFile::try_from(&legacy_entry.data_file)?
                        else {
                            continue;
                        };
                        if file_format != DataFileFormat::Parquet {
                            return not_impl_err!(
                                "Unsupported Iceberg position delete file format {:?}: {path}",
                                file_format
                            );
                        }
                        let Some(live_files) = live_in_partition else {
                            continue;
                        };
                        let mut target_filter = LegacyTargetFilter {
                            target_paths: &target_paths,
                            max_seq_by_file: &mut state.max_seq_by_file,
                        };
                        let outcome = read_parquet_position_deletes(
                            store,
                            ParquetDeleteSource {
                                path: &path,
                                size,
                                sequence_number: legacy_entry.data_sequence_number,
                            },
                            live_files,
                            false,
                            &memory_tracker,
                            &mut state.tracked,
                            Some(&mut target_filter),
                        )
                        .await?;
                        if outcome.matched_target && !outcome.has_other_live_targets {
                            record_replaced_entries(
                                std::slice::from_ref(legacy_entry),
                                &mut replaced_keys,
                                &mut rewritten_files_count,
                                &mut rewritten_bytes_count,
                            )?;
                        }
                    }
                }
                if let Some(existing_dvs) = all_live_puffin_by_partition.get(&pkey) {
                    for dv_entry in existing_dvs {
                        if replaced_keys.contains(&dv_entry.key) {
                            continue;
                        }
                        let Some(target_path) = dv_entry.data_file.referenced_data_file.as_deref()
                        else {
                            continue;
                        };
                        let Some(max_seq) = state.max_seq_by_file.get_mut(target_path) else {
                            continue;
                        };
                        if let Some(live_file) = live_data_files
                            .get(&pkey)
                            .and_then(|files| files.get(target_path))
                            && live_file.sequence_number <= dv_entry.data_sequence_number
                        {
                            let PositionDeleteFile::DeletionVector {
                                path,
                                range,
                                cardinality,
                            } = PositionDeleteFile::try_from(&dv_entry.data_file)?
                            else {
                                return exec_err!("Expected deletion vector descriptor");
                            };
                            let mut blob_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
                            let blob_bytes = usize::try_from(range.end.saturating_sub(range.start))
                                .unwrap_or(usize::MAX);
                            blob_guard.try_resize(blob_bytes)?;
                            let bitmap =
                                read_deletion_vector(store, &path, range, cardinality).await?;
                            drop(blob_guard);
                            state.tracked.union_bitmap(target_path, bitmap)?;
                        }
                        *max_seq = (*max_seq).max(dv_entry.data_sequence_number);
                        if replaced_keys.insert(dv_entry.key.clone()) {
                            rewritten_files_count += 1;
                            rewritten_bytes_count = rewritten_bytes_count
                                .checked_add(dv_entry.size_bytes)
                                .ok_or_else(|| {
                                    DataFusionError::Execution(
                                        "Rewritten delete byte count overflow".into(),
                                    )
                                })?;
                        }
                    }
                }

                if state.tracked.is_empty() {
                    continue;
                }
                let (state_entries, mut state_guard) = state.tracked.into_parts();
                let mut encoder = DeletionVectorEncoder::new(&data_url, puffin_target);
                let mut encoder_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
                for (file_path, (positions, entry_bytes)) in state_entries {
                    if positions.is_empty() {
                        state_guard.shrink_by(entry_bytes);
                        continue;
                    }
                    if let Some(live_file) = live_data_files
                        .get(&pkey)
                        .and_then(|files| files.get(&file_path))
                        && positions
                            .max()
                            .is_some_and(|pos| pos >= live_file.record_count)
                    {
                        return exec_err!(
                            "Iceberg deletion vector position exceeds the data file row count: {file_path}"
                        );
                    }
                    let rolled = encoder.push(DeletionVector {
                        referenced_data_file: file_path,
                        partition_spec_id: state.spec_id,
                        partition: state.partition.clone(),
                        positions,
                    })?;
                    // Release the consumed source bitmap reservation before charging the encoded
                    // Puffin buffer or staged output so input and output are not double-counted.
                    state_guard.shrink_by(entry_bytes);
                    encoder_guard.try_resize(encoder.memory_size())?;
                    if let Some(puffin_file) = rolled {
                        let guard = staged_budget.try_reserve(puffin_file.bytes.len())?;
                        stage_object_now(
                            store,
                            cleanup,
                            &puffin_file.file_path,
                            puffin_file.bytes,
                            guard,
                        )
                        .await?;
                        for df in puffin_file.entries {
                            let ref_path = df.referenced_data_file.as_deref().unwrap_or_default();
                            let data_sequence_number =
                                state.max_seq_by_file.get(ref_path).copied().unwrap_or(0);
                            added_entries_guard.try_grow(
                                estimate_data_file_bytes(&df)
                                    .saturating_add(std::mem::size_of::<AddedDeleteEntry>()),
                            )?;
                            added_entries.push(AddedDeleteEntry {
                                data_file: df,
                                data_sequence_number,
                            });
                        }
                    }
                }
                drop(state_guard);
                let final_puffin = encoder.finish()?;
                drop(encoder_guard);
                if let Some(puffin_file) = final_puffin {
                    let guard = staged_budget.try_reserve(puffin_file.bytes.len())?;
                    stage_object_now(
                        store,
                        cleanup,
                        &puffin_file.file_path,
                        puffin_file.bytes,
                        guard,
                    )
                    .await?;
                    for df in puffin_file.entries {
                        let ref_path = df.referenced_data_file.as_deref().unwrap_or_default();
                        let data_sequence_number =
                            state.max_seq_by_file.get(ref_path).copied().unwrap_or(0);
                        added_entries_guard.try_grow(
                            estimate_data_file_bytes(&df)
                                .saturating_add(std::mem::size_of::<AddedDeleteEntry>()),
                        )?;
                        added_entries.push(AddedDeleteEntry {
                            data_file: df,
                            data_sequence_number,
                        });
                    }
                }
            }
        } else {
            // Stream V2 groups incrementally: each in-flight group collects its positions,
            // encodes its Parquet delete files lazily chunk-by-chunk, and immediately drops
            // its position bitmaps before the next group begins.
            let parquet_properties = delete_parquet_properties(&metadata.properties)?;
            let write_max_file_size = options.write_max_file_size;
            let group_futures: Vec<_> = planned_groups
                .into_iter()
                .map(|group| {
                    let store = store.clone();
                    let live_data_files = Arc::clone(&live_data_files);
                    let tracker = Arc::clone(&memory_tracker);
                    let staged_budget = Arc::clone(&staged_budget);
                    let cleanup = Arc::clone(cleanup);
                    let data_url = data_url.clone();
                    let specs_by_id = &specs_by_id;
                    let source_schema_by_spec = &source_schema_by_spec;
                    let parquet_properties = parquet_properties.clone();
                    async move {
                        let live_in_partition = live_data_files.get(&group.partition_key);
                        let tracked = collect_group_positions(
                            &store,
                            &group,
                            live_in_partition,
                            format_version,
                            tracker,
                        )
                        .await?;
                        let group_written = if tracked.is_empty() {
                            (
                                Vec::new(),
                                MemoryGuard::new(Arc::clone(&staged_budget.memory_tracker)),
                            )
                        } else {
                            let spec = specs_by_id.get(&group.spec_id).ok_or_else(|| {
                                DataFusionError::Execution(format!(
                                    "Missing partition spec {}",
                                    group.spec_id
                                ))
                            })?;
                            let schema = source_schema_by_spec
                                .get(&group.spec_id)
                                .map_or(current_schema, |(schema, _)| schema.as_ref());
                            let partition_dir = data_url.layout.delete_partition_dir(
                                spec,
                                schema,
                                &group.partition,
                            )?;
                            encode_v2_position_delete_files(
                                &store,
                                &cleanup,
                                &data_url,
                                &partition_dir,
                                group.spec_id,
                                &group.partition,
                                tracked,
                                granularity,
                                write_max_file_size,
                                &parquet_properties,
                                &staged_budget,
                            )
                            .await?
                        };
                        Ok::<_, DataFusionError>((group, group_written))
                    }
                })
                .collect();

            let mut group_stream =
                futures::stream::iter(group_futures).buffered(options.max_concurrent_file_groups);
            while let Some((group, (group_written, group_out_guard))) =
                group_stream.try_next().await?
            {
                record_replaced_entries(
                    &group.entries,
                    &mut replaced_keys,
                    &mut rewritten_files_count,
                    &mut rewritten_bytes_count,
                )?;
                changed_partitions.insert(group.partition_key);
                added_entries_guard.absorb(group_out_guard);
                for df in group_written {
                    added_entries.push(AddedDeleteEntry {
                        data_file: df,
                        data_sequence_number: group.max_data_sequence_number,
                    });
                }
            }
        }
        drop(all_live_puffin_by_partition);
        drop(all_live_legacy_by_partition);
        drop(candidates_guard);
        drop(live_data_files);
        drop(live_data_files_guard);

        let added_files_count = added_entries.len();
        let added_bytes_count = added_entries.iter().try_fold(0u64, |acc, item| {
            acc.checked_add(delete_entry_size(&item.data_file)?)
                .ok_or_else(|| {
                    DataFusionError::Execution("Added delete byte count overflow".into())
                })
        })?;
        let added_position_deletes = added_entries.iter().try_fold(0u64, |acc, item| {
            acc.checked_add(item.data_file.record_count).ok_or_else(|| {
                DataFusionError::Execution("Added position delete count overflow".into())
            })
        })?;

        let snapshot_id = crate::utils::snapshot_id::generate_snapshot_id();
        let sequence_number = metadata
            .last_sequence_number
            .checked_add(1)
            .ok_or_else(|| DataFusionError::Execution("Iceberg sequence number overflow".into()))?;

        let mut removed_pos_delete_files: usize = 0;
        let mut removed_dvs: usize = 0;
        let mut removed_position_deletes: u64 = 0;
        let mut final_delete_manifests: Vec<ManifestFile> = untouched_delete_manifests;

        let mut replaced_by_manifest: HashMap<&str, HashSet<usize>> = HashMap::new();
        for key in &replaced_keys {
            replaced_by_manifest
                .entry(key.manifest_path.as_str())
                .or_default()
                .insert(key.manifest_ordinal);
        }

        for (descriptor, manifest_metadata, entries, manifest_entries_bytes) in
            loaded_delete_manifests
        {
            let Some(replaced_ordinals) =
                replaced_by_manifest.get(descriptor.manifest_path.as_str())
            else {
                drop(entries);
                manifests_guard.shrink_by(manifest_entries_bytes);
                final_delete_manifests.push(descriptor);
                continue;
            };
            let has_replaced = entries.iter().enumerate().any(|(ordinal, entry)| {
                EntrySelection::live().matches(entry) && replaced_ordinals.contains(&ordinal)
            });
            if !has_replaced {
                drop(entries);
                manifests_guard.shrink_by(manifest_entries_bytes);
                final_delete_manifests.push(descriptor);
                continue;
            }

            let mut writer = ManifestWriter::new(Some(snapshot_id), None, manifest_metadata);
            for (ordinal, entry) in entries.into_iter().enumerate() {
                if !EntrySelection::live().matches(&entry) {
                    continue;
                }
                if replaced_ordinals.contains(&ordinal) {
                    if entry.data_file.is_deletion_vector() {
                        removed_dvs += 1;
                    } else {
                        removed_pos_delete_files += 1;
                    }
                    removed_position_deletes = removed_position_deletes
                        .checked_add(entry.data_file.record_count)
                        .ok_or_else(|| {
                            DataFusionError::Execution(
                                "Removed position delete count overflow".into(),
                            )
                        })?;
                    writer
                        .add_deleted_entry(entry)
                        .map_err(DataFusionError::Execution)?;
                } else {
                    writer
                        .add_existing_entry(entry)
                        .map_err(DataFusionError::Execution)?;
                }
            }
            let bytes = writer
                .to_avro_bytes_with_limit(staged_budget.remaining())
                .map_err(DataFusionError::Execution)?;
            let guard = staged_budget.try_reserve(bytes.len())?;
            let filename = format!("delete-m-{}.avro", uuid::Uuid::new_v4());
            let (path, manifest_uri) =
                crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                    &metadata.properties,
                    table_url,
                    &filename,
                )?;
            let mut new_descriptor = writer
                .into_manifest_file(manifest_uri, sequence_number, snapshot_id)
                .map_err(DataFusionError::Execution)?;
            manifests_guard.shrink_by(manifest_entries_bytes);
            new_descriptor.manifest_length = bytes.len() as i64;
            stage_object_now(store, cleanup, &path, bytes, guard).await?;
            final_delete_manifests.push(new_descriptor);
        }
        drop(manifests_guard);

        let mut added_by_spec: BTreeMap<i32, Vec<AddedDeleteEntry>> = BTreeMap::new();
        for item in added_entries {
            added_by_spec
                .entry(item.data_file.partition_spec_id)
                .or_default()
                .push(item);
        }
        let mut added_pos_delete_files: usize = 0;
        let mut added_dvs: usize = 0;
        for (spec_id, entries) in added_by_spec {
            let partition_spec = (*specs_by_id.get(&spec_id).ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "Cannot write delete manifest: partition spec {spec_id} is missing"
                ))
            })?)
            .clone();
            let (manifest_schema, manifest_schema_id) = resolve_manifest_schema_for_spec(
                &partition_spec,
                current_schema,
                metadata.current_schema_id,
                &metadata.schemas,
                source_schema_by_spec.get(&spec_id),
            );
            let manifest_metadata = ManifestMetadata::new(
                manifest_schema,
                manifest_schema_id,
                partition_spec,
                metadata.format_version,
                ManifestContentType::Deletes,
            );
            let mut writer = ManifestWriter::new(Some(snapshot_id), None, manifest_metadata);
            let mut spec_entries_bytes: usize = 0;
            for item in entries {
                spec_entries_bytes = spec_entries_bytes.saturating_add(
                    estimate_data_file_bytes(&item.data_file)
                        .saturating_add(std::mem::size_of::<AddedDeleteEntry>()),
                );
                if item.data_file.is_deletion_vector() {
                    added_dvs += 1;
                } else {
                    added_pos_delete_files += 1;
                }
                writer.add_entry(ManifestEntry::new(
                    ManifestStatus::Added,
                    Some(snapshot_id),
                    Some(item.data_sequence_number),
                    None,
                    item.data_file,
                ));
            }
            let bytes = writer
                .to_avro_bytes_with_limit(staged_budget.remaining())
                .map_err(DataFusionError::Execution)?;
            let guard = staged_budget.try_reserve(bytes.len())?;
            let filename = format!("delete-m-{}.avro", uuid::Uuid::new_v4());
            let (path, manifest_uri) =
                crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                    &metadata.properties,
                    table_url,
                    &filename,
                )?;
            let mut new_descriptor = writer
                .into_manifest_file(manifest_uri, sequence_number, snapshot_id)
                .map_err(DataFusionError::Execution)?;
            added_entries_guard.shrink_by(spec_entries_bytes);
            new_descriptor.manifest_length = bytes.len() as i64;
            stage_object_now(store, cleanup, &path, bytes, guard).await?;
            final_delete_manifests.push(new_descriptor);
        }
        drop(added_entries_guard);

        let (first_row_id, added_rows) = if metadata.format_version == FormatVersion::V3 {
            let start = metadata.next_row_id.unwrap_or(0);
            if start < 0 {
                return exec_err!("Invalid negative next-row-id in v3 table metadata");
            }
            let next = assign_manifest_row_ids(&mut data_manifests, start)
                .map_err(DataFusionError::Execution)?;
            (Some(start), next - start)
        } else {
            (None, 0)
        };

        let all_manifests: Vec<ManifestFile> = data_manifests
            .into_iter()
            .chain(final_delete_manifests)
            .collect();
        let summary = build_summary(
            parent.summary(),
            &custom_snapshot_properties,
            &all_manifests,
            SummaryCounts {
                added_delete_files: added_files_count,
                added_pos_delete_files,
                added_dvs,
                added_position_deletes,
                added_bytes: added_bytes_count,
                removed_delete_files: rewritten_files_count,
                removed_pos_delete_files,
                removed_dvs,
                removed_position_deletes,
                removed_bytes: rewritten_bytes_count,
                changed_partitions: changed_partitions.len(),
            },
        )?;

        let mut list = ManifestListWriter::new();
        for manifest in all_manifests {
            list.append(manifest);
        }
        let list_filename = format!("snap-{snapshot_id}-{}.avro", uuid::Uuid::new_v4());
        let (list_path, manifest_list_uri) =
            crate::physical_plan::write_location::resolve_same_store_metadata_artifact(
                &metadata.properties,
                table_url,
                &list_filename,
            )?;
        let list_bytes = list
            .to_bytes_with_context_and_limit(
                ManifestListWriteContext {
                    version: metadata.format_version,
                    snapshot_id,
                    parent_snapshot_id: Some(parent.snapshot_id()),
                    sequence_number,
                    first_row_id,
                },
                staged_budget.remaining(),
            )
            .map_err(DataFusionError::Execution)?;
        let list_guard = staged_budget.try_reserve(list_bytes.len())?;
        stage_object_now(store, cleanup, &list_path, list_bytes, list_guard).await?;

        let mut snapshot = SnapshotBuilder::new()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent.snapshot_id())
            .with_sequence_number(sequence_number)
            .with_schema_id(metadata.current_schema_id)
            .with_manifest_list(manifest_list_uri)
            .with_summary(summary);
        if let Some(first_row_id) = first_row_id {
            snapshot = snapshot
                .with_first_row_id(first_row_id)
                .with_added_rows(added_rows);
        }

        let retention = metadata
            .refs
            .get(MAIN_BRANCH)
            .map(|reference| reference.retention.clone())
            .unwrap_or(SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            });
        let requirements = vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(parent.snapshot_id()),
        }];
        let updates = vec![
            TableUpdate::AddSnapshot {
                snapshot: snapshot.build().map_err(DataFusionError::Execution)?,
            },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference {
                    snapshot_id,
                    retention,
                },
            },
        ];

        Ok(PreparedSnapshotOperation {
            changed: true,
            requirements,
            updates,
            staged_files: vec![],
            output: build_output(
                output_schema,
                rewritten_files_count,
                added_files_count,
                rewritten_bytes_count,
                added_bytes_count,
            )?,
        })
    }
}

fn spec_sources_present(spec: &PartitionSpec, schema: &IcebergSchema) -> bool {
    spec.fields().iter().all(|field| {
        matches!(field.transform, Transform::Void) || schema.field_by_id(field.source_id).is_some()
    })
}

fn resolve_manifest_schema_for_spec(
    spec: &PartitionSpec,
    current_schema: &IcebergSchema,
    current_schema_id: i32,
    historical_schemas: &[IcebergSchema],
    source_manifest_schema: Option<&(Arc<IcebergSchema>, i32)>,
) -> (Arc<IcebergSchema>, i32) {
    if spec_sources_present(spec, current_schema) {
        return (Arc::new(current_schema.clone()), current_schema_id);
    }
    if let Some(historical) = historical_schemas
        .iter()
        .rev()
        .find(|schema| spec_sources_present(spec, schema))
    {
        return (Arc::new(historical.clone()), historical.schema_id());
    }
    if let Some((schema, schema_id)) = source_manifest_schema {
        return (Arc::clone(schema), *schema_id);
    }
    (Arc::new(current_schema.clone()), current_schema_id)
}

fn record_replaced_entries(
    entries: &[CandidateDeleteEntry],
    replaced_keys: &mut HashSet<DeleteEntryKey>,
    rewritten_files_count: &mut usize,
    rewritten_bytes_count: &mut u64,
) -> Result<()> {
    for entry in entries {
        if replaced_keys.insert(entry.key.clone()) {
            *rewritten_files_count += 1;
            *rewritten_bytes_count = rewritten_bytes_count
                .checked_add(entry.size_bytes)
                .ok_or_else(|| {
                    DataFusionError::Execution("Rewritten delete byte count overflow".into())
                })?;
        }
    }
    Ok(())
}

fn parse_raw_options(invocation: &LakeProcedureInvocation) -> Result<RawRewriteOptions> {
    let provided = optional_string_map(invocation, "options")?.unwrap_or_default();
    let mut options = BTreeMap::new();
    for (key, value) in provided {
        let normalized = key.to_ascii_lowercase();
        if options.insert(normalized.clone(), value).is_some() {
            return plan_err!("Duplicate rewrite_position_delete_files option '{normalized}'");
        }
    }

    const SUPPORTED: &[&str] = &[
        "target-file-size-bytes",
        "min-file-size-bytes",
        "max-file-size-bytes",
        "min-input-files",
        "rewrite-all",
        "max-file-group-size-bytes",
        "max-file-group-input-files",
        "max-concurrent-file-group-rewrites",
        "rewrite-job-order",
        "partial-progress.enabled",
        "partial-progress.max-commits",
    ];
    let unsupported: Vec<&str> = options
        .keys()
        .map(String::as_str)
        .filter(|key| !SUPPORTED.contains(key))
        .collect();
    if !unsupported.is_empty() {
        return plan_err!(
            "Cannot use options [{}], they are not supported by the action or the rewriter BIN-PACK",
            unsupported.join(", ")
        );
    }

    let rewrite_all = option_bool(&options, "rewrite-all")?.unwrap_or(false);
    let target_file_size = option_u64(&options, "target-file-size-bytes")?;
    let min_file_size = option_u64(&options, "min-file-size-bytes")?;
    let max_file_size = option_u64(&options, "max-file-size-bytes")?;
    let min_input_files =
        option_usize(&options, "min-input-files")?.unwrap_or(DEFAULT_MIN_INPUT_FILES);
    let max_file_group_size =
        option_u64(&options, "max-file-group-size-bytes")?.unwrap_or(DEFAULT_MAX_FILE_GROUP_SIZE);
    let max_file_group_input_files = option_u64(&options, "max-file-group-input-files")?
        .map(|val| usize::try_from(val).unwrap_or(usize::MAX))
        .unwrap_or(DEFAULT_MAX_FILE_GROUP_INPUT_FILES);
    let max_concurrent_file_groups = option_usize(&options, "max-concurrent-file-group-rewrites")?
        .unwrap_or(DEFAULT_MAX_CONCURRENT_FILE_GROUPS);
    let job_order = options
        .get("rewrite-job-order")
        .map(|val| RewriteJobOrder::parse(val))
        .transpose()?
        .unwrap_or(RewriteJobOrder::None);
    let partial_progress_enabled =
        option_bool(&options, "partial-progress.enabled")?.unwrap_or(false);
    let partial_progress_max_commits = option_usize(&options, "partial-progress.max-commits")?
        .unwrap_or(DEFAULT_PARTIAL_PROGRESS_MAX_COMMITS);

    if min_input_files == 0 {
        return plan_err!("'min-input-files' is set to 0, must be > 0");
    }
    if max_file_group_size == 0 {
        return plan_err!("'max-file-group-size-bytes' is set to 0, must be > 0");
    }
    if max_file_group_input_files == 0 {
        return plan_err!("'max-file-group-input-files' is set to 0, must be > 0");
    }
    if max_concurrent_file_groups == 0 {
        return plan_err!("'max-concurrent-file-group-rewrites' is set to 0, must be >= 1");
    }
    if partial_progress_enabled && partial_progress_max_commits == 0 {
        return plan_err!(
            "'partial-progress.max-commits' must be > 0 when partial-progress.enabled is true"
        );
    }

    Ok(RawRewriteOptions {
        rewrite_all,
        target_file_size,
        min_file_size,
        max_file_size,
        min_input_files,
        max_file_group_size,
        max_file_group_input_files,
        max_concurrent_file_groups,
        job_order,
        partial_progress_enabled,
        partial_progress_max_commits,
    })
}

fn resolve_options(
    raw: &RawRewriteOptions,
    table_properties: &HashMap<String, String>,
) -> Result<ResolvedRewriteOptions> {
    let target_file_size = match raw.target_file_size {
        Some(target) => target,
        None => match table_properties.get(TARGET_FILE_SIZE_PROPERTY) {
            Some(value) => value.parse::<u64>().map_err(|error| {
                DataFusionError::Plan(format!(
                    "Invalid table property '{TARGET_FILE_SIZE_PROPERTY}={value}': {error}"
                ))
            })?,
            None => DEFAULT_TARGET_FILE_SIZE,
        },
    };
    if target_file_size == 0 {
        return plan_err!("'target-file-size-bytes' is set to 0, must be > 0");
    }
    let min_file_size = raw
        .min_file_size
        .unwrap_or_else(|| ((u128::from(target_file_size) * 75) / 100) as u64);
    let max_file_size = raw.max_file_size.unwrap_or_else(|| {
        ((u128::from(target_file_size) * 180) / 100).min(u128::from(u64::MAX)) as u64
    });
    if min_file_size >= target_file_size || target_file_size >= max_file_size {
        return plan_err!(
            "Invalid rewrite_position_delete_files sizing options: min-file-size-bytes ({min_file_size}) must be < target-file-size-bytes ({target_file_size}), and target-file-size-bytes ({target_file_size}) must be < max-file-size-bytes ({max_file_size})"
        );
    }
    let write_max_file_size =
        target_file_size.saturating_add((max_file_size - target_file_size) / 2);

    Ok(ResolvedRewriteOptions {
        rewrite_all: raw.rewrite_all,
        target_file_size,
        min_file_size,
        max_file_size,
        write_max_file_size,
        min_input_files: raw.min_input_files,
        max_file_group_size: raw.max_file_group_size,
        max_file_group_input_files: raw.max_file_group_input_files,
        max_concurrent_file_groups: raw.max_concurrent_file_groups,
        job_order: raw.job_order,
    })
}

fn validate_v2_delete_format(properties: &HashMap<String, String>) -> Result<()> {
    let format = properties
        .get(DELETE_FORMAT_PROPERTY)
        .or_else(|| properties.get(TABLE_FORMAT_PROPERTY))
        .map(String::as_str)
        .unwrap_or("parquet");
    if !format.eq_ignore_ascii_case("parquet") {
        return not_impl_err!(
            "rewrite_position_delete_files supports only Parquet v2 position delete files, got '{format}'"
        );
    }
    Ok(())
}

fn delete_parquet_properties(properties: &HashMap<String, String>) -> Result<WriterProperties> {
    let mut effective = properties.clone();
    if let Some(codec) = properties.get(DELETE_PARQUET_COMPRESSION_CODEC_PROPERTY) {
        effective.insert(
            PARQUET_COMPRESSION_CODEC_PROPERTY.to_string(),
            codec.clone(),
        );
    }
    if let Some(level) = properties.get(DELETE_PARQUET_COMPRESSION_LEVEL_PROPERTY) {
        effective.insert(
            PARQUET_COMPRESSION_LEVEL_PROPERTY.to_string(),
            level.clone(),
        );
    }
    IcebergWriterExecOptions::default().parquet_properties(&effective)
}

fn delete_entry_size(file: &DataFile) -> Result<u64> {
    match file.content_size_in_bytes {
        Some(size) => u64::try_from(size).map_err(|_| {
            DataFusionError::Execution("Negative delete content_size_in_bytes".into())
        }),
        None => Ok(file.file_size_in_bytes),
    }
}

struct PartitionDeleteBucket {
    partition_key: PartitionKey,
    spec_id: i32,
    partition: Vec<Option<Literal>>,
    entries: Vec<CandidateDeleteEntry>,
}

fn select_delete_groups(
    candidates: Vec<CandidateDeleteEntry>,
    options: &ResolvedRewriteOptions,
) -> Result<Vec<PlannedDeleteGroup>> {
    let mut partitions: Vec<PartitionDeleteBucket> = Vec::new();
    let mut partition_indices: HashMap<PartitionKey, usize> = HashMap::new();

    for entry in candidates {
        if !options.rewrite_all
            && entry.size_bytes >= options.min_file_size
            && entry.size_bytes <= options.max_file_size
        {
            continue;
        }
        let spec_id = entry.data_file.partition_spec_id;
        let pkey = PartitionKey::new(spec_id, &entry.data_file.partition);
        let idx = match partition_indices.get(&pkey).copied() {
            Some(idx) => idx,
            None => {
                let idx = partitions.len();
                partition_indices.insert(pkey.clone(), idx);
                partitions.push(PartitionDeleteBucket {
                    partition_key: pkey,
                    spec_id,
                    partition: entry.data_file.partition.clone(),
                    entries: Vec::new(),
                });
                idx
            }
        };
        partitions[idx].entries.push(entry);
    }

    let mut selected = Vec::new();
    for bucket in partitions {
        let packed_bins = pack_partition_entries(
            bucket.entries,
            options.max_file_group_size,
            options.max_file_group_input_files,
        )?;
        for bin in packed_bins {
            if bin.is_empty() {
                continue;
            }
            let input_bytes = bin.iter().try_fold(0u64, |acc, item| {
                acc.checked_add(item.size_bytes).ok_or_else(|| {
                    DataFusionError::Execution(
                        "rewrite_position_delete_files group byte count overflow".into(),
                    )
                })
            })?;
            let enough_input_files = bin.len() > 1 && bin.len() >= options.min_input_files;
            let enough_content = bin.len() > 1 && input_bytes > options.target_file_size;
            let too_much_content = input_bytes > options.max_file_size;
            if !(options.rewrite_all || enough_input_files || enough_content || too_much_content) {
                continue;
            }
            if let Some(unsupported) = bin.iter().find(|item| {
                !matches!(
                    item.data_file.file_format,
                    DataFileFormat::Parquet | DataFileFormat::Puffin
                )
            }) {
                return not_impl_err!(
                    "rewrite_position_delete_files supports only Parquet position delete files and Puffin deletion vectors, got {:?}",
                    unsupported.data_file.file_format
                );
            }
            let max_data_sequence_number = bin
                .iter()
                .map(|item| item.data_sequence_number)
                .max()
                .unwrap_or(0);
            selected.push(PlannedDeleteGroup {
                partition_key: bucket.partition_key.clone(),
                spec_id: bucket.spec_id,
                partition: bucket.partition.clone(),
                entries: bin,
                input_bytes,
                max_data_sequence_number,
            });
        }
    }

    match options.job_order {
        RewriteJobOrder::None => {}
        RewriteJobOrder::BytesAsc => {
            selected.sort_by_key(|a| a.input_bytes);
        }
        RewriteJobOrder::BytesDesc => {
            selected.sort_by_key(|a| std::cmp::Reverse(a.input_bytes));
        }
        RewriteJobOrder::FilesAsc => {
            selected.sort_by_key(|a| a.entries.len());
        }
        RewriteJobOrder::FilesDesc => {
            selected.sort_by_key(|a| std::cmp::Reverse(a.entries.len()));
        }
    }
    Ok(selected)
}

fn partition_groups_for_partial_progress_tracked(
    planned_groups: Vec<PlannedDeleteGroup>,
    max_commits: usize,
    mut candidates_guard: MemoryGuard,
    memory_tracker: Arc<CoordinatorMemoryTracker>,
) -> Result<TrackedPartialProgressBatches> {
    if planned_groups.is_empty() {
        drop(candidates_guard);
        return Ok(TrackedPartialProgressBatches::empty(memory_tracker));
    }
    let groups_per_commit = planned_groups.len().div_ceil(max_commits.max(1));
    let mut batches = VecDeque::with_capacity(planned_groups.len().div_ceil(groups_per_commit));
    let mut batches_guard = MemoryGuard::new(memory_tracker);
    let mut current_batch: Vec<Vec<DeleteFileIdentity>> = Vec::with_capacity(groups_per_commit);
    let mut current_batch_bytes: usize = 0;

    for group in planned_groups {
        let mut group_ids = Vec::with_capacity(group.entries.len());
        let mut group_bytes = std::mem::size_of::<Vec<DeleteFileIdentity>>();
        for entry in group.entries {
            let candidate_bytes = estimate_candidate_bytes(&entry);
            let id = DeleteFileIdentity {
                file_path: entry.data_file.file_path,
                content_offset: entry.data_file.content_offset,
                content_size_in_bytes: entry.data_file.content_size_in_bytes,
            };
            let id_bytes = estimate_delete_file_identity_bytes(&id);
            candidates_guard.shrink_by(candidate_bytes);
            batches_guard.try_grow(id_bytes)?;
            group_bytes = group_bytes.saturating_add(id_bytes);
            group_ids.push(id);
        }
        batches_guard.try_grow(std::mem::size_of::<Vec<DeleteFileIdentity>>())?;
        current_batch_bytes = current_batch_bytes.saturating_add(group_bytes);
        current_batch.push(group_ids);
        if current_batch.len() == groups_per_commit {
            batches.push_back((
                std::mem::replace(&mut current_batch, Vec::with_capacity(groups_per_commit)),
                current_batch_bytes,
            ));
            current_batch_bytes = 0;
        }
    }
    if !current_batch.is_empty() {
        batches.push_back((current_batch, current_batch_bytes));
    }
    drop(candidates_guard);
    Ok(TrackedPartialProgressBatches {
        batches,
        guard: batches_guard,
    })
}

fn select_batch_groups(
    candidates: Vec<CandidateDeleteEntry>,
    batch_groups: &[Vec<DeleteFileIdentity>],
) -> Result<Vec<PlannedDeleteGroup>> {
    let mut by_identity: HashMap<DeleteFileIdentity, CandidateDeleteEntry> = candidates
        .into_iter()
        .map(|entry| (DeleteFileIdentity::from_data_file(&entry.data_file), entry))
        .collect();
    let mut selected = Vec::new();
    for group_ids in batch_groups {
        let mut entries = Vec::with_capacity(group_ids.len());
        for id in group_ids {
            if let Some(entry) = by_identity.remove(id) {
                entries.push(entry);
            }
        }
        if entries.is_empty() {
            continue;
        }
        if let Some(unsupported) = entries.iter().find(|item| {
            !matches!(
                item.data_file.file_format,
                DataFileFormat::Parquet | DataFileFormat::Puffin
            )
        }) {
            return not_impl_err!(
                "rewrite_position_delete_files supports only Parquet position delete files and Puffin deletion vectors, got {:?}",
                unsupported.data_file.file_format
            );
        }
        let input_bytes = entries.iter().try_fold(0u64, |acc, item| {
            acc.checked_add(item.size_bytes).ok_or_else(|| {
                DataFusionError::Execution(
                    "rewrite_position_delete_files group byte count overflow".into(),
                )
            })
        })?;
        let max_data_sequence_number = entries
            .iter()
            .map(|item| item.data_sequence_number)
            .max()
            .unwrap_or(0);
        let spec_id = entries[0].data_file.partition_spec_id;
        let partition = entries[0].data_file.partition.clone();
        let partition_key = PartitionKey::new(spec_id, &partition);
        selected.push(PlannedDeleteGroup {
            partition_key,
            spec_id,
            partition,
            entries,
            input_bytes,
            max_data_sequence_number,
        });
    }
    Ok(selected)
}

fn extract_output_counts(batch: &RecordBatch) -> Result<(usize, usize, u64, u64)> {
    if batch.num_rows() != 1 || batch.num_columns() != 4 {
        return exec_err!(
            "Unexpected rewrite_position_delete_files output shape: {} rows, {} columns",
            batch.num_rows(),
            batch.num_columns()
        );
    }
    let rewritten_files = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected Int32Array for rewritten_delete_files_count".into())
        })?
        .value(0);
    let added_files = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected Int32Array for added_delete_files_count".into())
        })?
        .value(0);
    let rewritten_bytes = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected Int64Array for rewritten_bytes_count".into())
        })?
        .value(0);
    let added_bytes = batch
        .column(3)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            DataFusionError::Internal("Expected Int64Array for added_bytes_count".into())
        })?
        .value(0);
    Ok((
        usize::try_from(rewritten_files).map_err(|_| {
            DataFusionError::Execution("Negative rewritten_delete_files_count".into())
        })?,
        usize::try_from(added_files)
            .map_err(|_| DataFusionError::Execution("Negative added_delete_files_count".into()))?,
        u64::try_from(rewritten_bytes)
            .map_err(|_| DataFusionError::Execution("Negative rewritten_bytes_count".into()))?,
        u64::try_from(added_bytes)
            .map_err(|_| DataFusionError::Execution("Negative added_bytes_count".into()))?,
    ))
}

fn pack_partition_entries(
    entries: Vec<CandidateDeleteEntry>,
    max_group_size: u64,
    max_group_input_files: usize,
) -> Result<Vec<Vec<CandidateDeleteEntry>>> {
    let mut completed = Vec::new();
    let mut current_bin: Vec<CandidateDeleteEntry> = Vec::new();
    let mut current_weight: u64 = 0;

    for entry in entries {
        let can_fit = !current_bin.is_empty()
            && current_bin.len() < max_group_input_files
            && current_weight
                .checked_add(entry.size_bytes)
                .is_some_and(|sum| sum <= max_group_size);
        if can_fit {
            current_weight += entry.size_bytes;
            current_bin.push(entry);
        } else {
            if !current_bin.is_empty() {
                completed.push(std::mem::take(&mut current_bin));
            }
            current_weight = entry.size_bytes;
            current_bin.push(entry);
        }
    }
    if !current_bin.is_empty() {
        completed.push(current_bin);
    }
    Ok(completed)
}

async fn collect_group_positions(
    store_ctx: &StoreContext,
    group: &PlannedDeleteGroup,
    live_in_partition: Option<&HashMap<String, LiveDataFile>>,
    format_version: FormatVersion,
    memory_tracker: Arc<CoordinatorMemoryTracker>,
) -> Result<TrackedPositionMap> {
    let mut tracked = TrackedPositionMap::new(Arc::clone(&memory_tracker));
    let Some(live_files) = live_in_partition else {
        return Ok(tracked);
    };

    for entry in &group.entries {
        match PositionDeleteFile::try_from(&entry.data_file)? {
            PositionDeleteFile::DeletionVector {
                path,
                range,
                cardinality,
            } => {
                let Some(target_path) = entry.data_file.referenced_data_file.as_deref() else {
                    return exec_err!("Deletion vector is missing referenced_data_file");
                };
                let Some(live_file) = live_files.get(target_path) else {
                    continue;
                };
                if live_file.sequence_number > entry.data_sequence_number {
                    continue;
                }
                let mut blob_guard = MemoryGuard::new(Arc::clone(&memory_tracker));
                let blob_bytes =
                    usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(usize::MAX);
                blob_guard.try_resize(blob_bytes)?;
                let bitmap = read_deletion_vector(store_ctx, &path, range, cardinality).await?;
                drop(blob_guard);
                tracked.union_bitmap(target_path, bitmap)?;
            }
            PositionDeleteFile::File {
                path,
                size,
                file_format,
            } => {
                if file_format != DataFileFormat::Parquet {
                    return not_impl_err!(
                        "Unsupported Iceberg position delete file format {:?}: {path}",
                        file_format
                    );
                }
                read_parquet_position_deletes(
                    store_ctx,
                    ParquetDeleteSource {
                        path: &path,
                        size,
                        sequence_number: entry.data_sequence_number,
                    },
                    live_files,
                    format_version == FormatVersion::V2,
                    &memory_tracker,
                    &mut tracked,
                    None,
                )
                .await?;
            }
        }
    }
    Ok(tracked)
}

struct ParquetDeleteSource<'a> {
    path: &'a str,
    size: u64,
    sequence_number: i64,
}

struct LegacyTargetFilter<'a> {
    target_paths: &'a HashSet<String>,
    max_seq_by_file: &'a mut HashMap<String, i64>,
}

#[derive(Default)]
struct ParquetDeleteReadOutcome {
    matched_target: bool,
    has_other_live_targets: bool,
}

async fn read_parquet_position_deletes(
    store_ctx: &StoreContext,
    source: ParquetDeleteSource<'_>,
    live_files: &HashMap<String, LiveDataFile>,
    reject_row_data: bool,
    memory_tracker: &Arc<CoordinatorMemoryTracker>,
    tracked: &mut TrackedPositionMap,
    mut target_filter: Option<&mut LegacyTargetFilter<'_>>,
) -> Result<ParquetDeleteReadOutcome> {
    let ParquetDeleteSource {
        path: file_path,
        size: file_size,
        sequence_number: delete_sequence_number,
    } = source;
    let mut outcome = ParquetDeleteReadOutcome::default();
    let (store, object_path) = store_ctx.resolve(file_path)?;
    let mut meta_reader =
        ObjectStoreParquetReader::new(store.clone(), object_path.clone(), file_size, None);
    let arrow_metadata =
        ArrowReaderMetadata::load_async(&mut meta_reader, ArrowReaderOptions::default())
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let parquet_metadata = arrow_metadata.metadata().clone();
    let parquet_schema = arrow_metadata.parquet_schema().clone();
    let arrow_schema = arrow_metadata.schema().clone();
    let file_col_idx = find_pos_delete_column(
        &arrow_schema,
        POS_DELETE_FILE_PATH_COL,
        POS_DELETE_FILE_PATH_FIELD_ID_STR,
    )
    .ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Position-delete file {file_path} is missing '{POS_DELETE_FILE_PATH_COL}' column"
        ))
    })?;
    let pos_col_idx = find_pos_delete_column(
        &arrow_schema,
        POS_DELETE_POS_COL,
        POS_DELETE_POS_FIELD_ID_STR,
    )
    .ok_or_else(|| {
        DataFusionError::Execution(format!(
            "Position-delete file {file_path} is missing '{POS_DELETE_POS_COL}' column"
        ))
    })?;
    let row_col_idx = if reject_row_data {
        find_pos_delete_column(
            &arrow_schema,
            POS_DELETE_ROW_COL,
            POS_DELETE_ROW_FIELD_ID_STR,
        )
    } else {
        None
    };

    // Map each required root column to Parquet leaf column indices. For the optional `row` struct
    // we project only its single smallest leaf column so Parquet's definition levels still report
    // exact outer struct nullability without fetching or decoding large `row` payload fields.
    let mut leaf_indices = root_leaf_indices(&parquet_schema, file_col_idx);
    leaf_indices.extend(root_leaf_indices(&parquet_schema, pos_col_idx));
    if let Some(row_idx) = row_col_idx {
        let row_leaves = root_leaf_indices(&parquet_schema, row_idx);
        if let Some(smallest_leaf) = row_leaves.into_iter().min_by_key(|&leaf| {
            parquet_metadata
                .row_groups()
                .iter()
                .map(|rg| rg.column(leaf).uncompressed_size().max(0) as u64)
                .sum::<u64>()
        }) {
            leaf_indices.push(smallest_leaf);
        }
    }

    const READ_BATCH_SIZE: usize = 4096;
    let projected_file_idx = 0usize;
    let projected_pos_idx = 1usize;
    let projected_row_idx = row_col_idx.map(|_| 2usize);

    for rg_idx in 0..parquet_metadata.num_row_groups() {
        let rg = parquet_metadata.row_group(rg_idx);
        let compressed_bytes: usize = leaf_indices
            .iter()
            .map(|&leaf| {
                usize::try_from(rg.column(leaf).compressed_size().max(0)).unwrap_or(usize::MAX)
            })
            .fold(0usize, usize::saturating_add);
        let uncompressed_bytes: usize = leaf_indices
            .iter()
            .map(|&leaf| {
                usize::try_from(rg.column(leaf).uncompressed_size().max(0)).unwrap_or(usize::MAX)
            })
            .fold(0usize, usize::saturating_add);
        let rg_rows = usize::try_from(rg.num_rows().max(0)).unwrap_or(usize::MAX);
        let decoded_batch_estimate = if rg_rows == 0 || rg_rows <= READ_BATCH_SIZE {
            uncompressed_bytes
        } else {
            uncompressed_bytes
                .saturating_mul(READ_BATCH_SIZE)
                .div_ceil(rg_rows)
        };

        // Reserve memory for compressed column chunks plus one decoded batch BEFORE reading pages.
        let mut rg_guard = MemoryGuard::new(Arc::clone(memory_tracker));
        rg_guard.try_resize(compressed_bytes.saturating_add(decoded_batch_estimate))?;

        let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
            ObjectStoreParquetReader::new(store.clone(), object_path.clone(), file_size, None),
            arrow_metadata.clone(),
        );
        let mask = ProjectionMask::leaves(&parquet_schema, leaf_indices.clone());
        let mut stream = builder
            .with_projection(mask)
            .with_row_groups(vec![rg_idx])
            .with_batch_size(READ_BATCH_SIZE)
            .build()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;

        while let Some(batch) = stream
            .next()
            .await
            .transpose()
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        {
            let mut batch_guard = MemoryGuard::new(Arc::clone(memory_tracker));
            let excess_bytes = batch
                .get_array_memory_size()
                .saturating_sub(decoded_batch_estimate);
            batch_guard.try_resize(excess_bytes)?;

            let batch_schema = batch.schema();
            let f_idx = find_pos_delete_column(
                &batch_schema,
                POS_DELETE_FILE_PATH_COL,
                POS_DELETE_FILE_PATH_FIELD_ID_STR,
            )
            .unwrap_or(projected_file_idx);
            let p_idx = find_pos_delete_column(
                &batch_schema,
                POS_DELETE_POS_COL,
                POS_DELETE_POS_FIELD_ID_STR,
            )
            .unwrap_or(projected_pos_idx);
            let r_idx = if reject_row_data {
                find_pos_delete_column(
                    &batch_schema,
                    POS_DELETE_ROW_COL,
                    POS_DELETE_ROW_FIELD_ID_STR,
                )
                .or(projected_row_idx)
            } else {
                None
            };

            let file_col =
                StringColumnRef::try_from_array(batch.column(f_idx).as_ref(), file_path)?;
            let pos_col = batch
                .column(p_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Position-delete file {file_path} '{POS_DELETE_POS_COL}' column must be Int64"
                    ))
                })?;
            let row_col = r_idx.map(|idx| batch.column(idx));

            let mut batch_positions: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
            let mut last_path: Option<&str> = None;
            let mut last_eligible = false;
            let mut active_bitmap: Option<RoaringTreemap> = None;
            for row in 0..batch.num_rows() {
                if file_col.is_null(row) || pos_col.is_null(row) {
                    continue;
                }
                let target_path = file_col.value(row);
                let eligible = if last_path == Some(target_path) {
                    last_eligible
                } else {
                    if let Some(bitmap) = active_bitmap.take()
                        && let Some(prev) = last_path
                        && !bitmap.is_empty()
                    {
                        *batch_positions.entry(prev.to_string()).or_default() |= bitmap;
                    }
                    let is_eligible = match live_files.get(target_path) {
                        Some(live_file) if live_file.sequence_number <= delete_sequence_number => {
                            if let Some(filter) = target_filter.as_deref_mut() {
                                if !filter.target_paths.contains(target_path) {
                                    outcome.has_other_live_targets = true;
                                    false
                                } else {
                                    outcome.matched_target = true;
                                    if let Some(max_seq) =
                                        filter.max_seq_by_file.get_mut(target_path)
                                    {
                                        *max_seq = (*max_seq).max(delete_sequence_number);
                                    }
                                    true
                                }
                            } else {
                                true
                            }
                        }
                        _ => false,
                    };
                    last_path = Some(target_path);
                    last_eligible = is_eligible;
                    if is_eligible {
                        active_bitmap = Some(RoaringTreemap::new());
                    }
                    is_eligible
                };
                if !eligible {
                    continue;
                }
                let pos = pos_col.value(row);
                if pos < 0 {
                    return plan_err!(
                        "Position-delete row index must be non-negative in {file_path}, got {pos}"
                    );
                }
                if let Some(row_array) = row_col
                    && !row_array.is_null(row)
                {
                    return plan_err!(
                        "Cannot rewrite position deletes with row data for data file {target_path} at position {pos}"
                    );
                }
                if let Some(bitmap) = active_bitmap.as_mut() {
                    bitmap.insert(pos as u64);
                }
            }
            if let Some(bitmap) = active_bitmap.take()
                && let Some(prev) = last_path
                && !bitmap.is_empty()
            {
                *batch_positions.entry(prev.to_string()).or_default() |= bitmap;
            }
            tracked.insert_batch_positions(batch_positions)?;
            drop(batch_guard);
        }
        drop(stream);
        drop(rg_guard);
    }
    Ok(outcome)
}

fn root_leaf_indices(
    parquet_schema: &parquet::schema::types::SchemaDescriptor,
    root_idx: usize,
) -> Vec<usize> {
    let Some(root_field) = parquet_schema.root_schema().get_fields().get(root_idx) else {
        return Vec::new();
    };
    let root_name = root_field.name();
    parquet_schema
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(leaf_idx, col)| {
            col.path()
                .parts()
                .first()
                .is_some_and(|first| first == root_name)
                .then_some(leaf_idx)
        })
        .collect()
}

fn find_pos_delete_column(schema: &Schema, name: &str, field_id: &str) -> Option<usize> {
    schema
        .fields()
        .iter()
        .position(|field| {
            field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .is_some_and(|id| id == field_id)
        })
        .or_else(|| {
            schema
                .fields()
                .iter()
                .position(|field| field.name() == name)
        })
}

enum StringColumnRef<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> StringColumnRef<'a> {
    fn try_from_array(array: &'a dyn Array, file_path: &str) -> Result<Self> {
        if let Some(arr) = array.as_any().downcast_ref::<StringArray>() {
            return Ok(Self::Utf8(arr));
        }
        if let Some(arr) = array.as_any().downcast_ref::<LargeStringArray>() {
            return Ok(Self::LargeUtf8(arr));
        }
        if let Some(arr) = array.as_any().downcast_ref::<StringViewArray>() {
            return Ok(Self::Utf8View(arr));
        }
        exec_err!(
            "Position-delete file {file_path} '{POS_DELETE_FILE_PATH_COL}' column is not Utf8"
        )
    }

    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Utf8(arr) => arr.is_null(row),
            Self::LargeUtf8(arr) => arr.is_null(row),
            Self::Utf8View(arr) => arr.is_null(row),
        }
    }

    #[inline]
    fn value(&self, row: usize) -> &'a str {
        match self {
            Self::Utf8(arr) => arr.value(row),
            Self::LargeUtf8(arr) => arr.value(row),
            Self::Utf8View(arr) => arr.value(row),
        }
    }
}

#[expect(clippy::too_many_arguments)]
async fn encode_v2_position_delete_files(
    store: &StoreContext,
    cleanup: &Mutex<TrackedCleanup>,
    data_url: &DataLocation,
    partition_dir: &str,
    spec_id: i32,
    partition: &[Option<Literal>],
    tracked: TrackedPositionMap,
    granularity: PositionDeleteGranularity,
    write_max_file_size: u64,
    parquet_properties: &WriterProperties,
    staged_budget: &Arc<SharedStagedBudget>,
) -> Result<(Vec<DataFile>, MemoryGuard)> {
    let arrow_schema = Arc::new(position_delete_arrow_schema());
    let chunk_rows = (write_max_file_size / 32).clamp(64, 8192) as usize;
    let mut out = Vec::new();
    let mut out_guard = MemoryGuard::new(Arc::clone(&staged_budget.memory_tracker));
    let (mut map_iter, mut map_guard) = tracked.into_parts();

    match granularity {
        PositionDeleteGranularity::File => {
            for (target_path, (positions, entry_bytes)) in &mut map_iter {
                if positions.is_empty() {
                    map_guard.shrink_by(entry_bytes);
                    continue;
                }
                let mut iter = positions.into_iter().peekable();
                while iter.peek().is_some() {
                    let mut writer = ArrowParquetWriter::try_new(
                        arrow_schema.as_ref(),
                        parquet_properties.clone(),
                        BudgetedParquetBuffer::new(Arc::clone(staged_budget)),
                    )
                    .map_err(DataFusionError::Execution)?;
                    let mut writer_mem_guard =
                        MemoryGuard::new(Arc::clone(&staged_budget.memory_tracker));
                    let mut file_min_pos: Option<i64> = None;
                    let mut file_max_pos: i64 = 0;

                    while iter.peek().is_some() {
                        let mut paths = Vec::with_capacity(chunk_rows);
                        let mut pos_vals = Vec::with_capacity(chunk_rows);
                        for _ in 0..chunk_rows {
                            let Some(pos) = iter.next() else {
                                break;
                            };
                            let pos_i64 = i64::try_from(pos).map_err(|_| {
                                DataFusionError::Execution(
                                    "Position delete offset exceeds i64::MAX".into(),
                                )
                            })?;
                            file_min_pos.get_or_insert(pos_i64);
                            file_max_pos = pos_i64;
                            paths.push(Some(target_path.as_str()));
                            pos_vals.push(pos_i64);
                        }
                        let batch = RecordBatch::try_new(
                            arrow_schema.clone(),
                            vec![
                                Arc::new(StringArray::from(paths)),
                                Arc::new(Int64Array::from(pos_vals)),
                            ],
                        )?;
                        writer
                            .write_batch(&batch)
                            .await
                            .map_err(DataFusionError::Execution)?;
                        writer_mem_guard.try_resize(writer.memory_size())?;
                        if writer.estimated_size() >= write_max_file_size && iter.peek().is_some() {
                            break;
                        }
                    }

                    drop(writer_mem_guard);
                    let (file_path, bytes, df, guard) = finish_v2_delete_parquet(
                        data_url,
                        partition_dir,
                        spec_id,
                        partition,
                        writer,
                        Some((
                            target_path.as_str(),
                            file_min_pos.unwrap_or(0),
                            file_max_pos,
                        )),
                    )
                    .await?;
                    stage_object_now(store, cleanup, &file_path, bytes, guard).await?;
                    out_guard.try_grow(
                        estimate_data_file_bytes(&df)
                            .saturating_add(std::mem::size_of::<AddedDeleteEntry>()),
                    )?;
                    out.push(df);
                }
                map_guard.shrink_by(entry_bytes);
            }
        }
        PositionDeleteGranularity::Partition => {
            // Stream ordered `(file_path, pos)` rows lazily from the BTreeMap and RoaringTreemaps
            // directly into `chunk_rows` buffers without materializing an intermediate row Vec.
            struct ActiveFileCursor {
                path: String,
                iter: std::iter::Peekable<roaring::treemap::IntoIter>,
                entry_bytes: usize,
            }

            fn next_non_empty_cursor(
                map_iter: &mut std::collections::btree_map::IntoIter<
                    String,
                    (RoaringTreemap, usize),
                >,
                map_guard: &mut MemoryGuard,
            ) -> Option<ActiveFileCursor> {
                for (path, (positions, entry_bytes)) in map_iter {
                    if positions.is_empty() {
                        map_guard.shrink_by(entry_bytes);
                        continue;
                    }
                    let mut iter = positions.into_iter().peekable();
                    if iter.peek().is_some() {
                        return Some(ActiveFileCursor {
                            path,
                            iter,
                            entry_bytes,
                        });
                    }
                    map_guard.shrink_by(entry_bytes);
                }
                None
            }

            let mut cursor = next_non_empty_cursor(&mut map_iter, &mut map_guard);
            while cursor.is_some() {
                let mut writer = ArrowParquetWriter::try_new(
                    arrow_schema.as_ref(),
                    parquet_properties.clone(),
                    BudgetedParquetBuffer::new(Arc::clone(staged_budget)),
                )
                .map_err(DataFusionError::Execution)?;
                let mut writer_mem_guard =
                    MemoryGuard::new(Arc::clone(&staged_budget.memory_tracker));
                let mut single_file: Option<String> = None;
                let mut multiple_files = false;
                let mut min_pos: Option<i64> = None;
                let mut max_pos: i64 = 0;

                while cursor.is_some() {
                    let mut paths_builder =
                        StringBuilder::with_capacity(chunk_rows, chunk_rows.saturating_mul(64));
                    let mut pos_vals: Vec<i64> = Vec::with_capacity(chunk_rows);

                    while pos_vals.len() < chunk_rows {
                        let Some(active) = cursor.as_mut() else {
                            break;
                        };
                        if let Some(pos) = active.iter.next() {
                            let pos_i64 = i64::try_from(pos).map_err(|_| {
                                DataFusionError::Execution(
                                    "Position delete offset exceeds i64::MAX".into(),
                                )
                            })?;
                            match &single_file {
                                None => single_file = Some(active.path.clone()),
                                Some(prev) if prev != &active.path => multiple_files = true,
                                Some(_) => {}
                            }
                            min_pos.get_or_insert(pos_i64);
                            max_pos = pos_i64;
                            paths_builder.append_value(active.path.as_str());
                            pos_vals.push(pos_i64);
                            if active.iter.peek().is_none() {
                                let finished_bytes = active.entry_bytes;
                                map_guard.shrink_by(finished_bytes);
                                cursor = next_non_empty_cursor(&mut map_iter, &mut map_guard);
                            }
                        } else {
                            let finished_bytes = active.entry_bytes;
                            map_guard.shrink_by(finished_bytes);
                            cursor = next_non_empty_cursor(&mut map_iter, &mut map_guard);
                        }
                    }

                    if pos_vals.is_empty() {
                        break;
                    }
                    let batch = RecordBatch::try_new(
                        arrow_schema.clone(),
                        vec![
                            Arc::new(paths_builder.finish()),
                            Arc::new(Int64Array::from(pos_vals)),
                        ],
                    )?;
                    writer
                        .write_batch(&batch)
                        .await
                        .map_err(DataFusionError::Execution)?;
                    writer_mem_guard.try_resize(writer.memory_size())?;
                    if writer.estimated_size() >= write_max_file_size && cursor.is_some() {
                        break;
                    }
                }

                drop(writer_mem_guard);
                let single_ref = if !multiple_files {
                    single_file
                        .as_deref()
                        .map(|path| (path, min_pos.unwrap_or(0), max_pos))
                } else {
                    None
                };
                let (file_path, bytes, df, guard) = finish_v2_delete_parquet(
                    data_url,
                    partition_dir,
                    spec_id,
                    partition,
                    writer,
                    single_ref,
                )
                .await?;
                stage_object_now(store, cleanup, &file_path, bytes, guard).await?;
                out_guard.try_grow(
                    estimate_data_file_bytes(&df)
                        .saturating_add(std::mem::size_of::<AddedDeleteEntry>()),
                )?;
                out.push(df);
            }
        }
    }

    Ok((out, out_guard))
}

async fn finish_v2_delete_parquet(
    data_url: &DataLocation,
    partition_dir: &str,
    spec_id: i32,
    partition: &[Option<Literal>],
    writer: ArrowParquetWriter<BudgetedParquetBuffer>,
    single_referenced: Option<(&str, i64, i64)>,
) -> Result<(String, object_store::PutPayload, DataFile, StagedBytesGuard)> {
    let (buffer, meta) = writer.close().await.map_err(DataFusionError::Execution)?;
    let (payload, guard) = buffer.into_parts();
    let relative_path = data_url
        .layout
        .relative_path(partition_dir, write_location::parquet_file_name("delete"));
    let delete_file_path = write_location::manifest_file_path(&data_url.url, &relative_path);
    let mut delete_file =
        DataFileWriter::new(spec_id, delete_file_path.clone(), partition.to_vec())
            .finish_without_bounds(meta)
            .map(|outcome| outcome.data_file)
            .map_err(DataFusionError::Execution)?;
    delete_file.content = DataContentType::PositionDeletes;
    delete_file.sort_order_id = None;
    delete_file.equality_ids.clear();
    delete_file.value_counts.remove(&DELETE_FILE_PATH_ID);
    delete_file.value_counts.remove(&DELETE_FILE_POS_ID);
    delete_file.null_value_counts.remove(&DELETE_FILE_PATH_ID);
    delete_file.null_value_counts.remove(&DELETE_FILE_POS_ID);

    if let Some((only_path, min_pos, max_pos)) = single_referenced {
        delete_file.referenced_data_file = Some(only_path.to_string());
        let path_datum = Datum::new(
            PrimitiveType::String,
            PrimitiveLiteral::String(only_path.to_string()),
        );
        delete_file
            .lower_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum.clone());
        delete_file
            .upper_bounds
            .insert(DELETE_FILE_PATH_ID, path_datum);
        delete_file.lower_bounds.insert(
            DELETE_FILE_POS_ID,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(min_pos)),
        );
        delete_file.upper_bounds.insert(
            DELETE_FILE_POS_ID,
            Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(max_pos)),
        );
    } else {
        delete_file.referenced_data_file = None;
    }

    let _ = SAIL_PARQUET_CREATED_BY;
    Ok((delete_file_path, payload, delete_file, guard))
}

fn position_delete_arrow_schema() -> Schema {
    Schema::new(vec![
        Arc::new(
            Field::new(POS_DELETE_FILE_PATH_COL, DataType::Utf8, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_FILE_PATH_FIELD_ID_STR.to_string(),
            )]),
        ),
        Arc::new(
            Field::new(POS_DELETE_POS_COL, DataType::Int64, false).with_metadata([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                POS_DELETE_POS_FIELD_ID_STR.to_string(),
            )]),
        ),
    ])
}

struct SummaryCounts {
    added_delete_files: usize,
    added_pos_delete_files: usize,
    added_dvs: usize,
    added_position_deletes: u64,
    added_bytes: u64,
    removed_delete_files: usize,
    removed_pos_delete_files: usize,
    removed_dvs: usize,
    removed_position_deletes: u64,
    removed_bytes: u64,
    changed_partitions: usize,
}

fn build_summary(
    parent_summary: &Summary,
    custom_properties: &BTreeMap<String, String>,
    manifests: &[ManifestFile],
    counts: SummaryCounts,
) -> Result<Summary> {
    let mut summary = Summary::new(Operation::Replace);
    for (key, value) in custom_properties {
        summary = summary.with_property(key, value);
    }

    if counts.added_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::ADDED_DELETE_FILES,
            counts.added_delete_files.to_string(),
        );
    }
    if counts.added_pos_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::ADDED_POSITION_DELETE_FILES,
            counts.added_pos_delete_files.to_string(),
        );
    }
    if counts.added_dvs > 0 {
        summary = summary.with_property(summary_keys::ADDED_DVS, counts.added_dvs.to_string());
    }
    if counts.added_position_deletes > 0 {
        summary = summary.with_property(
            summary_keys::ADDED_POSITION_DELETES,
            counts.added_position_deletes.to_string(),
        );
    }
    if counts.added_bytes > 0 {
        summary = summary.with_property("added-files-size", counts.added_bytes.to_string());
    }

    if counts.removed_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_DELETE_FILES,
            counts.removed_delete_files.to_string(),
        );
    }
    if counts.removed_pos_delete_files > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_POSITION_DELETE_FILES,
            counts.removed_pos_delete_files.to_string(),
        );
    }
    if counts.removed_dvs > 0 {
        summary = summary.with_property(summary_keys::REMOVED_DVS, counts.removed_dvs.to_string());
    }
    if counts.removed_position_deletes > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_POSITION_DELETES,
            counts.removed_position_deletes.to_string(),
        );
    }
    if counts.removed_bytes > 0 {
        summary = summary.with_property(
            summary_keys::REMOVED_FILES_SIZE,
            counts.removed_bytes.to_string(),
        );
    }
    summary = summary.with_property(
        "changed-partition-count",
        counts.changed_partitions.to_string(),
    );

    let mut total_data_files: Option<i64> = Some(0);
    let mut total_delete_files: Option<i64> = Some(0);
    let mut total_records: Option<i64> = Some(0);
    for manifest in manifests {
        let active_files = manifest
            .added_files_count
            .zip(manifest.existing_files_count)
            .map(|(added, existing)| i64::from(added) + i64::from(existing));
        let active_rows = manifest
            .added_rows_count
            .zip(manifest.existing_rows_count)
            .map(|(added, existing)| added + existing);
        match manifest.content {
            ManifestContentType::Data => {
                total_data_files = total_data_files.zip(active_files).map(|(a, b)| a + b);
                total_records = total_records.zip(active_rows).map(|(a, b)| a + b);
            }
            ManifestContentType::Deletes => {
                total_delete_files = total_delete_files.zip(active_files).map(|(a, b)| a + b);
            }
        }
    }
    if let Some(total) = total_data_files {
        summary = summary.with_property(summary_keys::TOTAL_DATA_FILES, total.to_string());
    }
    if let Some(total) = total_delete_files {
        summary = summary.with_property(summary_keys::TOTAL_DELETE_FILES, total.to_string());
    }
    if let Some(total) = total_records {
        summary = summary.with_property(summary_keys::TOTAL_RECORDS, total.to_string());
    }
    if let Some(prev_pos_deletes) = parent_summary
        .additional_properties
        .get(summary_keys::TOTAL_POSITION_DELETES)
        .and_then(|val| val.parse::<u64>().ok())
    {
        let next = prev_pos_deletes
            .saturating_add(counts.added_position_deletes)
            .saturating_sub(counts.removed_position_deletes);
        summary = summary.with_property(summary_keys::TOTAL_POSITION_DELETES, next.to_string());
    }
    if let Some(prev_eq_deletes) = parent_summary
        .additional_properties
        .get(summary_keys::TOTAL_EQUALITY_DELETES)
    {
        summary = summary.with_property(summary_keys::TOTAL_EQUALITY_DELETES, prev_eq_deletes);
    }
    if let Some(prev_size) = parent_summary
        .additional_properties
        .get(summary_keys::TOTAL_FILES_SIZE)
        .and_then(|val| val.parse::<u64>().ok())
    {
        let next = prev_size
            .saturating_add(counts.added_bytes)
            .saturating_sub(counts.removed_bytes);
        summary = summary.with_property(summary_keys::TOTAL_FILES_SIZE, next.to_string());
    }

    Ok(summary)
}

fn build_output(
    schema: SchemaRef,
    rewritten_files: usize,
    added_files: usize,
    rewritten_bytes: u64,
    added_bytes: u64,
) -> Result<RecordBatch> {
    let rewritten_files = i32::try_from(rewritten_files).map_err(|_| {
        DataFusionError::Execution("rewritten_delete_files_count exceeds i32::MAX".into())
    })?;
    let added_files = i32::try_from(added_files).map_err(|_| {
        DataFusionError::Execution("added_delete_files_count exceeds i32::MAX".into())
    })?;
    let rewritten_bytes = i64::try_from(rewritten_bytes)
        .map_err(|_| DataFusionError::Execution("rewritten_bytes_count exceeds i64::MAX".into()))?;
    let added_bytes = i64::try_from(added_bytes)
        .map_err(|_| DataFusionError::Execution("added_bytes_count exceeds i64::MAX".into()))?;
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![rewritten_files])),
            Arc::new(Int32Array::from(vec![added_files])),
            Arc::new(Int64Array::from(vec![rewritten_bytes])),
            Arc::new(Int64Array::from(vec![added_bytes])),
        ],
    )?)
}

fn option_u64(options: &BTreeMap<String, String>, name: &str) -> Result<Option<u64>> {
    options
        .get(name)
        .map(|value| {
            value.parse::<u64>().map_err(|error| {
                DataFusionError::Plan(format!(
                    "Invalid rewrite_position_delete_files option '{name}={value}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_usize(options: &BTreeMap<String, String>, name: &str) -> Result<Option<usize>> {
    option_u64(options, name)?
        .map(|val| {
            usize::try_from(val).map_err(|error| {
                DataFusionError::Plan(format!(
                    "Invalid rewrite_position_delete_files option '{name}': {error}"
                ))
            })
        })
        .transpose()
}

fn option_bool(options: &BTreeMap<String, String>, name: &str) -> Result<Option<bool>> {
    options
        .get(name)
        .map(|value| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => plan_err!(
                "Invalid rewrite_position_delete_files option '{name}={value}': expected boolean"
            ),
        })
        .transpose()
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use sail_common_datafusion::lakeprocedure::LakeProcedureValue;

    use super::*;
    use crate::procedure::descriptor::IcebergProcedureType;
    use crate::spec::types::{NestedField, Type};

    fn make_invocation(options: Option<Vec<(&str, &str)>>) -> LakeProcedureInvocation {
        let procedure = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("descriptor");
        let options_arg = match options {
            Some(opts) => LakeProcedureValue::StringMap(
                opts.into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            None => LakeProcedureValue::Null,
        };
        LakeProcedureInvocation {
            procedure,
            arguments: vec![
                LakeProcedureValue::Utf8("t".to_string()),
                options_arg,
                LakeProcedureValue::Null,
            ],
        }
    }

    fn candidate(
        ordinal: usize,
        size_bytes: u64,
        spec_id: i32,
        partition: Vec<Option<Literal>>,
        seq: i64,
    ) -> CandidateDeleteEntry {
        CandidateDeleteEntry {
            key: DeleteEntryKey {
                manifest_path: "metadata/m0.avro".to_string(),
                manifest_ordinal: ordinal,
            },
            data_file: DataFile {
                content: DataContentType::PositionDeletes,
                file_path: format!("file:///table/data/del-{ordinal}.parquet"),
                file_format: DataFileFormat::Parquet,
                partition,
                record_count: 10,
                file_size_in_bytes: size_bytes,
                column_sizes: Default::default(),
                value_counts: Default::default(),
                null_value_counts: Default::default(),
                nan_value_counts: Default::default(),
                lower_bounds: Default::default(),
                upper_bounds: Default::default(),
                block_size_in_bytes: None,
                key_metadata: None,
                split_offsets: vec![],
                equality_ids: vec![],
                sort_order_id: None,
                first_row_id: None,
                partition_spec_id: spec_id,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
            size_bytes,
            data_sequence_number: seq,
        }
    }

    #[test]
    fn rejects_unknown_and_invalid_options() {
        let inv = make_invocation(Some(vec![("foo", "bar")]));
        let err = parse_raw_options(&inv).expect_err("unknown option must fail");
        assert!(
            err.to_string().contains(
                "Cannot use options [foo], they are not supported by the action or the rewriter BIN-PACK"
            ),
            "unexpected error: {err}"
        );

        let inv_order = make_invocation(Some(vec![("rewrite-job-order", "foo")]));
        let err = parse_raw_options(&inv_order).expect_err("bad job order");
        assert!(
            err.to_string()
                .contains("Invalid rewrite job order name: foo")
        );

        let inv_sizing = make_invocation(Some(vec![
            ("target-file-size-bytes", "100"),
            ("min-file-size-bytes", "100"),
        ]));
        let raw = parse_raw_options(&inv_sizing).expect("raw");
        assert!(resolve_options(&raw, &HashMap::new()).is_err());

        let inv_partial_zero = make_invocation(Some(vec![
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-commits", "0"),
        ]));
        let err = parse_raw_options(&inv_partial_zero).expect_err("zero max-commits must fail");
        assert!(
            err.to_string()
                .contains("'partial-progress.max-commits' must be > 0")
        );

        let inv_partial_ok = make_invocation(Some(vec![
            ("partial-progress.enabled", "true"),
            ("partial-progress.max-commits", "3"),
        ]));
        let raw_partial = parse_raw_options(&inv_partial_ok).expect("partial progress options");
        assert!(raw_partial.partial_progress_enabled);
        assert_eq!(raw_partial.partial_progress_max_commits, 3);
    }

    #[test]
    fn partitions_groups_into_at_most_max_commits_and_reconstructs_batches() {
        let inv = make_invocation(Some(vec![
            ("rewrite-all", "true"),
            ("max-file-group-input-files", "1"),
            ("rewrite-job-order", "bytes-desc"),
        ]));
        let raw = parse_raw_options(&inv).expect("raw");
        let opts = resolve_options(&raw, &HashMap::new()).expect("opts");
        let entries: Vec<_> = (0..5)
            .map(|i| {
                let p = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(i as i32)))];
                candidate(i, (i as u64 + 1) * 10, 0, p, i as i64 + 1)
            })
            .collect();
        let groups = select_delete_groups(entries.clone(), &opts).expect("groups");
        assert_eq!(groups.len(), 5);

        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let tracker = CoordinatorMemoryTracker::new(&pool, MAX_MATERIALIZED_BYTES);
        let batches_cap_2 = partition_groups_for_partial_progress_tracked(
            groups.clone(),
            2,
            MemoryGuard::new(Arc::clone(&tracker)),
            Arc::clone(&tracker),
        )
        .expect("batches_cap_2");
        assert_eq!(batches_cap_2.batches.len(), 2);
        assert_eq!(batches_cap_2.batches[0].0.len(), 3);
        assert_eq!(batches_cap_2.batches[1].0.len(), 2);
        assert!(batches_cap_2.guard.bytes > 0);
        assert!(tracker.peak_bytes() >= batches_cap_2.guard.bytes);

        let batches_cap_10 = partition_groups_for_partial_progress_tracked(
            groups.clone(),
            10,
            MemoryGuard::new(Arc::clone(&tracker)),
            Arc::clone(&tracker),
        )
        .expect("batches_cap_10");
        assert_eq!(batches_cap_10.batches.len(), 5);
        assert!(batches_cap_10.batches.iter().all(|(b, _)| b.len() == 1));

        // Reconstructing batch 0 preserves order and drops entries no longer live.
        let mut remaining = entries;
        remaining.remove(4); // drop highest-byte candidate (index 4)
        let rebuilt = select_batch_groups(remaining, &batches_cap_2.batches[0].0).expect("rebuilt");
        assert_eq!(rebuilt.len(), 2);
        assert_eq!(rebuilt[0].input_bytes, 40);
        assert_eq!(rebuilt[1].input_bytes, 30);

        // Exceeding the coordinator limit when reserving batch identities fails with ResourcesExhausted.
        let tiny_tracker = CoordinatorMemoryTracker::new(&pool, 1);
        let err = partition_groups_for_partial_progress_tracked(
            groups,
            2,
            MemoryGuard::new(Arc::clone(&tiny_tracker)),
            Arc::clone(&tiny_tracker),
        )
        .err()
        .expect("tiny limit must fail");
        assert!(matches!(err, DataFusionError::ResourcesExhausted(_)));

        // Fatal vs recoverable partial-progress error classification.
        assert!(is_fatal_partial_progress_error(&DataFusionError::External(
            Box::new(
                sail_common_datafusion::error::CommitStateUnknownError::from(
                    "lost ack".to_string()
                )
            )
        )));
        assert!(is_fatal_partial_progress_error(&DataFusionError::External(
            Box::new(sail_catalog::error::CatalogError::CommitStateUnknown(
                "ambiguous".to_string().into()
            ))
        )));
        assert!(is_fatal_partial_progress_error(
            &DataFusionError::ResourcesExhausted("oom".into())
        ));
        assert!(!is_fatal_partial_progress_error(
            &DataFusionError::Execution("unreadable delete file".into())
        ));
    }

    #[test]
    fn uses_delete_target_file_size_default_and_table_property() {
        let inv = make_invocation(None);
        let raw = parse_raw_options(&inv).expect("raw");
        let resolved = resolve_options(&raw, &HashMap::new()).expect("resolved");
        assert_eq!(resolved.target_file_size, 64 * 1024 * 1024);
        assert_eq!(resolved.min_file_size, 48 * 1024 * 1024);

        let mut props = HashMap::new();
        props.insert(TARGET_FILE_SIZE_PROPERTY.to_string(), "1000".to_string());
        let resolved_from_prop = resolve_options(&raw, &props).expect("resolved from prop");
        assert_eq!(resolved_from_prop.target_file_size, 1000);
        assert_eq!(resolved_from_prop.min_file_size, 750);
        assert_eq!(resolved_from_prop.max_file_size, 1800);
        assert_eq!(resolved_from_prop.write_max_file_size, 1400);
    }

    #[test]
    fn groups_by_partition_splits_by_max_group_size_and_orders_jobs() {
        let inv = make_invocation(Some(vec![
            ("rewrite-all", "true"),
            ("max-file-group-size-bytes", "25"),
            ("rewrite-job-order", "bytes-desc"),
        ]));
        let raw = parse_raw_options(&inv).expect("raw");
        let opts = resolve_options(&raw, &HashMap::new()).expect("opts");

        let p0 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(0)))];
        let p1 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1)))];
        let entries = vec![
            candidate(0, 10, 0, p0.clone(), 2),
            candidate(1, 12, 0, p0.clone(), 5),
            candidate(2, 15, 0, p0, 3),
            candidate(3, 50, 0, p1, 7),
        ];
        let groups = select_delete_groups(entries, &opts).expect("groups");
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].input_bytes, 50);
        assert_eq!(groups[0].max_data_sequence_number, 7);
        assert_eq!(groups[1].input_bytes, 22);
        assert_eq!(groups[1].max_data_sequence_number, 5);
        assert_eq!(groups[2].input_bytes, 15);
        assert_eq!(groups[2].max_data_sequence_number, 3);
    }

    #[test]
    fn resolves_historical_manifest_schema_when_partition_column_dropped() {
        let historical_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "p",
                    Type::Primitive(PrimitiveType::Int),
                )),
            ])
            .build()
            .expect("historical schema");
        let current_schema = IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .expect("current schema without p");
        let old_spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "p", Transform::Identity)
            .build();

        let (selected, selected_id) = resolve_manifest_schema_for_spec(
            &old_spec,
            &current_schema,
            1,
            std::slice::from_ref(&historical_schema),
            None,
        );
        assert_eq!(selected_id, 0);
        assert!(selected.field_by_id(2).is_some());
    }

    #[tokio::test]
    async fn enforces_read_budget_on_precounted_data_manifests_and_memory_limits() {
        let table_url = Url::parse("memory://bucket/table/").expect("url");
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/table/data/").expect("data url"));
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");

        let schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .expect("schema"),
        );
        let spec = PartitionSpec::builder().with_spec_id(0).build();

        // Write a real position-delete Parquet file referencing a live data file.
        let encode_tracker = CoordinatorMemoryTracker::new(
            &(Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024)) as Arc<dyn MemoryPool>),
            10 * 1024 * 1024,
        );
        let encode_budget = SharedStagedBudget::new(MAX_OUTPUT_BYTES, Arc::clone(&encode_tracker));
        let mut tracked = TrackedPositionMap::new(Arc::clone(&encode_tracker));
        tracked
            .union_bitmap(
                "memory://bucket/table/data/data-0.parquet",
                RoaringTreemap::from_iter(0..200),
            )
            .expect("union");
        let mut setup_cleanup = Mutex::new(TrackedCleanup::new(
            store.clone(),
            Arc::clone(&encode_tracker),
        ));
        let (mut written, _out_guard) = encode_v2_position_delete_files(
            &store,
            &setup_cleanup,
            &data_url,
            "",
            0,
            &[],
            tracked,
            PositionDeleteGranularity::Partition,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &encode_budget,
        )
        .await
        .expect("encode delete parquet");
        setup_cleanup.get_mut().expect("lock").cleanup.disarm();
        let del_df = written.remove(0);

        // Pre-counted data manifest with 2 live data entries.
        let data_meta = ManifestMetadata::new(
            Arc::clone(&schema),
            0,
            spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Data,
        );
        let mut data_writer = ManifestWriter::new(Some(10), None, data_meta);
        for idx in 0..2 {
            data_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                DataFile {
                    content: DataContentType::Data,
                    file_path: format!("memory://bucket/table/data/data-{idx}.parquet"),
                    file_format: DataFileFormat::Parquet,
                    partition: vec![],
                    record_count: 500,
                    file_size_in_bytes: 1024,
                    column_sizes: Default::default(),
                    value_counts: Default::default(),
                    null_value_counts: Default::default(),
                    nan_value_counts: Default::default(),
                    lower_bounds: Default::default(),
                    upper_bounds: Default::default(),
                    block_size_in_bytes: None,
                    key_metadata: None,
                    split_offsets: vec![],
                    equality_ids: vec![],
                    sort_order_id: None,
                    first_row_id: None,
                    partition_spec_id: 0,
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            ));
        }
        let data_avro = data_writer.to_avro_bytes_v2().expect("data avro");
        let mut data_manifest = data_writer
            .into_manifest_file("memory://bucket/table/metadata/data-m.avro".into(), 1, 10)
            .expect("data manifest");
        data_manifest.manifest_length = data_avro.len() as i64;
        assert!(!missing_counts(&data_manifest));
        store
            .prefixed
            .put(&ObjectPath::from("metadata/data-m.avro"), data_avro.into())
            .await
            .expect("put data manifest");

        let del_meta = ManifestMetadata::new(
            Arc::clone(&schema),
            0,
            spec.clone(),
            FormatVersion::V2,
            ManifestContentType::Deletes,
        );
        let mut del_writer = ManifestWriter::new(Some(10), None, del_meta);
        del_writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            del_df,
        ));
        let del_avro = del_writer.to_avro_bytes_v2().expect("del avro");
        let mut del_manifest = del_writer
            .into_manifest_file("memory://bucket/table/metadata/del-m.avro".into(), 1, 10)
            .expect("del manifest");
        del_manifest.manifest_length = del_avro.len() as i64;
        store
            .prefixed
            .put(&ObjectPath::from("metadata/del-m.avro"), del_avro.into())
            .await
            .expect("put del manifest");

        let mut list = ManifestListWriter::new();
        list.append(data_manifest);
        list.append(del_manifest);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: None,
            })
            .expect("list bytes");
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/snap-10.avro"),
                list_bytes.into(),
            )
            .await
            .expect("put list");

        let snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("memory://bucket/table/metadata/snap-10.avro")
            .with_summary(Summary::new(Operation::Append))
            .build()
            .expect("snapshot");
        let table_meta = TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: "memory://bucket/table".to_string(),
            last_sequence_number: 1,
            last_updated_ms: 1,
            last_column_id: 1,
            schemas: vec![(*schema).clone()],
            current_schema_id: 0,
            partition_specs: vec![spec],
            default_spec_id: 0,
            last_partition_id: 999,
            properties: HashMap::new(),
            current_snapshot_id: Some(10),
            snapshots: vec![snapshot],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        };

        let inv = make_invocation(Some(vec![("rewrite-all", "true")]));
        let op = RewritePositionDeleteFiles::from_invocation(&inv, None).expect("op");
        let out_schema = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("desc")
            .schema();
        let ctx = TaskContext::default();

        // 1. Entry budget of 4 allows reading the 2-entry manifest list + 1-entry delete manifest
        //    (3 entries total), then MUST fail when reading the 2-entry pre-counted data manifest!
        let tracker_ok = CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);
        let budget_err = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema.clone(),
                ManifestReadBudget::new(MAX_INPUT_BYTES, 4),
                tracker_ok,
                MAX_OUTPUT_BYTES,
            )
            .await
            .err()
            .expect("pre-counted data manifest must consume read_budget");
        assert!(
            budget_err.to_string().contains("entry") || budget_err.to_string().contains("limit"),
            "unexpected budget error: {budget_err}"
        );

        // 2. Tiny coordinator memory limit (64 bytes) rejects position collection immediately.
        let tiny_tracker = CoordinatorMemoryTracker::new(ctx.memory_pool(), 64);
        let mem_err = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema.clone(),
                ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                tiny_tracker,
                MAX_OUTPUT_BYTES,
            )
            .await
            .err()
            .expect("tiny coordinator memory limit must fail");
        assert!(
            mem_err.to_string().contains("memory limit"),
            "unexpected mem error: {mem_err}"
        );

        // 3. Normal limits succeed and release all tracked memory on completion.
        let tracker = CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);
        let prepared = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema,
                ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                Arc::clone(&tracker),
                MAX_OUTPUT_BYTES,
            )
            .await
            .expect("normal prepare");
        assert!(prepared.operation.changed);
        assert!(tracker.peak_bytes() > 0);
        // Cleanup registry reservation stays active while `prepared.cleanup` is alive, then drops to 0.
        assert!(tracker.state.lock().expect("lock").1 > 0);
        let mut prepared = prepared;
        prepared.cleanup.disarm();
        drop(prepared);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
    }

    #[tokio::test]
    async fn skips_excluded_delete_and_data_manifests_via_partition_summaries() {
        use datafusion::logical_expr::{col, lit};

        let table_url = Url::parse("memory://bucket/part-table/").expect("url");
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/part-table/data/").expect("data url"));
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");

        let schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "p",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                ])
                .build()
                .expect("schema"),
        );
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "p", Transform::Identity)
            .build();
        let p1 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1)))];
        let p2 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(2)))];

        let encode_tracker = CoordinatorMemoryTracker::new(
            &(Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024)) as Arc<dyn MemoryPool>),
            10 * 1024 * 1024,
        );
        let encode_budget = SharedStagedBudget::new(MAX_OUTPUT_BYTES, Arc::clone(&encode_tracker));
        let mut tracked = TrackedPositionMap::new(Arc::clone(&encode_tracker));
        tracked
            .union_bitmap(
                "memory://bucket/part-table/data/p1-data-0.parquet",
                RoaringTreemap::from_iter(0..10),
            )
            .expect("union");
        let mut setup_cleanup = Mutex::new(TrackedCleanup::new(
            store.clone(),
            Arc::clone(&encode_tracker),
        ));
        let (mut written, _out_guard) = encode_v2_position_delete_files(
            &store,
            &setup_cleanup,
            &data_url,
            "",
            0,
            &p1,
            tracked,
            PositionDeleteGranularity::Partition,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &encode_budget,
        )
        .await
        .expect("encode delete parquet");
        setup_cleanup.get_mut().expect("lock").cleanup.disarm();
        let del_df_p1 = written.remove(0);

        let make_data_file = |path: String, partition: Vec<Option<Literal>>| DataFile {
            content: DataContentType::Data,
            file_path: path,
            file_format: DataFileFormat::Parquet,
            partition,
            record_count: 100,
            file_size_in_bytes: 1024,
            column_sizes: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            nan_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // Partition p = 1 data manifest (1 entry) + delete manifest (1 entry), stored in memory.
        let mut p1_data_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        p1_data_writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            make_data_file(
                "memory://bucket/part-table/data/p1-data-0.parquet".into(),
                p1.clone(),
            ),
        ));
        let p1_data_avro = p1_data_writer.to_avro_bytes_v2().expect("p1 data avro");
        let mut p1_data_manifest = p1_data_writer
            .into_manifest_file(
                "memory://bucket/part-table/metadata/p1-data.avro".into(),
                1,
                10,
            )
            .expect("p1 data manifest");
        p1_data_manifest.manifest_length = p1_data_avro.len() as i64;
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/p1-data.avro"),
                p1_data_avro.into(),
            )
            .await
            .expect("put p1 data");

        let mut p1_del_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Deletes,
            ),
        );
        p1_del_writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            del_df_p1.clone(),
        ));
        let p1_del_avro = p1_del_writer.to_avro_bytes_v2().expect("p1 del avro");
        let mut p1_del_manifest = p1_del_writer
            .into_manifest_file(
                "memory://bucket/part-table/metadata/p1-del.avro".into(),
                1,
                10,
            )
            .expect("p1 del manifest");
        p1_del_manifest.manifest_length = p1_del_avro.len() as i64;
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/p1-del.avro"),
                p1_del_avro.into(),
            )
            .await
            .expect("put p1 del");

        // Partition p = 2 manifests (5 entries each, pre-counted) are intentionally NOT written
        // to the object store: if either manifest were read, prepare_with_limits would fail with
        // either NotFound or entry-budget exhaustion.
        let mut p2_data_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        for idx in 0..5 {
            p2_data_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                make_data_file(
                    format!("memory://bucket/part-table/data/p2-data-{idx}.parquet"),
                    p2.clone(),
                ),
            ));
        }
        let p2_data_avro = p2_data_writer.to_avro_bytes_v2().expect("p2 data avro");
        let mut p2_data_manifest = p2_data_writer
            .into_manifest_file(
                "memory://bucket/part-table/metadata/p2-data-unwritten.avro".into(),
                1,
                10,
            )
            .expect("p2 data manifest");
        p2_data_manifest.manifest_length = p2_data_avro.len() as i64;
        assert!(!missing_counts(&p2_data_manifest));

        let mut p2_del_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Deletes,
            ),
        );
        for idx in 0..5 {
            let mut df = del_df_p1.clone();
            df.file_path = format!("memory://bucket/part-table/data/p2-del-{idx}.parquet");
            df.partition = p2.clone();
            p2_del_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                df,
            ));
        }
        let p2_del_avro = p2_del_writer.to_avro_bytes_v2().expect("p2 del avro");
        let mut p2_del_manifest = p2_del_writer
            .into_manifest_file(
                "memory://bucket/part-table/metadata/p2-del-unwritten.avro".into(),
                1,
                10,
            )
            .expect("p2 del manifest");
        p2_del_manifest.manifest_length = p2_del_avro.len() as i64;
        assert!(!missing_counts(&p2_del_manifest));

        let mut list = ManifestListWriter::new();
        list.append(p1_data_manifest);
        list.append(p2_data_manifest);
        list.append(p1_del_manifest);
        list.append(p2_del_manifest);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: None,
            })
            .expect("list bytes");
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/snap-10.avro"),
                list_bytes.into(),
            )
            .await
            .expect("put list");

        let snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("memory://bucket/part-table/metadata/snap-10.avro")
            .with_summary(Summary::new(Operation::Append))
            .build()
            .expect("snapshot");
        let table_meta = TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: "memory://bucket/part-table".to_string(),
            last_sequence_number: 1,
            last_updated_ms: 1,
            last_column_id: 2,
            schemas: vec![(*schema).clone()],
            current_schema_id: 0,
            partition_specs: vec![spec],
            default_spec_id: 0,
            last_partition_id: 1000,
            properties: HashMap::new(),
            current_snapshot_id: Some(10),
            snapshots: vec![snapshot],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        };

        let predicate = Predicate::new(&schema, &col("p").eq(lit(1i32)));
        assert!(predicate.supported());
        let inv = make_invocation(Some(vec![("rewrite-all", "true")]));
        let op = RewritePositionDeleteFiles::from_invocation(&inv, Some(predicate)).expect("op");
        let out_schema = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("desc")
            .schema();
        let ctx = TaskContext::default();
        let tracker = CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);

        // Entry budget of 6 is ONLY enough for the 4 manifest-list entries plus p = 1's 1 delete
        // entry + 1 data entry (reading either 5-entry p = 2 manifest would exceed the budget and
        // fail with NotFound since those manifests are not stored).
        let prepared = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema,
                ManifestReadBudget::new(MAX_INPUT_BYTES, 6),
                Arc::clone(&tracker),
                MAX_OUTPUT_BYTES,
            )
            .await
            .expect("excluded p=2 manifests must be pruned without reading");
        assert!(prepared.operation.changed);
        let mut prepared = prepared;
        prepared.cleanup.disarm();
        drop(prepared);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
    }

    #[test]
    fn v3_bitmap_transfer_releases_source_before_destination_reserve() {
        let bitmap = RoaringTreemap::from_iter((0..10_000).map(|i| i * 3));
        let path = "memory://bucket/table/data/data-0.parquet";
        let entry_bytes = TrackedPositionMap::estimate_entry_bytes(path, &bitmap);
        // Limit is > 1x entry_bytes but < 2x entry_bytes, so double-charging would fail.
        let limit = entry_bytes + (entry_bytes / 2);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let tracker = CoordinatorMemoryTracker::new(&pool, limit);

        let mut source = TrackedPositionMap::new(Arc::clone(&tracker));
        source.union_bitmap(path, bitmap).expect("source union");

        let mut dest = TrackedPositionMap::new(Arc::clone(&tracker));
        let (mut entries_iter, mut source_guard) = source.into_parts();
        for (file_path, (positions, bytes)) in &mut entries_iter {
            source_guard.shrink_by(bytes);
            dest.union_bitmap(&file_path, positions)
                .expect("transfer must not double-charge memory tracker");
        }
        drop(source_guard);
        assert_eq!(tracker.peak_bytes(), entry_bytes);
        drop(dest);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
    }

    #[tokio::test]
    async fn concurrent_v2_encoders_share_staged_output_budget_and_memory_tracker() {
        let table_url = Url::parse("memory://bucket/table/").expect("table url");
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/table/data/").expect("data url"));
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024));
        let probe_tracker = CoordinatorMemoryTracker::new(&pool, 10 * 1024 * 1024);
        let probe_budget = SharedStagedBudget::new(MAX_OUTPUT_BYTES, Arc::clone(&probe_tracker));
        let mut probe_cleanup = Mutex::new(TrackedCleanup::new(
            store.clone(),
            Arc::clone(&probe_tracker),
        ));

        let mut probe_map = TrackedPositionMap::new(Arc::clone(&probe_tracker));
        probe_map
            .union_bitmap(
                "memory://bucket/table/data/data-0.parquet",
                RoaringTreemap::from_iter(0..200),
            )
            .expect("probe union");
        let (probe_out, probe_out_guard) = encode_v2_position_delete_files(
            &store,
            &probe_cleanup,
            &data_url,
            "",
            0,
            &[],
            probe_map,
            PositionDeleteGranularity::Partition,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &probe_budget,
        )
        .await
        .expect("probe encode");
        probe_cleanup.get_mut().expect("lock").cleanup.disarm();
        let single_file_len = probe_out[0].file_size_in_bytes as usize;
        drop(probe_out_guard);
        drop(probe_cleanup);
        assert_eq!(probe_tracker.state.lock().expect("lock").1, 0);

        // Shared limit allows 1 in-flight encoded Parquet file across concurrent groups, not 2.
        let shared_limit = single_file_len + (single_file_len / 2);
        let tracker = CoordinatorMemoryTracker::new(&pool, 10 * 1024 * 1024);
        let shared_budget = SharedStagedBudget::new(shared_limit, Arc::clone(&tracker));
        let cleanup = Mutex::new(TrackedCleanup::new(store.clone(), Arc::clone(&tracker)));

        // Hold an active in-flight reservation representing a peer concurrent encoder.
        let peer_guard = shared_budget
            .try_reserve(single_file_len)
            .expect("peer reserve");
        let mut map = TrackedPositionMap::new(Arc::clone(&tracker));
        map.union_bitmap(
            "memory://bucket/table/data/data-1.parquet",
            RoaringTreemap::from_iter(0..200),
        )
        .expect("union");
        let err = encode_v2_position_delete_files(
            &store,
            &cleanup,
            &data_url,
            "",
            0,
            &[],
            map,
            PositionDeleteGranularity::Partition,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &shared_budget,
        )
        .await
        .expect_err("concurrent v2 encoder must hit shared staged budget");
        assert!(
            err.to_string().contains("staged output byte limit"),
            "unexpected error: {err}"
        );
        drop(peer_guard);
        drop(cleanup);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
        assert_eq!(*shared_budget.used.lock().expect("lock"), 0);
    }

    #[tokio::test]
    async fn single_group_rolling_multiple_v2_files_exceeds_working_budget() {
        let table_url = Url::parse("memory://bucket/roll-table/").expect("table url");
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/roll-table/data/").expect("data url"));
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024));
        let probe_tracker = CoordinatorMemoryTracker::new(&pool, 10 * 1024 * 1024);
        let probe_budget = SharedStagedBudget::new(MAX_OUTPUT_BYTES, Arc::clone(&probe_tracker));
        let mut probe_cleanup = Mutex::new(TrackedCleanup::new(
            store.clone(),
            Arc::clone(&probe_tracker),
        ));

        let mut probe_map = TrackedPositionMap::new(Arc::clone(&probe_tracker));
        probe_map
            .union_bitmap(
                "memory://bucket/roll-table/data/data-0.parquet",
                RoaringTreemap::from_iter(0..200),
            )
            .expect("probe union");
        let (probe_out, probe_out_guard) = encode_v2_position_delete_files(
            &store,
            &probe_cleanup,
            &data_url,
            "",
            0,
            &[],
            probe_map,
            PositionDeleteGranularity::File,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &probe_budget,
        )
        .await
        .expect("probe encode");
        probe_cleanup.get_mut().expect("lock").cleanup.disarm();
        let single_file_len = probe_out[0].file_size_in_bytes as usize;
        drop(probe_out_guard);
        drop(probe_cleanup);

        // One single group with 3 target files produces 3 rolled Parquet files whose combined size
        // (3 * single_file_len) exceeds working_limit (1.5 * single_file_len).
        let working_limit = single_file_len + (single_file_len / 2);
        let tracker = CoordinatorMemoryTracker::new(&pool, 10 * 1024 * 1024);
        let shared_budget = SharedStagedBudget::new(working_limit, Arc::clone(&tracker));
        let mut cleanup = Mutex::new(TrackedCleanup::new(store.clone(), Arc::clone(&tracker)));

        let mut group_map = TrackedPositionMap::new(Arc::clone(&tracker));
        for idx in 0..3 {
            group_map
                .union_bitmap(
                    &format!("memory://bucket/roll-table/data/data-{idx}.parquet"),
                    RoaringTreemap::from_iter(0..200),
                )
                .expect("group union");
        }
        let (written, out_guard) = encode_v2_position_delete_files(
            &store,
            &cleanup,
            &data_url,
            "",
            0,
            &[],
            group_map,
            PositionDeleteGranularity::File,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &shared_budget,
        )
        .await
        .expect("single group rolling multiple files must stage each file immediately");
        assert_eq!(written.len(), 3);
        let total_written: usize = written
            .iter()
            .map(|df| df.file_size_in_bytes as usize)
            .sum();
        assert!(total_written > working_limit);
        // Retained output descriptors and cleanup paths remain charged until dropped.
        assert!(tracker.state.lock().expect("lock").1 > 0);
        assert_eq!(*shared_budget.used.lock().expect("lock"), 0);
        cleanup.get_mut().expect("lock").cleanup.disarm();
        drop(out_guard);
        drop(cleanup);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
    }

    #[tokio::test]
    async fn v2_budgeted_parquet_sink_enforces_limit_during_write() {
        let table_url = Url::parse("memory://bucket/table/").expect("table url");
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/table/data/").expect("data url"));
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024));
        let tracker = CoordinatorMemoryTracker::new(&pool, 10 * 1024 * 1024);
        // Tiny 256-byte staged output limit: smaller than a single encoded Parquet file.
        let tiny_budget = SharedStagedBudget::new(256, Arc::clone(&tracker));
        let cleanup = Mutex::new(TrackedCleanup::new(store.clone(), Arc::clone(&tracker)));

        let mut map = TrackedPositionMap::new(Arc::clone(&tracker));
        map.union_bitmap(
            "memory://bucket/table/data/data-0.parquet",
            RoaringTreemap::from_iter(0..200),
        )
        .expect("union");
        let err = encode_v2_position_delete_files(
            &store,
            &cleanup,
            &data_url,
            "",
            0,
            &[],
            map,
            PositionDeleteGranularity::Partition,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &tiny_budget,
        )
        .await
        .expect_err("budgeted parquet sink must reject writes exceeding staged limit");
        assert!(
            err.to_string().contains("staged output byte limit"),
            "unexpected error: {err}"
        );
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
        assert_eq!(*tiny_budget.used.lock().expect("lock"), 0);
    }

    #[tokio::test]
    async fn v3_excludes_native_puffin_dvs_when_only_other_partition_has_unselected_legacy_file() {
        let table_url = Url::parse("memory://bucket/v3-table/").expect("url");
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");

        let schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "p",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                ])
                .build()
                .expect("schema"),
        );
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "p", Transform::Identity)
            .build();
        let p_a = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1)))];
        let p_b = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(2)))];

        let mut del_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V3,
                ManifestContentType::Deletes,
            ),
        );
        // Partition A: 1 small legacy Parquet delete file (below default min-input-files=5).
        del_writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            DataFile {
                content: DataContentType::PositionDeletes,
                file_path: "memory://bucket/v3-table/data/legacy-a.parquet".into(),
                file_format: DataFileFormat::Parquet,
                partition: p_a,
                record_count: 1,
                file_size_in_bytes: 512,
                column_sizes: Default::default(),
                value_counts: Default::default(),
                null_value_counts: Default::default(),
                nan_value_counts: Default::default(),
                lower_bounds: Default::default(),
                upper_bounds: Default::default(),
                block_size_in_bytes: None,
                key_metadata: None,
                split_offsets: vec![],
                equality_ids: vec![],
                sort_order_id: None,
                first_row_id: None,
                partition_spec_id: 0,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        ));
        // Partition B: 5 native Puffin deletion vectors (would meet min-input-files=5 if not excluded).
        for idx in 0..5 {
            del_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(2),
                Some(2),
                DataFile {
                    content: DataContentType::PositionDeletes,
                    file_path: format!("memory://bucket/v3-table/data/dv-b-{idx}.puffin"),
                    file_format: DataFileFormat::Puffin,
                    partition: p_b.clone(),
                    record_count: 1,
                    file_size_in_bytes: 128,
                    column_sizes: Default::default(),
                    value_counts: Default::default(),
                    null_value_counts: Default::default(),
                    nan_value_counts: Default::default(),
                    lower_bounds: Default::default(),
                    upper_bounds: Default::default(),
                    block_size_in_bytes: None,
                    key_metadata: None,
                    split_offsets: vec![],
                    equality_ids: vec![],
                    sort_order_id: None,
                    first_row_id: None,
                    partition_spec_id: 0,
                    referenced_data_file: Some(format!(
                        "memory://bucket/v3-table/data/b-{idx}.parquet"
                    )),
                    content_offset: Some(4),
                    content_size_in_bytes: Some(48),
                },
            ));
        }
        let del_avro = del_writer.to_avro_bytes_v2().expect("del avro");
        let mut del_manifest = del_writer
            .into_manifest_file("memory://bucket/v3-table/metadata/del-m.avro".into(), 2, 10)
            .expect("del manifest");
        del_manifest.manifest_length = del_avro.len() as i64;
        store
            .prefixed
            .put(&ObjectPath::from("metadata/del-m.avro"), del_avro.into())
            .await
            .expect("put del");

        let mut list = ManifestListWriter::new();
        list.append(del_manifest);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V3,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 2,
                first_row_id: Some(0),
            })
            .expect("list bytes");
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/snap-10.avro"),
                list_bytes.into(),
            )
            .await
            .expect("put list");

        let snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(2)
            .with_schema_id(0)
            .with_manifest_list("memory://bucket/v3-table/metadata/snap-10.avro")
            .with_first_row_id(0)
            .with_added_rows(0)
            .with_summary(Summary::new(Operation::Append))
            .build()
            .expect("snapshot");
        let table_meta = TableMetadata {
            format_version: FormatVersion::V3,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: "memory://bucket/v3-table".to_string(),
            last_sequence_number: 2,
            last_updated_ms: 1,
            last_column_id: 2,
            schemas: vec![(*schema).clone()],
            current_schema_id: 0,
            partition_specs: vec![spec],
            default_spec_id: 0,
            last_partition_id: 1000,
            properties: HashMap::from([(
                PARQUET_COMPRESSION_CODEC_PROPERTY.to_string(),
                "brotli".to_string(),
            )]),
            current_snapshot_id: Some(10),
            snapshots: vec![snapshot],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: Some(0),
        };

        let inv = make_invocation(None);
        let op = RewritePositionDeleteFiles::from_invocation(&inv, None).expect("op");
        let out_schema = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("desc")
            .schema();
        let ctx = TaskContext::default();
        let tracker = CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);
        let prepared = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema,
                ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                tracker,
                MAX_OUTPUT_BYTES,
            )
            .await
            .expect("v3 rewrite must ignore unsupported Parquet codec properties");
        assert!(
            !prepared.operation.changed,
            "native Puffin DVs in partition B must not be rewritten when partition A's legacy file is below min-input-files"
        );
    }

    #[test]
    fn v3_puffin_encoding_releases_source_guard_before_staging_output() {
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/table/data/").expect("data url"));
        let bitmap = RoaringTreemap::from_iter((0..10_000).map(|i| i * 3));
        let path = "memory://bucket/table/data/data-0.parquet";
        let entry_bytes = TrackedPositionMap::estimate_entry_bytes(path, &bitmap);
        // Limit is > 1x entry_bytes (and > 1x encoded Puffin file), but < 2x entry_bytes so
        // holding state_guard while reserving the staged Puffin output would fail.
        let limit = entry_bytes + (entry_bytes / 2);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let tracker = CoordinatorMemoryTracker::new(&pool, limit);
        let staged_budget = SharedStagedBudget::new(limit, Arc::clone(&tracker));

        let mut map = TrackedPositionMap::new(Arc::clone(&tracker));
        map.union_bitmap(path, bitmap).expect("union");
        let (entries, mut state_guard) = map.into_parts();
        let mut encoder = DeletionVectorEncoder::new(&data_url, 64 * 1024 * 1024);
        let mut encoder_guard = MemoryGuard::new(Arc::clone(&tracker));
        for (file_path, (positions, bytes)) in entries {
            assert!(
                encoder
                    .push(DeletionVector {
                        referenced_data_file: file_path,
                        partition_spec_id: 0,
                        partition: vec![],
                        positions,
                    })
                    .expect("push")
                    .is_none()
            );
            state_guard.shrink_by(bytes);
            encoder_guard
                .try_resize(encoder.memory_size())
                .expect("encoder resize");
        }
        drop(state_guard);
        let puffin = encoder.finish().expect("finish").expect("puffin file");
        drop(encoder_guard);
        let staged_guard = staged_budget
            .try_reserve(puffin.bytes.len())
            .expect("staged reserve must succeed after releasing source and encoder guards");
        drop(staged_guard);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
    }

    #[tokio::test]
    async fn incremental_staging_bounds_working_memory_instead_of_total_rewrite_output() {
        let table_url = Url::parse("memory://bucket/inc-table/").expect("url");
        let data_url =
            DataLocation::from(Url::parse("memory://bucket/inc-table/data/").expect("data url"));
        let store = StoreContext::new(Arc::new(InMemory::new()), &table_url).expect("store");

        let schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "p",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                ])
                .build()
                .expect("schema"),
        );
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "p", Transform::Identity)
            .build();

        let encode_tracker = CoordinatorMemoryTracker::new(
            &(Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024)) as Arc<dyn MemoryPool>),
            10 * 1024 * 1024,
        );
        let encode_budget = SharedStagedBudget::new(MAX_OUTPUT_BYTES, Arc::clone(&encode_tracker));

        let mut data_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        let mut del_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Deletes,
            ),
        );

        let mut single_del_size = 0usize;
        for part in 1..=3 {
            let p_lit = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(part)))];
            let data_path = format!("memory://bucket/inc-table/data/data-p{part}.parquet");
            data_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                DataFile {
                    content: DataContentType::Data,
                    file_path: data_path.clone(),
                    file_format: DataFileFormat::Parquet,
                    partition: p_lit.clone(),
                    record_count: 500,
                    file_size_in_bytes: 1024,
                    column_sizes: Default::default(),
                    value_counts: Default::default(),
                    null_value_counts: Default::default(),
                    nan_value_counts: Default::default(),
                    lower_bounds: Default::default(),
                    upper_bounds: Default::default(),
                    block_size_in_bytes: None,
                    key_metadata: None,
                    split_offsets: vec![],
                    equality_ids: vec![],
                    sort_order_id: None,
                    first_row_id: None,
                    partition_spec_id: 0,
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            ));

            let mut tracked = TrackedPositionMap::new(Arc::clone(&encode_tracker));
            tracked
                .union_bitmap(&data_path, RoaringTreemap::from_iter(0..200))
                .expect("union");
            let mut setup_cleanup = Mutex::new(TrackedCleanup::new(
                store.clone(),
                Arc::clone(&encode_tracker),
            ));
            let (mut written, _out_guard) = encode_v2_position_delete_files(
                &store,
                &setup_cleanup,
                &data_url,
                "",
                0,
                &p_lit,
                tracked,
                PositionDeleteGranularity::Partition,
                64 * 1024 * 1024,
                &WriterProperties::default(),
                &encode_budget,
            )
            .await
            .expect("encode");
            setup_cleanup.get_mut().expect("lock").cleanup.disarm();
            let del_df = written.remove(0);
            single_del_size = single_del_size.max(del_df.file_size_in_bytes as usize);
            del_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                del_df,
            ));
        }

        let data_avro = data_writer.to_avro_bytes_v2().expect("data avro");
        let mut data_manifest = data_writer
            .into_manifest_file(
                "memory://bucket/inc-table/metadata/data-m.avro".into(),
                1,
                10,
            )
            .expect("data manifest");
        data_manifest.manifest_length = data_avro.len() as i64;
        store
            .prefixed
            .put(&ObjectPath::from("metadata/data-m.avro"), data_avro.into())
            .await
            .expect("put data manifest");

        let del_avro = del_writer.to_avro_bytes_v2().expect("del avro");
        let mut del_manifest = del_writer
            .into_manifest_file(
                "memory://bucket/inc-table/metadata/del-m.avro".into(),
                1,
                10,
            )
            .expect("del manifest");
        del_manifest.manifest_length = del_avro.len() as i64;
        let manifest_size = del_avro.len();
        store
            .prefixed
            .put(&ObjectPath::from("metadata/del-m.avro"), del_avro.into())
            .await
            .expect("put del manifest");

        let mut list = ManifestListWriter::new();
        list.append(data_manifest);
        list.append(del_manifest);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: None,
            })
            .expect("list bytes");
        let list_size = list_bytes.len();
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/snap-10.avro"),
                list_bytes.into(),
            )
            .await
            .expect("put list");

        let snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("memory://bucket/inc-table/metadata/snap-10.avro")
            .with_summary(Summary::new(Operation::Append))
            .build()
            .expect("snapshot");
        let table_meta = TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: "memory://bucket/inc-table".to_string(),
            last_sequence_number: 1,
            last_updated_ms: 1,
            last_column_id: 2,
            schemas: vec![(*schema).clone()],
            current_schema_id: 0,
            partition_specs: vec![spec],
            default_spec_id: 0,
            last_partition_id: 1000,
            properties: HashMap::new(),
            current_snapshot_id: Some(10),
            snapshots: vec![snapshot],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        };

        // Working output budget is enough for any single file or manifest, but SMALLER than the
        // 3 combined rewritten Parquet delete files (3 * single_del_size).
        let working_limit = single_del_size.max(manifest_size).max(list_size) * 2;
        assert!(working_limit < single_del_size * 3 || single_del_size < manifest_size);

        let inv = make_invocation(Some(vec![
            ("rewrite-all", "true"),
            ("max-concurrent-file-group-rewrites", "1"),
        ]));
        let op = RewritePositionDeleteFiles::from_invocation(&inv, None).expect("op");
        let out_schema = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("desc")
            .schema();
        let ctx = TaskContext::default();
        let tracker = CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);
        let mut prepared = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema,
                ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                Arc::clone(&tracker),
                working_limit,
            )
            .await
            .expect("incremental staging must allow total output > working_limit");
        assert!(prepared.operation.changed);
        // Dropping without disarming must clean up all incrementally staged files and release
        // the cleanup registry reservation.
        prepared.cleanup.cleanup().await;
        drop(prepared);
        assert_eq!(tracker.state.lock().expect("lock").1, 0);
    }

    #[tokio::test]
    async fn error_after_partial_upload_cleans_up_staged_files_and_preserves_originals() {
        use object_store::ObjectStore;

        let table_url = Url::parse("memory://bucket/err-clean-table/").expect("url");
        let data_url = DataLocation::from(
            Url::parse("memory://bucket/err-clean-table/data/").expect("data url"),
        );
        let raw_store = Arc::new(InMemory::new());
        let store = StoreContext::new(raw_store.clone(), &table_url).expect("store");

        let schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "p",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                ])
                .build()
                .expect("schema"),
        );
        let spec = PartitionSpec::builder()
            .with_spec_id(0)
            .add_field(2, "p", Transform::Identity)
            .build();
        let p1 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1)))];
        let p2 = vec![Some(Literal::Primitive(PrimitiveLiteral::Int(2)))];

        let encode_tracker = CoordinatorMemoryTracker::new(
            &(Arc::new(GreedyMemoryPool::new(10 * 1024 * 1024)) as Arc<dyn MemoryPool>),
            10 * 1024 * 1024,
        );
        let encode_budget = SharedStagedBudget::new(MAX_OUTPUT_BYTES, Arc::clone(&encode_tracker));
        let mut tracked = TrackedPositionMap::new(Arc::clone(&encode_tracker));
        tracked
            .union_bitmap(
                "memory://bucket/err-clean-table/data/data-p1.parquet",
                RoaringTreemap::from_iter(0..50),
            )
            .expect("union");
        let mut setup_cleanup = Mutex::new(TrackedCleanup::new(
            store.clone(),
            Arc::clone(&encode_tracker),
        ));
        let (mut written, _out_guard) = encode_v2_position_delete_files(
            &store,
            &setup_cleanup,
            &data_url,
            "",
            0,
            &p1,
            tracked,
            PositionDeleteGranularity::Partition,
            64 * 1024 * 1024,
            &WriterProperties::default(),
            &encode_budget,
        )
        .await
        .expect("encode p1 del");
        setup_cleanup.get_mut().expect("lock").cleanup.disarm();
        let del_df_p1 = written.remove(0);

        let mut data_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Data,
            ),
        );
        for (part, p_lit) in [(1, p1.clone()), (2, p2.clone())] {
            data_writer.add_entry(ManifestEntry::new(
                ManifestStatus::Added,
                Some(10),
                Some(1),
                Some(1),
                DataFile {
                    content: DataContentType::Data,
                    file_path: format!("memory://bucket/err-clean-table/data/data-p{part}.parquet"),
                    file_format: DataFileFormat::Parquet,
                    partition: p_lit,
                    record_count: 500,
                    file_size_in_bytes: 1024,
                    column_sizes: Default::default(),
                    value_counts: Default::default(),
                    null_value_counts: Default::default(),
                    nan_value_counts: Default::default(),
                    lower_bounds: Default::default(),
                    upper_bounds: Default::default(),
                    block_size_in_bytes: None,
                    key_metadata: None,
                    split_offsets: vec![],
                    equality_ids: vec![],
                    sort_order_id: None,
                    first_row_id: None,
                    partition_spec_id: 0,
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            ));
        }
        let data_avro = data_writer.to_avro_bytes_v2().expect("data avro");
        let mut data_manifest = data_writer
            .into_manifest_file(
                "memory://bucket/err-clean-table/metadata/data-m.avro".into(),
                1,
                10,
            )
            .expect("data manifest");
        data_manifest.manifest_length = data_avro.len() as i64;
        store
            .prefixed
            .put(&ObjectPath::from("metadata/data-m.avro"), data_avro.into())
            .await
            .expect("put data manifest");

        // Partition 1 has a valid delete file; Partition 2 references a missing delete file with
        // larger declared size so `bytes-asc` processes Partition 1 first (uploading its staged
        // Parquet delete file) and then fails on Partition 2!
        let mut missing_del_df_p2 = del_df_p1.clone();
        missing_del_df_p2.file_path =
            "memory://bucket/err-clean-table/data/missing-p2-del.parquet".into();
        missing_del_df_p2.partition = p2;
        missing_del_df_p2.file_size_in_bytes = del_df_p1.file_size_in_bytes + 10_000;

        let mut del_writer = ManifestWriter::new(
            Some(10),
            None,
            ManifestMetadata::new(
                Arc::clone(&schema),
                0,
                spec.clone(),
                FormatVersion::V2,
                ManifestContentType::Deletes,
            ),
        );
        del_writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            del_df_p1,
        ));
        del_writer.add_entry(ManifestEntry::new(
            ManifestStatus::Added,
            Some(10),
            Some(1),
            Some(1),
            missing_del_df_p2,
        ));
        let del_avro = del_writer.to_avro_bytes_v2().expect("del avro");
        let mut del_manifest = del_writer
            .into_manifest_file(
                "memory://bucket/err-clean-table/metadata/del-m.avro".into(),
                1,
                10,
            )
            .expect("del manifest");
        del_manifest.manifest_length = del_avro.len() as i64;
        store
            .prefixed
            .put(&ObjectPath::from("metadata/del-m.avro"), del_avro.into())
            .await
            .expect("put del manifest");

        let mut list = ManifestListWriter::new();
        list.append(data_manifest);
        list.append(del_manifest);
        let list_bytes = list
            .to_bytes_with_context(ManifestListWriteContext {
                version: FormatVersion::V2,
                snapshot_id: 10,
                parent_snapshot_id: None,
                sequence_number: 1,
                first_row_id: None,
            })
            .expect("list bytes");
        store
            .prefixed
            .put(
                &ObjectPath::from("metadata/snap-10.avro"),
                list_bytes.into(),
            )
            .await
            .expect("put list");

        let snapshot = SnapshotBuilder::new()
            .with_snapshot_id(10)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("memory://bucket/err-clean-table/metadata/snap-10.avro")
            .with_summary(Summary::new(Operation::Append))
            .build()
            .expect("snapshot");
        let table_meta = TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: Some(uuid::Uuid::new_v4()),
            location: "memory://bucket/err-clean-table".to_string(),
            last_sequence_number: 1,
            last_updated_ms: 1,
            last_column_id: 2,
            schemas: vec![(*schema).clone()],
            current_schema_id: 0,
            partition_specs: vec![spec],
            default_spec_id: 0,
            last_partition_id: 1000,
            properties: HashMap::new(),
            current_snapshot_id: Some(10),
            snapshots: vec![snapshot],
            snapshot_log: vec![],
            metadata_log: vec![],
            sort_orders: vec![],
            default_sort_order_id: Some(0),
            refs: HashMap::new(),
            statistics: vec![],
            partition_statistics: vec![],
            encryption_keys: vec![],
            next_row_id: None,
        };

        let mut before_paths: Vec<ObjectPath> = raw_store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list before")
            .into_iter()
            .map(|meta| meta.location)
            .collect();
        before_paths.sort();

        let inv = make_invocation(Some(vec![
            ("rewrite-all", "true"),
            ("max-concurrent-file-group-rewrites", "1"),
            ("rewrite-job-order", "bytes-asc"),
        ]));
        let op = RewritePositionDeleteFiles::from_invocation(&inv, None).expect("op");
        let out_schema = IcebergProcedureType::RewritePositionDeleteFiles
            .descriptor()
            .expect("desc")
            .schema();
        let ctx = TaskContext::default();
        let tracker = CoordinatorMemoryTracker::new(ctx.memory_pool(), MAX_MATERIALIZED_BYTES);
        let err = op
            .prepare_with_limits(
                &ctx,
                &store,
                &table_url,
                &table_meta,
                out_schema,
                ManifestReadBudget::new(MAX_INPUT_BYTES, MAX_ENTRIES),
                Arc::clone(&tracker),
                MAX_OUTPUT_BYTES,
            )
            .await
            .err()
            .expect("missing p2 delete file must fail after p1 upload");
        assert!(
            err.to_string().contains("not found") || err.to_string().contains("NotFound"),
            "unexpected error: {err}"
        );
        assert_eq!(tracker.state.lock().expect("lock").1, 0);

        let mut after_paths: Vec<ObjectPath> = raw_store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .expect("list after")
            .into_iter()
            .map(|meta| meta.location)
            .collect();
        after_paths.sort();
        assert_eq!(
            after_paths, before_paths,
            "staged files uploaded before the error must be removed and original table objects preserved"
        );
    }

    #[test]
    fn partial_progress_noop_batch_does_not_mask_prior_batch_failure() {
        let mut summary = PartialProgressSummary::default();
        summary.record_failure(DataFusionError::Execution("batch 1 corrupted".into()));
        // A subsequent 0-file no-op batch must not count as a succeeded batch.
        summary.record_success(0, 0, 0, 0).expect("record noop");
        let err = summary
            .finish()
            .expect_err("noop batch must not mask prior failure");
        assert!(
            err.to_string().contains("batch 1 corrupted"),
            "unexpected error: {err}"
        );

        let mut summary_with_real_success = PartialProgressSummary::default();
        summary_with_real_success
            .record_failure(DataFusionError::Execution("batch 1 corrupted".into()));
        summary_with_real_success
            .record_success(2, 1, 200, 100)
            .expect("record real batch");
        assert_eq!(
            summary_with_real_success
                .finish()
                .expect("real batch should allow partial progress"),
            (2, 1, 200, 100)
        );
    }
}
