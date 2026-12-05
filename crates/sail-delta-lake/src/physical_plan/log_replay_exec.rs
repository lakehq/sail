// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray};
use datafusion::arrow::compute::{SortOptions, cast, concat};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, OrderingRequirements, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result, internal_err};
use datafusion_physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use futures::{TryStreamExt, stream};
use url::Url;

use crate::checkpoint::coalesce_stats_json_from_stats_parsed;
use crate::physical_plan::{
    COL_LOG_IS_REMOVE, COL_LOG_STATS_PARSED, COL_LOG_VERSION, COL_REPLAY_PATH,
};

const COL_STATS_JSON: &str = "stats_json";
const OUTPUT_BATCH_ROWS: usize = 8192;

fn is_internal_replay_column(name: &str) -> bool {
    matches!(
        name,
        COL_REPLAY_PATH | COL_LOG_IS_REMOVE | COL_LOG_VERSION | COL_LOG_STATS_PARSED
    )
}

struct ReplayPayloadLayout {
    payload_col_indices: Vec<usize>,
    stats_json_fallback_idx: Option<usize>,
}

impl ReplayPayloadLayout {
    fn from_schemas(input_schema: &Schema, output_schema: &Schema) -> Self {
        let mut payload_col_indices = Vec::with_capacity(input_schema.fields().len());
        for (i, f) in input_schema.fields().iter().enumerate() {
            if is_internal_replay_column(f.name()) {
                continue;
            }
            payload_col_indices.push(i);
        }
        let stats_json_fallback_idx = match (
            output_schema.index_of(COL_STATS_JSON),
            input_schema.index_of(COL_LOG_STATS_PARSED),
        ) {
            (Ok(stats_json_idx), Ok(stats_parsed_idx)) => {
                payload_col_indices.push(stats_parsed_idx);
                Some(stats_json_idx)
            }
            _ => None,
        };
        Self {
            payload_col_indices,
            stats_json_fallback_idx,
        }
    }
}

fn take_replay_output_batch(
    output_schema: &SchemaRef,
    out_col_slices: &mut [Vec<ArrayRef>],
    out_rows: &mut usize,
    stats_json_fallback_idx: Option<usize>,
) -> Result<RecordBatch> {
    if *out_rows == 0 {
        return internal_err!("DeltaLogReplayExec produced an empty output batch");
    }
    let (output_slices, stats_parsed_slices) = if stats_json_fallback_idx.is_some() {
        let (last, rest) = out_col_slices.split_last_mut().ok_or_else(|| {
            DataFusionError::Internal(
                "DeltaLogReplayExec missing internal stats_parsed column".to_string(),
            )
        })?;
        (rest, Some(last))
    } else {
        (out_col_slices, None)
    };
    let mut cols = Vec::with_capacity(output_slices.len());
    for slices in output_slices.iter_mut() {
        if slices.is_empty() {
            return internal_err!(
                "DeltaLogReplayExec produced an incomplete output batch (missing column slices)"
            );
        }
        let parts: Vec<&dyn Array> = slices.iter().map(|a| a.as_ref()).collect();
        let col = concat(&parts).map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        slices.clear();
        cols.push(col);
    }
    *out_rows = 0;

    if let (Some(stats_json_idx), Some(stats_parsed_slices)) =
        (stats_json_fallback_idx, stats_parsed_slices)
    {
        if stats_parsed_slices.is_empty() {
            return internal_err!(
                "DeltaLogReplayExec produced an incomplete output batch (missing column slices)"
            );
        }
        let needs_fallback = cols
            .get(stats_json_idx)
            .is_some_and(|stats_json| stats_json.null_count() > 0);
        if needs_fallback {
            let parts: Vec<&dyn Array> = stats_parsed_slices.iter().map(|a| a.as_ref()).collect();
            let stats_parsed =
                concat(&parts).map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            if let Some(stats_json) = cols.get_mut(stats_json_idx) {
                *stats_json = coalesce_stats_json_from_stats_parsed(stats_json, &stats_parsed)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            }
        }
        stats_parsed_slices.clear();
    }

    RecordBatch::try_new(Arc::clone(output_schema), cols)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaLogReplayMode {
    Sort,
    Hash,
    HashCommits,
}

#[derive(Debug, Clone)]
enum ReplayMode {
    /// Sort-based replay (spill-friendly). Requires local ordering on
    /// (replay_path ASC, log_version DESC, is_remove ASC).
    Sort { input: Arc<dyn ExecutionPlan> },
    /// Hash-based replay to avoid checkpoint-side SortExec pipeline breakers:
    /// build a small map from commits, stream checkpoint rows, then emit commit-only adds.
    Hash {
        checkpoint: Arc<dyn ExecutionPlan>,
        commits: Arc<dyn ExecutionPlan>,
    },
    /// Hash-based replay for commit-only logs.
    HashCommits { commits: Arc<dyn ExecutionPlan> },
}

/// A physical node that filters Delta log rows into the active set (tombstone replay).
/// Sort and commit-only hash replay use one input; checkpoint-aware hash replay uses separate
/// checkpoint and commit inputs.
///
/// Input:
/// - `__sail_delta_replay_path` (Utf8): derived logical-file action key
/// - `__sail_delta_is_remove` (Boolean): derived marker for `remove(path)`
/// - `__sail_delta_log_version` (Int64): derived log version from `_delta_log` filename prefix
/// - payload columns: any additional columns carried through for the winning `add` row
///
/// Notes:
/// - We replay actions in **newest-first** order (by `__sail_delta_log_version`) within each
///   `__sail_delta_replay_path`. The first action we observe for a path decides the final state
///   (newer actions override older ones).
/// - This exec is designed to be **spill-friendly** by requiring the input to be hash-partitioned
///   and sorted by `__sail_delta_replay_path`, enabling streaming replay without materializing the
///   full active set in memory.
///
/// TODO(aqe-after-log-replay): Emit replay output cardinality/bytes as first-class runtime
/// feedback and allow adaptive re-planning (e.g., add shuffle, switch HashJoin to BroadcastJoin).
#[derive(Debug, Clone)]
pub struct DeltaLogReplayExec {
    mode: ReplayMode,
    table_url: Url,
    version: i64,
    // purely for observability (EXPLAIN); populated by the planner when available
    checkpoint_files: Vec<String>,
    commit_files: Vec<String>,
    cache: Arc<PlanProperties>,
}

impl DeltaLogReplayExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        version: i64,
        checkpoint_files: Vec<String>,
        commit_files: Vec<String>,
    ) -> Self {
        let schema = Self::output_schema(&input.schema());
        let output_partitions = input.output_partitioning().partition_count().max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(output_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            mode: ReplayMode::Sort { input },
            table_url,
            version,
            checkpoint_files,
            commit_files,
            cache,
        }
    }

    pub fn try_new_hash(
        checkpoint: Arc<dyn ExecutionPlan>,
        commits: Arc<dyn ExecutionPlan>,
        table_url: Url,
        version: i64,
        checkpoint_files: Vec<String>,
        commit_files: Vec<String>,
    ) -> Result<Self> {
        if checkpoint.schema() != commits.schema() {
            return Err(DataFusionError::Plan(
                "DeltaLogReplayExec hash inputs must have the same schema".to_string(),
            ));
        }
        let checkpoint_partitions = checkpoint.output_partitioning().partition_count();
        let commit_partitions = commits.output_partitioning().partition_count();
        if checkpoint_partitions != commit_partitions {
            return Err(DataFusionError::Plan(format!(
                "DeltaLogReplayExec hash inputs must have the same partition count: checkpoint={checkpoint_partitions}, commits={commit_partitions}"
            )));
        }
        let schema = Self::output_schema(&checkpoint.schema());
        let output_partitions = checkpoint_partitions.max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(output_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            mode: ReplayMode::Hash {
                checkpoint,
                commits,
            },
            table_url,
            version,
            checkpoint_files,
            commit_files,
            cache,
        })
    }

    pub fn new_hash_commits(
        commits: Arc<dyn ExecutionPlan>,
        table_url: Url,
        version: i64,
        checkpoint_files: Vec<String>,
        commit_files: Vec<String>,
    ) -> Self {
        let schema = Self::output_schema(&commits.schema());
        let output_partitions = commits.output_partitioning().partition_count().max(1);
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(output_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            mode: ReplayMode::HashCommits { commits },
            table_url,
            version,
            checkpoint_files,
            commit_files,
            cache,
        }
    }

    pub fn mode(&self) -> DeltaLogReplayMode {
        match self.mode {
            ReplayMode::Sort { .. } => DeltaLogReplayMode::Sort,
            ReplayMode::Hash { .. } => DeltaLogReplayMode::Hash,
            ReplayMode::HashCommits { .. } => DeltaLogReplayMode::HashCommits,
        }
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn version(&self) -> i64 {
        self.version
    }

    pub fn checkpoint_files(&self) -> &[String] {
        &self.checkpoint_files
    }

    pub fn commit_files(&self) -> &[String] {
        &self.commit_files
    }

    fn output_schema(input_schema: &SchemaRef) -> SchemaRef {
        let mut fields = Vec::with_capacity(input_schema.fields().len());
        for f in input_schema.fields() {
            if is_internal_replay_column(f.name()) {
                continue;
            }
            fields.push(f.as_ref().clone());
        }
        Arc::new(Schema::new(fields))
    }
}

fn required_replay_columns(
    batch: &RecordBatch,
) -> Result<(Arc<StringArray>, Arc<BooleanArray>, Arc<Int64Array>)> {
    let replay_path = batch.column_by_name(COL_REPLAY_PATH).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DeltaLogReplayExec input must have Utf8 column '{COL_REPLAY_PATH}'"
        ))
    })?;
    let replay_path = cast(replay_path.as_ref(), &DataType::Utf8)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    let replay_path = replay_path
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DeltaLogReplayExec '{COL_REPLAY_PATH}' must be Utf8"
            ))
        })?;

    let is_remove = batch.column_by_name(COL_LOG_IS_REMOVE).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DeltaLogReplayExec input must have Boolean column '{COL_LOG_IS_REMOVE}'"
        ))
    })?;
    let is_remove = cast(is_remove.as_ref(), &DataType::Boolean)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    let is_remove = is_remove
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DeltaLogReplayExec '{COL_LOG_IS_REMOVE}' must be Boolean"
            ))
        })?;

    let log_version = batch.column_by_name(COL_LOG_VERSION).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DeltaLogReplayExec input must have Int64 column '{COL_LOG_VERSION}'"
        ))
    })?;
    let log_version = cast(log_version.as_ref(), &DataType::Int64)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    let log_version = log_version
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DeltaLogReplayExec '{COL_LOG_VERSION}' must be Int64"
            ))
        })?;

    Ok((
        Arc::new(replay_path.clone()),
        Arc::new(is_remove.clone()),
        Arc::new(log_version.clone()),
    ))
}

struct ReplayState {
    input: SendableRecordBatchStream,
    output_schema: SchemaRef,
    payload_col_indices: Vec<usize>,
    stats_json_fallback_idx: Option<usize>,

    // current group state (per replay_path)
    current_path: Option<String>,
    current_removed: bool,
    current_row: Option<Vec<ArrayRef>>,

    // output builders for the next RecordBatch
    out_col_slices: Vec<Vec<ArrayRef>>,
    out_rows: usize,
    finished: bool,
}

impl ReplayState {
    fn new(input: SendableRecordBatchStream, output_schema: SchemaRef) -> Self {
        let input_schema = input.schema();
        let layout =
            ReplayPayloadLayout::from_schemas(input_schema.as_ref(), output_schema.as_ref());
        let num_payload_cols = layout.payload_col_indices.len();
        Self {
            input,
            out_col_slices: vec![Vec::new(); num_payload_cols],
            output_schema,
            out_rows: 0,
            payload_col_indices: layout.payload_col_indices,
            stats_json_fallback_idx: layout.stats_json_fallback_idx,
            current_path: None,
            current_removed: false,
            current_row: None,
            finished: false,
        }
    }

    fn flush_current_group(&mut self) {
        if let Some(row) = self.current_row.take() {
            for (i, col) in row.into_iter().enumerate() {
                // Safety: current_row is created with exactly `out_col_slices.len()` columns.
                if let Some(dst) = self.out_col_slices.get_mut(i) {
                    dst.push(col);
                }
            }
            self.out_rows += 1;
        }
        self.current_removed = false;
    }

    fn take_output_batch(&mut self) -> Result<RecordBatch> {
        take_replay_output_batch(
            &self.output_schema,
            &mut self.out_col_slices,
            &mut self.out_rows,
            self.stats_json_fallback_idx,
        )
    }

    fn process_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        // The planner is expected to materialize `COL_REPLAY_PATH`, `COL_LOG_IS_REMOVE`, and
        // `COL_LOG_VERSION` (via a projection) for distribution/sorting and tombstone logic.
        let (replay_path, is_remove, _log_version) = required_replay_columns(batch)?;

        for row in 0..batch.num_rows() {
            if replay_path.is_null(row) {
                continue;
            }
            let key = replay_path.value(row).to_string();
            match &self.current_path {
                None => {
                    self.current_path = Some(key);
                }
                Some(cur) if cur != &key => {
                    self.flush_current_group();
                    self.current_path = Some(key);
                }
                _ => {}
            }

            // Apply tombstone first (remove).
            //
            // Input is expected to be sorted by (replay_path ASC, log_version DESC), so the first
            // decision we make for a given path must be final (older actions cannot override it).
            if self.current_removed || self.current_row.is_some() {
                continue;
            }

            if !is_remove.is_null(row) && is_remove.value(row) {
                self.current_removed = true;
                continue;
            }

            // Capture the first non-remove row's payload (newest add wins).
            let mut out = Vec::with_capacity(self.payload_col_indices.len());
            for idx in &self.payload_col_indices {
                out.push(batch.column(*idx).slice(row, 1));
            }
            self.current_row = Some(out);
        }

        Ok(())
    }
}

#[derive(Debug)]
struct RetainedPayloadBatch {
    batch: RecordBatch,
    _reservation: MemoryReservation,
}

#[derive(Debug)]
struct PayloadRow {
    batch: Arc<RetainedPayloadBatch>,
    row: usize,
}

impl PayloadRow {
    fn into_column_slices(self) -> Vec<ArrayRef> {
        self.batch
            .batch
            .columns()
            .iter()
            .map(|column| column.slice(self.row, 1))
            .collect()
    }
}

#[derive(Debug)]
struct ReplayEntry {
    log_version: i64,
    is_remove: bool,
    payload: Option<PayloadRow>,
}

enum HashReplayStage {
    Build,
    Probe,
    Emit,
    Done,
}

struct HashReplayState {
    commits: SendableRecordBatchStream,
    checkpoint: SendableRecordBatchStream,
    output_schema: SchemaRef,
    payload_col_indices: Vec<usize>,
    stats_json_fallback_idx: Option<usize>,

    map: HashMap<String, ReplayEntry>,
    reservation: MemoryReservation,

    // output builders for the next RecordBatch
    out_col_slices: Vec<Vec<ArrayRef>>,
    out_rows: usize,

    stage: HashReplayStage,
    emit_entries: Option<std::collections::hash_map::IntoValues<String, ReplayEntry>>,
}

impl HashReplayState {
    fn new(
        commits: SendableRecordBatchStream,
        checkpoint: SendableRecordBatchStream,
        output_schema: SchemaRef,
        reservation: MemoryReservation,
    ) -> Self {
        let input_schema = checkpoint.schema();
        let layout =
            ReplayPayloadLayout::from_schemas(input_schema.as_ref(), output_schema.as_ref());
        let num_payload_cols = layout.payload_col_indices.len();
        Self {
            commits,
            checkpoint,
            out_col_slices: vec![Vec::new(); num_payload_cols],
            output_schema,
            payload_col_indices: layout.payload_col_indices,
            stats_json_fallback_idx: layout.stats_json_fallback_idx,
            map: HashMap::new(),
            reservation,
            out_rows: 0,
            stage: HashReplayStage::Build,
            emit_entries: None,
        }
    }

    fn take_output_batch(&mut self) -> Result<RecordBatch> {
        take_replay_output_batch(
            &self.output_schema,
            &mut self.out_col_slices,
            &mut self.out_rows,
            self.stats_json_fallback_idx,
        )
    }

    fn push_payload_row(&mut self, row: Vec<ArrayRef>) {
        for (i, col) in row.into_iter().enumerate() {
            // Safety: `row` is constructed with exactly `out_col_slices.len()` columns.
            if let Some(dst) = self.out_col_slices.get_mut(i) {
                dst.push(col);
            }
        }
        self.out_rows += 1;
    }

    fn retain_payload_batch(&self, batch: &RecordBatch) -> Result<Arc<RetainedPayloadBatch>> {
        let payload_batch = batch.project(&self.payload_col_indices)?;
        let retained_bytes = payload_batch.get_array_memory_size();
        self.reservation.try_grow(retained_bytes)?;
        Ok(Arc::new(RetainedPayloadBatch {
            batch: payload_batch,
            _reservation: self.reservation.split(retained_bytes),
        }))
    }

    fn process_commits_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        let (replay_path, is_remove, log_version) = required_replay_columns(batch)?;
        let mut retained_payload_batch = None;
        for row in 0..batch.num_rows() {
            if replay_path.is_null(row) {
                continue;
            }
            let key = replay_path.value(row).to_string();
            let removed = !is_remove.is_null(row) && is_remove.value(row);
            let version = if log_version.is_null(row) {
                i64::MIN
            } else {
                log_version.value(row)
            };

            let is_new_entry = !self.map.contains_key(&key);
            let should_replace = match self.map.get(&key) {
                None => true,
                Some(existing) => {
                    // Compare-and-swap winner rule:
                    // - Higher version wins
                    // - At equal version, Add beats Remove (DV update pattern)
                    version > existing.log_version
                        || (version == existing.log_version && existing.is_remove && !removed)
                }
            };
            if !should_replace {
                continue;
            }

            let payload = if removed {
                None
            } else {
                let payload_batch = match &retained_payload_batch {
                    Some(payload_batch) => Arc::clone(payload_batch),
                    None => {
                        let payload_batch = self.retain_payload_batch(batch)?;
                        retained_payload_batch = Some(Arc::clone(&payload_batch));
                        payload_batch
                    }
                };
                Some(PayloadRow {
                    batch: payload_batch,
                    row,
                })
            };

            if is_new_entry {
                let entry_bytes = std::mem::size_of::<(String, ReplayEntry)>() + key.capacity();
                self.reservation.try_grow(entry_bytes)?;
            }

            self.map.insert(
                key,
                ReplayEntry {
                    log_version: version,
                    is_remove: removed,
                    payload,
                },
            );
        }
        Ok(())
    }

    fn process_checkpoint_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        let (replay_path, is_remove, _log_version) = required_replay_columns(batch)?;
        for row in 0..batch.num_rows() {
            if replay_path.is_null(row) {
                continue;
            }
            if !is_remove.is_null(row) && is_remove.value(row) {
                // Checkpoints can include tombstones; they are not part of the active add set.
                continue;
            }

            let key = replay_path.value(row).to_string();
            if self.map.contains_key(&key) {
                continue;
            }

            let mut out = Vec::with_capacity(self.payload_col_indices.len());
            for idx in &self.payload_col_indices {
                out.push(batch.column(*idx).slice(row, 1));
            }
            self.push_payload_row(out);
        }

        Ok(())
    }

    fn begin_emit(&mut self) {
        if self.emit_entries.is_some() {
            return;
        }
        self.emit_entries = Some(std::mem::take(&mut self.map).into_values());
    }
}

fn hash_replay_stream(
    state: HashReplayState,
    output_schema: SchemaRef,
) -> SendableRecordBatchStream {
    let replay = stream::try_unfold(state, |mut state| async move {
        loop {
            if state.out_rows >= OUTPUT_BATCH_ROWS {
                let output = state.take_output_batch()?;
                return Ok(Some((output, state)));
            }

            match state.stage {
                HashReplayStage::Build => match state.commits.try_next().await? {
                    Some(batch) => state.process_commits_batch(&batch)?,
                    None => state.stage = HashReplayStage::Probe,
                },
                HashReplayStage::Probe => match state.checkpoint.try_next().await? {
                    Some(batch) => state.process_checkpoint_batch(&batch)?,
                    None => state.stage = HashReplayStage::Emit,
                },
                HashReplayStage::Emit => {
                    state.begin_emit();
                    let mut entries = match state.emit_entries.take() {
                        Some(entries) => entries,
                        None => {
                            state.stage = HashReplayStage::Done;
                            continue;
                        }
                    };
                    while state.out_rows < OUTPUT_BATCH_ROWS {
                        let Some(entry) = entries.next() else {
                            break;
                        };
                        if !entry.is_remove
                            && let Some(payload) = entry.payload
                        {
                            state.push_payload_row(payload.into_column_slices());
                        }
                    }
                    let exhausted = entries.len() == 0;
                    state.emit_entries = Some(entries);
                    if exhausted {
                        state.stage = HashReplayStage::Done;
                    }
                }
                HashReplayStage::Done => {
                    if state.out_rows > 0 {
                        let output = state.take_output_batch()?;
                        return Ok(Some((output, state)));
                    }
                    return Ok(None);
                }
            }
        }
    });
    Box::pin(RecordBatchStreamAdapter::new(output_schema, replay))
}

#[async_trait]
impl ExecutionPlan for DeltaLogReplayExec {
    fn name(&self) -> &'static str {
        "DeltaLogReplayExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        let dist_for = |plan: &Arc<dyn ExecutionPlan>| -> Distribution {
            let idx = match plan.schema().index_of(COL_REPLAY_PATH) {
                Ok(i) => i,
                Err(_) => return Distribution::SinglePartition,
            };
            let expr: Arc<dyn datafusion_physical_expr::PhysicalExpr> = Arc::new(
                datafusion_physical_expr::expressions::Column::new(COL_REPLAY_PATH, idx),
            );
            Distribution::KeyPartitioned(vec![expr])
        };

        match &self.mode {
            ReplayMode::Sort { input } => vec![dist_for(input)],
            ReplayMode::HashCommits { commits } => vec![dist_for(commits)],
            ReplayMode::Hash {
                checkpoint,
                commits,
            } => {
                vec![dist_for(checkpoint), dist_for(commits)]
            }
        }
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        match &self.mode {
            ReplayMode::Hash { .. } => vec![None, None],
            ReplayMode::HashCommits { .. } => vec![None],
            ReplayMode::Sort { input } => {
                // The streaming replay logic relies on all rows for the same `COL_REPLAY_PATH`
                // being adjacent within each partition, so we require a local ordering by:
                // (COL_REPLAY_PATH ASC, COL_LOG_VERSION DESC, COL_LOG_IS_REMOVE ASC).
                //
                // The extra `COL_LOG_IS_REMOVE` tie-break makes Add beat Remove for the same
                // path/version (DV update pattern: Remove(old dv) + Add(new dv) in one commit).
                let replay_idx = match input.schema().index_of(COL_REPLAY_PATH) {
                    Ok(i) => i,
                    Err(_) => return vec![None],
                };
                let version_idx = match input.schema().index_of(COL_LOG_VERSION) {
                    Ok(i) => i,
                    Err(_) => return vec![None],
                };
                let is_remove_idx = match input.schema().index_of(COL_LOG_IS_REMOVE) {
                    Ok(i) => i,
                    Err(_) => return vec![None],
                };

                let Some(ordering) = LexOrdering::new(vec![
                    PhysicalSortExpr {
                        expr: Arc::new(Column::new(COL_REPLAY_PATH, replay_idx)),
                        options: SortOptions {
                            descending: false,
                            nulls_first: false,
                        },
                    },
                    PhysicalSortExpr {
                        expr: Arc::new(Column::new(COL_LOG_VERSION, version_idx)),
                        options: SortOptions {
                            descending: true,
                            nulls_first: false,
                        },
                    },
                    PhysicalSortExpr {
                        expr: Arc::new(Column::new(COL_LOG_IS_REMOVE, is_remove_idx)),
                        options: SortOptions {
                            descending: false,
                            nulls_first: false,
                        },
                    },
                ]) else {
                    return vec![None];
                };

                vec![Some(OrderingRequirements::from(ordering))]
            }
        }
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        match &self.mode {
            ReplayMode::Sort { input } => vec![input],
            ReplayMode::HashCommits { commits } => vec![commits],
            ReplayMode::Hash {
                checkpoint,
                commits,
            } => vec![checkpoint, commits],
        }
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (&self.mode, children.len()) {
            (ReplayMode::Sort { .. }, 1) => Ok(Arc::new(Self::new(
                Arc::clone(&children[0]),
                self.table_url.clone(),
                self.version,
                self.checkpoint_files.clone(),
                self.commit_files.clone(),
            ))),
            (ReplayMode::Hash { .. }, 2) => Ok(Arc::new(Self::try_new_hash(
                Arc::clone(&children[0]),
                Arc::clone(&children[1]),
                self.table_url.clone(),
                self.version,
                self.checkpoint_files.clone(),
                self.commit_files.clone(),
            )?)),
            (ReplayMode::HashCommits { .. }, 1) => Ok(Arc::new(Self::new_hash_commits(
                Arc::clone(&children[0]),
                self.table_url.clone(),
                self.version,
                self.checkpoint_files.clone(),
                self.commit_files.clone(),
            ))),
            (ReplayMode::Sort { .. }, _) => {
                internal_err!("DeltaLogReplayExec (sort) expects exactly one child")
            }
            (ReplayMode::Hash { .. }, _) => {
                internal_err!("DeltaLogReplayExec (hash) expects exactly two children")
            }
            (ReplayMode::HashCommits { .. }, _) => {
                internal_err!("DeltaLogReplayExec (hash commits) expects exactly one child")
            }
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let output_schema = self.schema();

        match &self.mode {
            ReplayMode::Sort { input } => {
                let input_stream = input.execute(partition, context)?;
                let state = ReplayState::new(input_stream, Arc::clone(&output_schema));

                let s = stream::try_unfold(state, |mut st| async move {
                    loop {
                        if st.out_rows >= OUTPUT_BATCH_ROWS {
                            let out = st.take_output_batch()?;
                            return Ok(Some((out, st)));
                        }

                        if st.finished {
                            // Final flush.
                            st.flush_current_group();
                            if st.out_rows > 0 {
                                let out = st.take_output_batch()?;
                                return Ok(Some((out, st)));
                            }
                            return Ok(None);
                        }

                        match st.input.try_next().await? {
                            Some(batch) => {
                                st.process_batch(&batch)?;
                                continue;
                            }
                            None => {
                                st.finished = true;
                                continue;
                            }
                        }
                    }
                });

                Ok(Box::pin(RecordBatchStreamAdapter::new(output_schema, s)))
            }
            ReplayMode::Hash {
                checkpoint,
                commits,
            } => {
                let reservation =
                    MemoryConsumer::new(format!("DeltaLogReplayExec[partition={partition}]"))
                        .register(context.memory_pool());
                let commits_stream = commits.execute(partition, Arc::clone(&context))?;
                let checkpoint_stream = checkpoint.execute(partition, context)?;

                let state = HashReplayState::new(
                    commits_stream,
                    checkpoint_stream,
                    Arc::clone(&output_schema),
                    reservation,
                );
                Ok(hash_replay_stream(state, output_schema))
            }
            ReplayMode::HashCommits { commits } => {
                let reservation =
                    MemoryConsumer::new(format!("DeltaLogReplayExec[partition={partition}]"))
                        .register(context.memory_pool());
                let input_schema = commits.schema();
                let commits_stream = commits.execute(partition, context)?;
                let checkpoint_stream: SendableRecordBatchStream =
                    Box::pin(EmptyRecordBatchStream::new(input_schema));
                let state = HashReplayState::new(
                    commits_stream,
                    checkpoint_stream,
                    Arc::clone(&output_schema),
                    reservation,
                );
                Ok(hash_replay_stream(state, output_schema))
            }
        }
    }
}

impl DisplayAs for DeltaLogReplayExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "DeltaLogReplayExec(table_path={}, version={}, mode={})",
                    self.table_url,
                    self.version,
                    match self.mode() {
                        DeltaLogReplayMode::Sort => "sort",
                        DeltaLogReplayMode::Hash => "hash",
                        DeltaLogReplayMode::HashCommits => "hash-commits",
                    }
                )
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: delta")?;
                writeln!(f, "table_path={}", self.table_url)?;
                writeln!(f, "version={}", self.version)?;
                match &self.mode {
                    ReplayMode::Sort { .. } => writeln!(f, "mode=sort")?,
                    ReplayMode::Hash { .. } => writeln!(f, "mode=hash")?,
                    ReplayMode::HashCommits { .. } => writeln!(f, "mode=hash-commits")?,
                }
                if !self.checkpoint_files.is_empty() {
                    writeln!(f, "checkpoint_files=[{}]", self.checkpoint_files.join(", "))?;
                }
                if !self.commit_files.is_empty() {
                    writeln!(f, "commit_files=[{}]", self.commit_files.join(", "))?;
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int64Array, NullBufferBuilder, StructArray};
    use datafusion::arrow::datatypes::{Field, Fields};
    use futures::TryStreamExt;

    use super::*;
    use crate::spec::fields::{FIELD_NAME_MODIFICATION_TIME, FIELD_NAME_PATH, FIELD_NAME_SIZE};

    #[derive(Debug)]
    struct OneBatchExec {
        batch: RecordBatch,
        cache: Arc<PlanProperties>,
    }

    impl OneBatchExec {
        fn new(batch: RecordBatch) -> Self {
            let schema = batch.schema();
            let cache = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            ));
            Self { batch, cache }
        }
    }

    impl DisplayAs for OneBatchExec {
        fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            match t {
                DisplayFormatType::Default | DisplayFormatType::Verbose => {
                    write!(f, "OneBatchExec")
                }
                DisplayFormatType::TreeRender => write!(f, "OneBatchExec"),
            }
        }
    }

    #[async_trait]
    impl ExecutionPlan for OneBatchExec {
        fn name(&self) -> &'static str {
            "OneBatchExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.cache
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        #[expect(deprecated)]
        fn replace_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
            _options: datafusion::physical_plan::ReplaceChildrenOptions,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.with_new_children(children)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            if !children.is_empty() {
                return internal_err!("OneBatchExec does not support children");
            }
            Ok(self)
        }

        fn execute(
            &self,
            partition: usize,
            _context: Arc<TaskContext>,
        ) -> Result<SendableRecordBatchStream> {
            if partition != 0 {
                return internal_err!("OneBatchExec only supports a single partition");
            }
            let schema = self.schema();
            let batch = self.batch.clone();
            let s = stream::once(async move { Ok(batch) });
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, s)))
        }
    }

    fn struct_array_with_validity(
        fields: Fields,
        columns: Vec<ArrayRef>,
        validity: Vec<bool>,
    ) -> StructArray {
        let mut b = NullBufferBuilder::new_with_len(0);
        for v in validity {
            b.append(v);
        }
        let nulls = b.finish();
        StructArray::new(fields, columns, nulls)
    }

    #[tokio::test]
    async fn replay_add_and_remove_produces_active_set() -> Result<()> {
        // Newest-first within a path:
        // Row0: remove a (v1)
        // Row1: add a (v0)  -> should be ignored due to tombstone at v1
        // Row2: add b

        let add_fields: Fields = vec![
            Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true)),
            Arc::new(Field::new(FIELD_NAME_SIZE, DataType::Int64, true)),
            Arc::new(Field::new(
                FIELD_NAME_MODIFICATION_TIME,
                DataType::Int64,
                true,
            )),
        ]
        .into();

        let add_path = Arc::new(StringArray::from(vec![None, Some("a"), Some("b")])) as ArrayRef;
        let add_size = Arc::new(Int64Array::from(vec![None, Some(1), Some(2)])) as ArrayRef;
        let add_mod = Arc::new(Int64Array::from(vec![None, Some(10), Some(20)])) as ArrayRef;
        let add_struct = struct_array_with_validity(
            add_fields,
            vec![add_path, add_size, add_mod],
            vec![false, true, true],
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("add", add_struct.data_type().clone(), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));
        let replay_path =
            Arc::new(StringArray::from(vec![Some("a"), Some("a"), Some("b")])) as ArrayRef;
        let is_remove = Arc::new(BooleanArray::from(vec![true, false, false])) as ArrayRef;
        let log_version = Arc::new(Int64Array::from(vec![1, 0, 2])) as ArrayRef;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(add_struct) as ArrayRef,
                replay_path,
                is_remove,
                log_version,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let input: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(batch));
        let exec = Arc::new(DeltaLogReplayExec::new(
            input,
            #[expect(clippy::unwrap_used)]
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        ));

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        #[expect(clippy::unwrap_used)]
        let out = stream.try_next().await?.unwrap();
        #[expect(clippy::unwrap_used)]
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        #[expect(clippy::unwrap_used)]
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(path_col.value(0), "b");
        Ok(())
    }

    #[tokio::test]
    async fn replay_path_reuse_add_after_remove_is_active() -> Result<()> {
        // Newest-first within a path:
        // Row0: add a (v2)    -> should win
        // Row1: remove a (v1) -> must be ignored (older)

        let add_fields: Fields = vec![
            Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true)),
            Arc::new(Field::new(FIELD_NAME_SIZE, DataType::Int64, true)),
            Arc::new(Field::new(
                FIELD_NAME_MODIFICATION_TIME,
                DataType::Int64,
                true,
            )),
        ]
        .into();

        let add_path = Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef;
        let add_size = Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef;
        let add_mod = Arc::new(Int64Array::from(vec![Some(10), None])) as ArrayRef;
        let add_struct = struct_array_with_validity(
            add_fields,
            vec![add_path, add_size, add_mod],
            vec![true, false],
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("add", add_struct.data_type().clone(), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));
        let replay_path = Arc::new(StringArray::from(vec![Some("a"), Some("a")])) as ArrayRef;
        let is_remove = Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef;
        let log_version = Arc::new(Int64Array::from(vec![2, 1])) as ArrayRef;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(add_struct) as ArrayRef,
                replay_path,
                is_remove,
                log_version,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let input: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(batch));
        let exec = Arc::new(DeltaLogReplayExec::new(
            input,
            #[expect(clippy::unwrap_used)]
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        ));

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        #[expect(clippy::unwrap_used)]
        let out = stream.try_next().await?.unwrap();
        #[expect(clippy::unwrap_used)]
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        #[expect(clippy::unwrap_used)]
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(path_col.value(0), "a");
        Ok(())
    }

    #[tokio::test]
    async fn hash_replay_checkpoint_hit_is_dropped() -> Result<()> {
        // Checkpoint: add a, add b (v0)
        // Commits: remove a (v1) -> should hide checkpoint a

        let add_fields: Fields = vec![
            Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true)),
            Arc::new(Field::new(FIELD_NAME_SIZE, DataType::Int64, true)),
        ]
        .into();

        let cp_add_path = Arc::new(StringArray::from(vec![Some("a"), Some("b")])) as ArrayRef;
        let cp_add_size = Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef;
        let cp_add_struct = struct_array_with_validity(
            add_fields.clone(),
            vec![cp_add_path, cp_add_size],
            vec![true, true],
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("add", cp_add_struct.data_type().clone(), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(cp_add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false, false])) as ArrayRef,
                Arc::new(Int64Array::from(vec![0, 0])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let commit_add_struct = struct_array_with_validity(
            add_fields,
            vec![
                Arc::new(StringArray::from(vec![Option::<&str>::None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![None])) as ArrayRef,
            ],
            vec![false],
        );
        let commits_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(commit_add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            #[expect(clippy::unwrap_used)]
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        #[expect(clippy::unwrap_used)]
        let out = stream.try_next().await?.unwrap();
        #[expect(clippy::unwrap_used)]
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        #[expect(clippy::unwrap_used)]
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(path_col.value(0), "b");
        Ok(())
    }

    #[tokio::test]
    async fn hash_replay_checkpoint_miss_is_passed_through() -> Result<()> {
        // Checkpoint: add a
        // Commits: empty

        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let add_struct = struct_array_with_validity(
            add_fields,
            vec![Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef],
            vec![true],
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("add", add_struct.data_type().clone(), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
                Arc::new(Int64Array::from(vec![0])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let empty_commits_batch = RecordBatch::new_empty(schema);
        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(empty_commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            #[expect(clippy::unwrap_used)]
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        #[expect(clippy::unwrap_used)]
        let out = stream.try_next().await?.unwrap();
        #[expect(clippy::unwrap_used)]
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        #[expect(clippy::unwrap_used)]
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(out.num_rows(), 1);
        assert_eq!(path_col.value(0), "a");
        Ok(())
    }

    #[tokio::test]
    async fn hash_replay_emits_commit_only_adds_after_checkpoint() -> Result<()> {
        // Checkpoint: add a
        // Commits: add c (newer)

        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", DataType::Struct(add_fields.clone()), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let cp_add_struct = struct_array_with_validity(
            add_fields.clone(),
            vec![Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef],
            vec![true],
        );
        let checkpoint_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(cp_add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
                Arc::new(Int64Array::from(vec![0])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let commit_add_struct = struct_array_with_validity(
            add_fields,
            vec![Arc::new(StringArray::from(vec![Some("c")])) as ArrayRef],
            vec![true],
        );
        let commits_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(commit_add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("c")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            #[expect(clippy::unwrap_used)]
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        #[expect(clippy::unwrap_used)]
        let out = stream.try_next().await?.unwrap();
        assert_eq!(out.num_rows(), 2);

        #[expect(clippy::unwrap_used)]
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        #[expect(clippy::unwrap_used)]
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut got = vec![path_col.value(0).to_string(), path_col.value(1).to_string()];
        got.sort();
        assert_eq!(got, vec!["a".to_string(), "c".to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn hash_replay_tie_break_add_beats_remove_same_version() -> Result<()> {
        // Commits (same path/version), intentionally unordered:
        // - remove a (v1)
        // - add a (v1)
        // Add should still win even without commit-side ordering.

        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", DataType::Struct(add_fields.clone()), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_batch = RecordBatch::new_empty(schema.clone());

        let add_struct = struct_array_with_validity(
            add_fields.clone(),
            vec![Arc::new(StringArray::from(vec![None, Some("a")])) as ArrayRef],
            vec![false, true],
        );
        let commits_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            #[expect(clippy::unwrap_used)]
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        #[expect(clippy::unwrap_used)]
        let out = stream.try_next().await?.unwrap();
        assert_eq!(out.num_rows(), 1);
        #[expect(clippy::unwrap_used)]
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        #[expect(clippy::unwrap_used)]
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(path_col.value(0), "a");
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn hash_replay_unordered_same_version_remove_then_add_add_wins() -> Result<()> {
        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", DataType::Struct(add_fields.clone()), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_batch = RecordBatch::new_empty(schema.clone());
        let commits_add = struct_array_with_validity(
            add_fields,
            vec![Arc::new(StringArray::from(vec![None, Some("a")])) as ArrayRef],
            vec![false, true],
        );
        let commits_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(commits_add) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        let out = stream.try_next().await?.unwrap();
        assert_eq!(out.num_rows(), 1);
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(path_col.value(0), "a");
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn hash_replay_unordered_higher_version_overrides_lower() -> Result<()> {
        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", DataType::Struct(add_fields.clone()), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_batch = RecordBatch::new_empty(schema.clone());
        let commits_add = struct_array_with_validity(
            add_fields,
            vec![Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef],
            vec![true, false],
        );
        let commits_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(commits_add) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        assert!(stream.try_next().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn hash_replay_unordered_lower_version_cannot_override() -> Result<()> {
        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", DataType::Struct(add_fields.clone()), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_batch = RecordBatch::new_empty(schema.clone());
        let commits_add = struct_array_with_validity(
            add_fields,
            vec![Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef],
            vec![true, false],
        );
        let commits_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(commits_add) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), Some("a")])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false, true])) as ArrayRef,
                Arc::new(Int64Array::from(vec![2, 1])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let checkpoint_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(checkpoint_batch));
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits_batch));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, ctx)?;
        let out = stream.try_next().await?.unwrap();
        assert_eq!(out.num_rows(), 1);
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let path_col = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(path_col.value(0), "a");
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn hash_commits_replay_uses_newest_action_and_add_wins_ties() -> Result<()> {
        let add_fields: Fields = vec![
            Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true)),
            Arc::new(Field::new(FIELD_NAME_SIZE, DataType::Int64, true)),
        ]
        .into();
        let add_struct = struct_array_with_validity(
            add_fields,
            vec![
                Arc::new(StringArray::from(vec![
                    None,
                    Some("a"),
                    Some("b"),
                    None,
                    Some("c"),
                    Some("c"),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![
                    None,
                    Some(30),
                    Some(10),
                    None,
                    Some(10),
                    Some(20),
                ])) as ArrayRef,
            ],
            vec![false, true, true, false, true, true],
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", add_struct.data_type().clone(), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));
        let commits = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(add_struct) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    Some("b"),
                    Some("c"),
                    Some("c"),
                ])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![
                    true, false, false, true, false, false,
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![3, 3, 1, 2, 1, 2])) as ArrayRef,
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let commits_plan: Arc<dyn ExecutionPlan> = Arc::new(OneBatchExec::new(commits));
        let exec = Arc::new(DeltaLogReplayExec::new_hash_commits(
            commits_plan,
            Url::parse("file:///tmp/delta").unwrap(),
            3,
            vec![],
            vec![],
        ));

        assert_eq!(exec.mode(), DeltaLogReplayMode::HashCommits);
        assert_eq!(exec.children().len(), 1);
        assert_eq!(exec.required_input_ordering(), vec![None]);

        let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
        let out = stream.try_next().await?.unwrap();
        assert_eq!(out.num_rows(), 2);
        assert!(stream.try_next().await?.is_none());
        let add = out
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let paths = add
            .column_by_name(FIELD_NAME_PATH)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sizes = add
            .column_by_name(FIELD_NAME_SIZE)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut active = (0..out.num_rows())
            .map(|row| (paths.value(row).to_string(), sizes.value(row)))
            .collect::<Vec<_>>();
        active.sort();
        assert_eq!(active, vec![("a".to_string(), 30), ("c".to_string(), 20)]);
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn hash_replay_required_input_ordering_is_none_for_hash_mode() -> Result<()> {
        let add_fields: Fields =
            vec![Arc::new(Field::new(FIELD_NAME_PATH, DataType::Utf8, true))].into();
        let schema = Arc::new(Schema::new(vec![
            Field::new("add", DataType::Struct(add_fields), true),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let checkpoint_plan: Arc<dyn ExecutionPlan> =
            Arc::new(OneBatchExec::new(RecordBatch::new_empty(schema.clone())));
        let commits_plan: Arc<dyn ExecutionPlan> =
            Arc::new(OneBatchExec::new(RecordBatch::new_empty(schema)));

        let exec = Arc::new(DeltaLogReplayExec::try_new_hash(
            checkpoint_plan,
            commits_plan,
            Url::parse("file:///tmp/delta").unwrap(),
            0,
            vec![],
            vec![],
        )?);

        let ordering = exec.required_input_ordering();
        assert_eq!(ordering.len(), 2);
        assert!(ordering[0].is_none());
        assert!(ordering[1].is_none());
        Ok(())
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn replay_reconstructs_missing_stats_json_from_stats_parsed_in_sort_and_hash_modes()
    -> Result<()> {
        let stats_parsed_fields: Fields = vec![
            Arc::new(Field::new("numRecords", DataType::Int64, true)),
            Arc::new(Field::new("tightBounds", DataType::Boolean, true)),
        ]
        .into();
        let schema = Arc::new(Schema::new(vec![
            Field::new(FIELD_NAME_PATH, DataType::Utf8, true),
            Field::new(COL_STATS_JSON, DataType::Utf8, true),
            Field::new(
                COL_LOG_STATS_PARSED,
                DataType::Struct(stats_parsed_fields.clone()),
                true,
            ),
            Field::new(COL_REPLAY_PATH, DataType::Utf8, false),
            Field::new(COL_LOG_IS_REMOVE, DataType::Boolean, true),
            Field::new(COL_LOG_VERSION, DataType::Int64, false),
        ]));

        let make_stats_parsed = |rows: Vec<Option<(i64, bool)>>| -> ArrayRef {
            let num_records: ArrayRef = Arc::new(Int64Array::from(
                rows.iter().map(|r| r.map(|(n, _)| n)).collect::<Vec<_>>(),
            ));
            let tight_bounds: ArrayRef = Arc::new(BooleanArray::from(
                rows.iter().map(|r| r.map(|(_, t)| t)).collect::<Vec<_>>(),
            ));
            let nulls = datafusion::arrow::buffer::NullBuffer::from(
                rows.iter().map(Option::is_some).collect::<Vec<_>>(),
            );
            Arc::new(StructArray::new(
                stats_parsed_fields.clone(),
                vec![num_records, tight_bounds],
                Some(nulls),
            ))
        };

        // Checkpoint rows (version 2): stats_json is NULL, stats_parsed is populated.
        let checkpoint_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("a.parquet"),
                    Some("b.parquet"),
                ])),
                Arc::new(StringArray::from(vec![None::<&str>, None::<&str>])),
                make_stats_parsed(vec![Some((5, true)), Some((9, true))]),
                Arc::new(StringArray::from(vec!["a.parquet", "b.parquet"])),
                Arc::new(BooleanArray::from(vec![false, false])),
                Arc::new(Int64Array::from(vec![2, 2])),
            ],
        )?;

        // Commit rows (version 3): remove b.parquet, add c.parquet with stats_json only.
        let commit_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![None, Some("c.parquet")])),
                Arc::new(StringArray::from(vec![
                    None,
                    Some(r#"{"numRecords":3,"tightBounds":true}"#),
                ])),
                make_stats_parsed(vec![None, None]),
                Arc::new(StringArray::from(vec!["b.parquet", "c.parquet"])),
                Arc::new(BooleanArray::from(vec![true, false])),
                Arc::new(Int64Array::from(vec![3, 3])),
            ],
        )?;

        // Sort mode input: pre-sorted by (replay_path ASC, log_version DESC, is_remove ASC).
        let sort_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("a.parquet"),
                    None,
                    Some("b.parquet"),
                    Some("c.parquet"),
                ])),
                Arc::new(StringArray::from(vec![
                    None,
                    None,
                    None,
                    Some(r#"{"numRecords":3,"tightBounds":true}"#),
                ])),
                make_stats_parsed(vec![Some((5, true)), None, Some((9, true)), None]),
                Arc::new(StringArray::from(vec![
                    "a.parquet",
                    "b.parquet",
                    "b.parquet",
                    "c.parquet",
                ])),
                Arc::new(BooleanArray::from(vec![false, true, false, false])),
                Arc::new(Int64Array::from(vec![2, 3, 2, 3])),
            ],
        )?;

        let sort_exec: Arc<dyn ExecutionPlan> = Arc::new(DeltaLogReplayExec::new(
            Arc::new(OneBatchExec::new(sort_batch)),
            Url::parse("file:///tmp/delta").unwrap(),
            3,
            vec![],
            vec![],
        ));
        let hash_exec: Arc<dyn ExecutionPlan> = Arc::new(DeltaLogReplayExec::try_new_hash(
            Arc::new(OneBatchExec::new(checkpoint_batch)),
            Arc::new(OneBatchExec::new(commit_batch)),
            Url::parse("file:///tmp/delta").unwrap(),
            3,
            vec![],
            vec![],
        )?);

        for exec in [sort_exec, hash_exec] {
            assert!(exec.schema().field_with_name(COL_LOG_STATS_PARSED).is_err());
            assert!(exec.schema().field_with_name(COL_STATS_JSON).is_ok());

            let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
            let mut results: HashMap<String, serde_json::Value> = HashMap::new();
            while let Some(batch) = stream.try_next().await? {
                let paths = batch
                    .column_by_name(FIELD_NAME_PATH)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let stats = batch
                    .column_by_name(COL_STATS_JSON)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let parsed: serde_json::Value = serde_json::from_str(stats.value(row)).unwrap();
                    results.insert(paths.value(row).to_string(), parsed);
                }
            }
            assert_eq!(results.len(), 2);
            assert_eq!(results["a.parquet"]["numRecords"], 5);
            assert_eq!(results["a.parquet"]["tightBounds"], true);
            assert_eq!(results["c.parquet"]["numRecords"], 3);
            assert_eq!(results["c.parquet"]["tightBounds"], true);
        }
        Ok(())
    }
}
