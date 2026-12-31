// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, UInt32Array};
use datafusion::arrow::compute::{SortOptions, take_record_batch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::hash_utils::{RandomState, create_hashes};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{
    DataFusionError, JoinType, NullEquality, Result, Statistics, internal_err,
};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::spill_file::SpillFile;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{Distribution, LexOrdering, PhysicalExprRef, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, CardinalityEffect, EmissionType};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, SpillMetrics,
};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::spill::SpillManager;
use datafusion::physical_plan::stream::{EmptyRecordBatchStream, RecordBatchStreamAdapter};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::{StreamExt, TryStreamExt};
use log::debug;

/// Number of hash buckets per Grace Hash Join spill level.
const NUM_SPILL_BUCKETS: usize = 16;
/// Maximum recursive spill depth before falling back to external SortMergeJoinExec.
const MAX_SPILL_DEPTH: usize = 4;
/// Single-bucket fraction above which a partition is treated as single-key skewed and routed
/// directly to external SortMergeJoinExec instead of recursing further.
const SKEW_BUCKET_RATIO_THRESHOLD: f64 = 0.90;
/// Minimum build row count before single-key skew triggers SMJ fallback (prevents tiny buckets
/// from prematurely falling back to external sort).
const MIN_SKEW_FALLBACK_ROWS: usize = 256;
/// Estimated per-row hash table overhead added to `RecordBatch::get_array_memory_size()`
/// when tracking in-memory build reservation so spill triggers before `HashJoinExec` OOMs.
const HASH_ENTRY_OVERHEAD_BYTES: usize = 24;

/// Spillable wrapper around DataFusion's partitioned [`HashJoinExec`].
///
/// - **In-memory fast path**: When the build (left) input fits in the `MemoryPool`, delegates
///   directly to a single-partition native [`HashJoinExec`] with zero disk I/O and full support
///   for all [`JoinType`]s, [`JoinFilter`], projections, [`NullEquality`], `fetch`, and dynamic
///   filter pushdown.
/// - **Grace Hash Join spill path**: When `MemoryReservation::try_grow` (or fast-path build)
///   returns `ResourcesExhausted`, partitions both build and probe streams into `K = 16` buckets
///   on disk using a depth-orthogonal hash seed (never colliding with upstream shuffle hashes),
///   then replays each non-empty bucket independently — recursing up to `MAX_SPILL_DEPTH` or
///   falling back to external [`SortExec`] + [`SortMergeJoinExec`] on extreme single-key skew.
pub struct SpillableHashJoinExec {
    inner: Arc<HashJoinExec>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl Debug for SpillableHashJoinExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillableHashJoinExec")
            .field("inner", &self.inner)
            .finish()
    }
}

impl SpillableHashJoinExec {
    pub fn try_new(inner: Arc<HashJoinExec>) -> Result<Self> {
        if *inner.partition_mode() != PartitionMode::Partitioned {
            return internal_err!(
                "SpillableHashJoinExec only supports PartitionMode::Partitioned, got {:?}",
                inner.partition_mode()
            );
        }
        if inner.null_aware {
            return internal_err!(
                "SpillableHashJoinExec does not support null-aware NOT IN HashJoinExec"
            );
        }
        if inner.properties().boundedness.is_unbounded() {
            return internal_err!(
                "SpillableHashJoinExec does not support unbounded streaming inputs"
            );
        }
        // Strip any probe-side output ordering from `PlanProperties` while preserving all
        // equivalence classes (`left_key == right_key`), constants, and constraints so parent
        // distribution requirements remain satisfied under `SanityCheckPlan`.
        let inner_props = inner.properties();
        let mut eq_props = inner_props.eq_properties.clone();
        eq_props.clear_orderings();
        let properties = Arc::new(PlanProperties::new(
            eq_props,
            inner_props.output_partitioning().clone(),
            inner_props.emission_type,
            inner_props.boundedness,
        ));
        Ok(Self {
            inner,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn inner(&self) -> &Arc<HashJoinExec> {
        &self.inner
    }

    pub fn left(&self) -> &Arc<dyn ExecutionPlan> {
        self.inner.left()
    }

    pub fn right(&self) -> &Arc<dyn ExecutionPlan> {
        self.inner.right()
    }

    pub fn join_type(&self) -> &JoinType {
        self.inner.join_type()
    }

    fn wrap_hash_join(plan: Arc<dyn ExecutionPlan>, op: &str) -> Result<Arc<dyn ExecutionPlan>> {
        let hj =
            Arc::downcast::<HashJoinExec>(plan as Arc<dyn Any + Send + Sync>).map_err(|_| {
                DataFusionError::Internal(format!("HashJoinExec::{op} returned unexpected plan"))
            })?;
        Ok(Arc::new(Self::try_new(hj)?))
    }
}

impl DisplayAs for SpillableHashJoinExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "SpillableHashJoinExec: ")?;
                self.inner.fmt_as(t, f)
            }
            DisplayFormatType::TreeRender => {
                write!(f, "SpillableHashJoinExec ")?;
                self.inner.fmt_as(t, f)
            }
        }
    }
}

impl ExecutionPlan for SpillableHashJoinExec {
    fn name(&self) -> &str {
        "SpillableHashJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    #[expect(deprecated)]
    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.inner.required_input_distribution()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.inner.benefits_from_input_partitioning()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inner.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&PhysicalExprRef) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.inner.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        #[expect(deprecated)]
        let new_inner = Arc::clone(&self.inner).with_new_children(children)?;
        Self::wrap_hash_join(new_inner, "with_new_children")
    }

    fn dynamic_expressions_produced(&self) -> Vec<PhysicalExprRef> {
        self.inner.dynamic_expressions_produced()
    }

    fn fetch(&self) -> Option<usize> {
        self.inner.fetch()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let updated = self.inner.with_fetch(limit)?;
        Self::wrap_hash_join(updated, "with_fetch").ok()
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.inner.cardinality_effect()
    }

    #[expect(deprecated)]
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.inner.partition_statistics(partition)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let reset_inner = Arc::clone(&self.inner).reset_state()?;
        Self::wrap_hash_join(reset_inner, "reset_state")
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let partition_count = self.properties.output_partitioning().partition_count();
        // When there are multiple partitions, a shared `DynamicFilterPhysicalExpr` cannot be
        // attached to each per-partition 1-partition `HashJoinExec` (each partition would
        // overwrite the shared filter with only its own keys, dropping valid rows). Complete it
        // immediately so consumer scans unblock safely; single-partition joins still update it.
        #[expect(deprecated)]
        if partition_count > 1
            && let Some(df) = self.inner.dynamic_filter_expr()
        {
            df.mark_complete();
        }

        let left_stream = self.inner.left().execute(partition, Arc::clone(&context))?;
        let right_stream = self
            .inner
            .right()
            .execute(partition, Arc::clone(&context))?;
        let output_schema = self.schema();
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);
        let spill_metrics = SpillMetrics::new(&self.metrics, partition);
        let spill_count = MetricBuilder::new(&self.metrics).counter("spill_count", partition);
        let fallback_smj_buckets =
            MetricBuilder::new(&self.metrics).counter("fallback_smj_buckets", partition);
        let spill_compression = context.session_config().spill_compression();

        let left_spill_mgr = Arc::new(
            SpillManager::new(
                context.runtime_env(),
                spill_metrics.clone(),
                self.inner.left().schema(),
            )
            .with_compression_type(spill_compression),
        );
        let right_spill_mgr = Arc::new(
            SpillManager::new(
                context.runtime_env(),
                spill_metrics,
                self.inner.right().schema(),
            )
            .with_compression_type(spill_compression),
        );

        let state = SpillJoinState {
            inner: Arc::clone(&self.inner),
            partition,
            partition_count,
            context,
            left_spill_mgr,
            right_spill_mgr,
            baseline_metrics,
            spill_count,
            fallback_smj_buckets,
            remaining_fetch: self.inner.fetch(),
            active_stream: None,
            pending_buckets: vec![PendingBucket::Streams {
                left: left_stream,
                right: right_stream,
                depth: 0,
            }],
        };

        let stream = futures::stream::try_unfold(state, |mut st| async move {
            loop {
                if st.remaining_fetch == Some(0) {
                    st.active_stream = None;
                    st.pending_buckets.clear();
                    st.baseline_metrics.done();
                    return Ok(None);
                }
                if let Some(active) = st.active_stream.as_mut() {
                    match active.next().await {
                        Some(Ok(batch)) => {
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            let batch = apply_fetch_limit(batch, &mut st.remaining_fetch);
                            st.baseline_metrics.record_output(batch.num_rows());
                            return Ok(Some((batch, st)));
                        }
                        Some(Err(e)) => return Err(e),
                        None => {
                            st.active_stream = None;
                        }
                    }
                }

                let Some(next_bucket) = st.pending_buckets.pop() else {
                    st.baseline_metrics.done();
                    return Ok(None);
                };

                let (left, right, depth) = match next_bucket {
                    PendingBucket::Streams { left, right, depth } => (left, right, depth),
                    PendingBucket::SpilledFiles {
                        left_file,
                        right_file,
                        depth,
                        force_smj,
                    } => {
                        let left = open_spill_or_empty(
                            left_file,
                            &st.left_spill_mgr,
                            &st.inner.left().schema(),
                        )?;
                        let right = open_spill_or_empty(
                            right_file,
                            &st.right_spill_mgr,
                            &st.inner.right().schema(),
                        )?;
                        if force_smj {
                            st.fallback_smj_buckets.add(1);
                            debug!(
                                "SpillableHashJoinExec[partition={}] falling back to external SortMergeJoinExec at depth={depth}",
                                st.partition
                            );
                            st.active_stream = Some(execute_fallback_smj(
                                &st.inner,
                                left,
                                right,
                                Arc::clone(&st.context),
                            )?);
                            continue;
                        }
                        (left, right, depth)
                    }
                };

                match run_or_spill_bucket(&mut st, left, right, depth).await? {
                    BucketOutcome::Stream(s) => {
                        st.active_stream = Some(s);
                    }
                    BucketOutcome::Spilled(mut children) => {
                        // Push in reverse so lower-numbered non-empty buckets are processed
                        // first in depth-first order.
                        children.reverse();
                        st.pending_buckets.extend(children);
                    }
                }
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            stream,
        )))
    }
}

struct SpillJoinState {
    inner: Arc<HashJoinExec>,
    partition: usize,
    partition_count: usize,
    context: Arc<TaskContext>,
    left_spill_mgr: Arc<SpillManager>,
    right_spill_mgr: Arc<SpillManager>,
    baseline_metrics: BaselineMetrics,
    spill_count: Count,
    fallback_smj_buckets: Count,
    remaining_fetch: Option<usize>,
    active_stream: Option<SendableRecordBatchStream>,
    pending_buckets: Vec<PendingBucket>,
}

enum PendingBucket {
    Streams {
        left: SendableRecordBatchStream,
        right: SendableRecordBatchStream,
        depth: usize,
    },
    SpilledFiles {
        left_file: Option<Arc<dyn SpillFile>>,
        right_file: Option<Arc<dyn SpillFile>>,
        depth: usize,
        force_smj: bool,
    },
}

enum BucketOutcome {
    Stream(SendableRecordBatchStream),
    Spilled(Vec<PendingBucket>),
}

fn apply_fetch_limit(batch: RecordBatch, remaining_fetch: &mut Option<usize>) -> RecordBatch {
    let Some(rem) = remaining_fetch.as_mut() else {
        return batch;
    };
    if batch.num_rows() >= *rem {
        let take = *rem;
        *rem = 0;
        batch.slice(0, take)
    } else {
        *rem -= batch.num_rows();
        batch
    }
}

fn is_resources_exhausted(err: &DataFusionError) -> bool {
    matches!(err.find_root(), DataFusionError::ResourcesExhausted(_))
}

fn estimate_build_batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .get_array_memory_size()
        .saturating_add(batch.num_rows().saturating_mul(HASH_ENTRY_OVERHEAD_BYTES))
}

async fn run_or_spill_bucket(
    st: &mut SpillJoinState,
    mut left_stream: SendableRecordBatchStream,
    right_stream: SendableRecordBatchStream,
    depth: usize,
) -> Result<BucketOutcome> {
    let build_res =
        MemoryConsumer::new(format!("SpillableHashJoinBuild[{}:{depth}]", st.partition))
            .with_can_spill(true)
            .register(st.context.memory_pool());

    let mut buffered_batches: Vec<RecordBatch> = Vec::new();
    let mut overflow_batch: Option<RecordBatch> = None;

    while let Some(batch_res) = left_stream.next().await {
        let batch = batch_res?;
        if batch.num_rows() == 0 {
            continue;
        }
        let est_bytes = estimate_build_batch_bytes(&batch);
        match build_res.try_grow(est_bytes) {
            Ok(()) => buffered_batches.push(batch),
            Err(e) if is_resources_exhausted(&e) => {
                overflow_batch = Some(batch);
                break;
            }
            Err(e) => return Err(e),
        }
    }

    if overflow_batch.is_none() {
        // Release our reservation before delegating to native `HashJoinExec` so it can
        // reserve the full pool cleanly without double-counting.
        drop(build_res);

        let left_schema = st.inner.left().schema();
        let right_schema = st.inner.right().schema();
        let reclaimable_right = Arc::new(Mutex::new(Some(right_stream)));
        let left_in_mem: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&left_schema),
            futures::stream::iter(buffered_batches.clone().into_iter().map(Ok)),
        ));
        let left_exec: Arc<dyn ExecutionPlan> =
            Arc::new(ReclaimableStreamExec::from_stream(left_in_mem));
        // Keep backup build batches in a shared slot that `ReclaimableStreamExec` clears the
        // moment `HashJoinExec` starts polling probe (meaning build succeeded and pivot is no
        // longer needed), avoiding 2× build memory during the probe phase.
        let backup_batches = Arc::new(Mutex::new(Some(buffered_batches)));
        let right_exec: Arc<dyn ExecutionPlan> = Arc::new(ReclaimableStreamExec::new(
            Arc::clone(&reclaimable_right),
            Some(Arc::clone(&backup_batches)),
            right_schema,
        ));

        let mut hj = HashJoinExec::try_new(
            left_exec,
            right_exec,
            st.inner.on().to_vec(),
            st.inner.filter().cloned(),
            st.inner.join_type(),
            st.inner.projection.as_deref().map(<[usize]>::to_vec),
            PartitionMode::Partitioned,
            st.inner.null_equality(),
            st.inner.null_aware,
        )?;
        if st.remaining_fetch.is_some() {
            hj = hj.builder().with_fetch(st.remaining_fetch).build()?;
        }
        #[expect(deprecated)]
        if depth == 0
            && st.partition_count == 1
            && let Some(df) = st.inner.dynamic_filter_expr()
        {
            hj = hj.with_dynamic_filter_expr(Arc::clone(df))?;
        }

        let mut hj_stream = hj.execute(0, Arc::clone(&st.context))?;
        match hj_stream.next().await {
            None => {
                if let Ok(mut g) = backup_batches.lock() {
                    g.take();
                }
                return Ok(BucketOutcome::Stream(Box::pin(
                    EmptyRecordBatchStream::new(st.inner.schema()),
                )));
            }
            Some(Ok(first_batch)) => {
                if let Ok(mut g) = backup_batches.lock() {
                    g.take();
                }
                let chained = Box::pin(RecordBatchStreamAdapter::new(
                    st.inner.schema(),
                    futures::stream::once(async move { Ok(first_batch) }).chain(hj_stream),
                ));
                return Ok(BucketOutcome::Stream(chained));
            }
            Some(Err(e)) if is_resources_exhausted(&e) => {
                // If `HashJoinExec` OOMed during build before polling probe, reclaim
                // `right_stream` and backup build batches, then pivot to Grace Hash Join spill.
                drop(hj_stream);
                let reclaimed = reclaimable_right
                    .lock()
                    .ok()
                    .and_then(|mut guard| guard.take());
                let reclaimed_batches = backup_batches
                    .lock()
                    .ok()
                    .and_then(|mut guard| guard.take());
                if let (Some(reclaimed_right), Some(reclaimed_batches)) =
                    (reclaimed, reclaimed_batches)
                {
                    debug!(
                        "SpillableHashJoinExec[partition={}] fast-path HashJoinExec build OOMed at depth={depth} ({e}); pivoting to Grace spill",
                        st.partition
                    );
                    let empty_left: SendableRecordBatchStream =
                        Box::pin(EmptyRecordBatchStream::new(left_schema));
                    return spill_into_buckets(
                        st,
                        reclaimed_batches,
                        None,
                        empty_left,
                        reclaimed_right,
                        depth,
                        None,
                    )
                    .await;
                }
                return Err(e);
            }
            Some(Err(e)) => return Err(e),
        }
    }

    spill_into_buckets(
        st,
        buffered_batches,
        overflow_batch,
        left_stream,
        right_stream,
        depth,
        Some(build_res),
    )
    .await
}

async fn spill_into_buckets(
    st: &mut SpillJoinState,
    buffered_batches: Vec<RecordBatch>,
    overflow_batch: Option<RecordBatch>,
    left_stream: SendableRecordBatchStream,
    right_stream: SendableRecordBatchStream,
    depth: usize,
    build_res: Option<MemoryReservation>,
) -> Result<BucketOutcome> {
    st.spill_count.add(1);
    // Complete any attached dynamic filter immediately so downstream scans never wait on a
    // spilled build side.
    #[expect(deprecated)]
    if depth == 0
        && let Some(df) = st.inner.dynamic_filter_expr()
    {
        df.mark_complete();
    }

    let random_state = bucket_random_state(depth);
    let left_keys: Vec<PhysicalExprRef> =
        st.inner.on().iter().map(|(l, _)| Arc::clone(l)).collect();
    let right_keys: Vec<PhysicalExprRef> =
        st.inner.on().iter().map(|(_, r)| Arc::clone(r)).collect();
    let join_type = *st.inner.join_type();
    let null_equality = st.inner.null_equality();

    let drop_null_build = null_equality == NullEquality::NullEqualsNothing
        && matches!(
            join_type,
            JoinType::Inner
                | JoinType::Right
                | JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::RightAnti
        );
    let drop_null_probe = null_equality == NullEquality::NullEqualsNothing
        && matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
        );

    let build_cfg = SpillSideConfig {
        keys: &left_keys,
        random_state: &random_state,
        null_equality,
        drop_nulls: drop_null_build,
        spill_mgr: &st.left_spill_mgr,
        label: "SpillableHashJoin build bucket",
    };
    let (build_files, build_rows) = spill_side(
        &build_cfg,
        buffered_batches,
        overflow_batch,
        build_res,
        left_stream,
        |_| true,
    )
    .await?;

    let emits_probe_when_build_empty = matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightAnti | JoinType::RightMark
    );
    let probe_cfg = SpillSideConfig {
        keys: &right_keys,
        random_state: &random_state,
        null_equality,
        drop_nulls: drop_null_probe,
        spill_mgr: &st.right_spill_mgr,
        label: "SpillableHashJoin probe bucket",
    };
    // Skip spilling probe rows into empty build buckets when the join type cannot emit
    // unmatched probe rows.
    let (probe_files, _) = spill_side(&probe_cfg, Vec::new(), None, None, right_stream, |b| {
        emits_probe_when_build_empty || build_rows[b] > 0
    })
    .await?;

    let total_build_rows: usize = build_rows.iter().sum();
    let max_bucket_rows: usize = build_rows.iter().copied().max().unwrap_or(0);
    let is_skewed = total_build_rows >= MIN_SKEW_FALLBACK_ROWS
        && (max_bucket_rows as f64 / total_build_rows as f64) > SKEW_BUCKET_RATIO_THRESHOLD;

    let emits_build_when_probe_empty = matches!(
        join_type,
        JoinType::Left | JoinType::Full | JoinType::LeftAnti | JoinType::LeftMark
    );

    let next_depth = depth + 1;
    let mut children = Vec::with_capacity(NUM_SPILL_BUCKETS);
    for (b, (left_file, right_file)) in build_files.into_iter().zip(probe_files).enumerate() {
        if left_file.is_none() && right_file.is_none() {
            continue;
        }
        if left_file.is_none() && !emits_probe_when_build_empty {
            continue;
        }
        if right_file.is_none() && !emits_build_when_probe_empty {
            continue;
        }
        let force_smj =
            next_depth >= MAX_SPILL_DEPTH || (is_skewed && build_rows[b] == max_bucket_rows);
        children.push(PendingBucket::SpilledFiles {
            left_file,
            right_file,
            depth: next_depth,
            force_smj,
        });
    }

    debug!(
        "SpillableHashJoinExec[partition={}] spilled depth={depth} total_build_rows={total_build_rows} active_buckets={} is_skewed={is_skewed}",
        st.partition,
        children.len()
    );

    Ok(BucketOutcome::Spilled(children))
}

type BucketFiles = Vec<Option<Arc<dyn SpillFile>>>;

struct SpillSideConfig<'a> {
    keys: &'a [PhysicalExprRef],
    random_state: &'a RandomState,
    null_equality: NullEquality,
    drop_nulls: bool,
    spill_mgr: &'a SpillManager,
    label: &'static str,
}

async fn spill_side(
    cfg: &SpillSideConfig<'_>,
    initial_batches: Vec<RecordBatch>,
    overflow_batch: Option<RecordBatch>,
    build_res: Option<MemoryReservation>,
    mut stream: SendableRecordBatchStream,
    keep_bucket: impl Fn(usize) -> bool,
) -> Result<(BucketFiles, [usize; NUM_SPILL_BUCKETS])> {
    // `InProgressSpillFile` is crate-private in `datafusion_physical_plan`, so keep the
    // writers local and let rustc infer `Vec<Option<InProgressSpillFile>>`.
    let mut writers = (0..NUM_SPILL_BUCKETS).map(|_| None).collect::<Vec<_>>();
    let mut rows = [0usize; NUM_SPILL_BUCKETS];
    let mut null_rr = 0usize;
    let mut append = |batch: &RecordBatch| -> Result<()> {
        for (b, sliced) in partition_batch(batch, cfg, &mut null_rr, &keep_bucket)? {
            let writer = match writers[b].as_mut() {
                Some(w) => w,
                None => writers[b].insert(cfg.spill_mgr.create_in_progress_file(cfg.label)?),
            };
            writer.append_batch(&sliced)?;
            rows[b] += sliced.num_rows();
        }
        Ok(())
    };

    for batch in &initial_batches {
        append(batch)?;
    }
    // Free buffered in-memory build reservation immediately before draining remaining stream.
    drop(initial_batches);
    drop(build_res);

    if let Some(batch) = overflow_batch {
        append(&batch)?;
    }
    while let Some(batch) = stream.next().await {
        append(&batch?)?;
    }

    let files = writers
        .into_iter()
        .map(|w| w.map_or(Ok(None), |mut w| w.finish()))
        .collect::<Result<Vec<_>>>()?;
    Ok((files, rows))
}

fn bucket_random_state(depth: usize) -> RandomState {
    // Orthogonal to DataFusion's default shuffle hash seeds, and distinct per recursion depth
    // so each spill level re-hashes cleanly.
    let seed: u64 =
        0x517c_c1b7_2722_0a95u64.wrapping_add((depth as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
    RandomState::with_seed(seed)
}

fn partition_batch(
    batch: &RecordBatch,
    cfg: &SpillSideConfig<'_>,
    null_rr: &mut usize,
    keep_bucket: impl Fn(usize) -> bool,
) -> Result<Vec<(usize, RecordBatch)>> {
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(Vec::new());
    }

    let key_arrays: Vec<_> = cfg
        .keys
        .iter()
        .map(|expr| expr.evaluate(batch)?.into_array(num_rows))
        .collect::<Result<Vec<_>>>()?;

    let mut hashes = vec![0u64; num_rows];
    create_hashes(&key_arrays, cfg.random_state, &mut hashes)?;

    let check_nulls = cfg.null_equality == NullEquality::NullEqualsNothing
        && key_arrays.iter().any(|arr| arr.null_count() > 0);

    let mut bucket_indices: Vec<Vec<u32>> = vec![Vec::new(); NUM_SPILL_BUCKETS];
    for (row, &hash) in hashes.iter().enumerate() {
        if check_nulls && key_arrays.iter().any(|arr| arr.is_null(row)) {
            if cfg.drop_nulls {
                continue;
            }
            let b = *null_rr % NUM_SPILL_BUCKETS;
            *null_rr = null_rr.wrapping_add(1);
            bucket_indices[b].push(row as u32);
        } else {
            let b = (hash % NUM_SPILL_BUCKETS as u64) as usize;
            bucket_indices[b].push(row as u32);
        }
    }

    let mut result = Vec::new();
    for (b, indices) in bucket_indices.into_iter().enumerate() {
        if indices.is_empty() || !keep_bucket(b) {
            continue;
        }
        let idx_arr = UInt32Array::from(indices);
        let sliced = take_record_batch(batch, &idx_arr)?;
        result.push((b, sliced));
    }

    Ok(result)
}

fn open_spill_or_empty(
    file: Option<Arc<dyn SpillFile>>,
    spill_mgr: &Arc<SpillManager>,
    schema: &SchemaRef,
) -> Result<SendableRecordBatchStream> {
    match file {
        Some(f) => spill_mgr.read_spill_as_stream(f, None),
        None => Ok(Box::pin(EmptyRecordBatchStream::new(Arc::clone(schema)))),
    }
}

fn sort_stream(
    stream: SendableRecordBatchStream,
    keys: impl Iterator<Item = PhysicalExprRef>,
    sort_options: &[SortOptions],
) -> Arc<dyn ExecutionPlan> {
    let exec: Arc<dyn ExecutionPlan> = Arc::new(ReclaimableStreamExec::from_stream(stream));
    let ordering = LexOrdering::new(
        keys.zip(sort_options.iter())
            .map(|(k, &opt)| PhysicalSortExpr::new(k, opt)),
    );
    match ordering {
        Some(ord) => Arc::new(SortExec::new(ord, exec)),
        None => exec,
    }
}

fn execute_fallback_smj(
    inner: &HashJoinExec,
    left: SendableRecordBatchStream,
    right: SendableRecordBatchStream,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    let sort_options = vec![SortOptions::default(); inner.on().len()];
    let sorted_left = sort_stream(
        left,
        inner.on().iter().map(|(l, _)| Arc::clone(l)),
        &sort_options,
    );
    let sorted_right = sort_stream(
        right,
        inner.on().iter().map(|(_, r)| Arc::clone(r)),
        &sort_options,
    );

    let smj: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
        sorted_left,
        sorted_right,
        inner.on().to_vec(),
        inner.filter().cloned(),
        *inner.join_type(),
        sort_options,
        inner.null_equality(),
    )?);

    let plan: Arc<dyn ExecutionPlan> = if let Some(proj) = inner.projection.as_ref() {
        let smj_schema = smj.schema();
        let exprs: Vec<ProjectionExpr> = proj
            .iter()
            .map(|&idx| {
                let field = smj_schema.field(idx);
                ProjectionExpr::new(
                    Arc::new(Column::new(field.name(), idx)),
                    field.name().to_string(),
                )
            })
            .collect();
        Arc::new(ProjectionExec::try_new(exprs, smj)?)
    } else {
        smj
    };

    plan.execute(0, context)
}

/// Single-partition plan that lazily takes a `SendableRecordBatchStream` ONLY on its first
/// `poll_next`. If a consumer (like `HashJoinExec`) fails during build before ever polling the
/// probe stream, the caller can reclaim the untouched stream from the shared `Mutex`.
struct ReclaimableStreamExec {
    stream: Arc<Mutex<Option<SendableRecordBatchStream>>>,
    release_on_first_poll: Option<Arc<Mutex<Option<Vec<RecordBatch>>>>>,
    properties: Arc<PlanProperties>,
}

impl Debug for ReclaimableStreamExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReclaimableStreamExec").finish()
    }
}

impl ReclaimableStreamExec {
    fn from_stream(stream: SendableRecordBatchStream) -> Self {
        let schema = stream.schema();
        Self::new(Arc::new(Mutex::new(Some(stream))), None, schema)
    }

    fn new(
        stream: Arc<Mutex<Option<SendableRecordBatchStream>>>,
        release_on_first_poll: Option<Arc<Mutex<Option<Vec<RecordBatch>>>>>,
        schema: SchemaRef,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            stream,
            release_on_first_poll,
            properties,
        }
    }
}

impl DisplayAs for ReclaimableStreamExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "ReclaimableStreamExec")
    }
}

impl ExecutionPlan for ReclaimableStreamExec {
    fn name(&self) -> &str {
        "ReclaimableStreamExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&PhysicalExprRef) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("ReclaimableStreamExec expects 0 children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("ReclaimableStreamExec only supports partition 0");
        }
        let shared = Arc::clone(&self.stream);
        let release_on_first_poll = self.release_on_first_poll.clone();
        let schema = self.schema();
        // `once(async move { ... })` is not polled until the consumer's first `poll_next`,
        // keeping `shared` untouched if `HashJoinExec` OOMs during build before polling probe.
        let stream = futures::stream::once(async move {
            if let Some(backup) = release_on_first_poll
                && let Ok(mut guard) = backup.lock()
            {
                guard.take();
            }
            let taken = shared
                .lock()
                .map_err(|_| {
                    DataFusionError::Internal("ReclaimableStreamExec lock poisoned".into())
                })?
                .take();
            Ok::<_, DataFusionError>(
                taken.unwrap_or_else(|| Box::pin(EmptyRecordBatchStream::new(schema))),
            )
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::common::{JoinSide, JoinType, NullEquality, Result};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::TaskContext;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, col};
    use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use datafusion::physical_plan::{ExecutionPlan, collect};

    use super::SpillableHashJoinExec;

    fn make_context(pool_bytes: usize) -> Result<Arc<TaskContext>> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(pool_bytes)))
            .build_arc()?;
        let sort_res = (pool_bytes / 8).clamp(32 * 1024, 10 * 1024 * 1024);
        let mut session_config =
            datafusion::prelude::SessionConfig::new().with_sort_spill_reservation_bytes(sort_res);
        if pool_bytes <= 2 * 1024 * 1024 {
            session_config = session_config.with_batch_size(256);
        }
        Ok(Arc::new(
            TaskContext::default()
                .with_session_config(session_config)
                .with_runtime(runtime),
        ))
    }

    fn test_schemas() -> (SchemaRef, SchemaRef) {
        let left = Arc::new(Schema::new(vec![
            Field::new("l_key", DataType::Int64, true),
            Field::new("l_val", DataType::Int64, true),
            Field::new("l_pad", DataType::Utf8, true),
        ]));
        let right = Arc::new(Schema::new(vec![
            Field::new("r_key", DataType::Int64, true),
            Field::new("r_val", DataType::Int64, true),
            Field::new("r_pad", DataType::Utf8, true),
        ]));
        (left, right)
    }

    fn gen_batches(
        schema: &SchemaRef,
        n: usize,
        pad_len: usize,
        batch_rows: usize,
        f: impl Fn(usize) -> (Option<i64>, Option<i64>),
    ) -> Result<Vec<RecordBatch>> {
        let pad_str = "x".repeat(pad_len);
        let mut out = Vec::new();
        for start in (0..n).step_by(batch_rows) {
            let end = (start + batch_rows).min(n);
            let (keys, vals): (Vec<_>, Vec<_>) = (start..end).map(&f).unzip();
            let p_arr = Arc::new(StringArray::from(vec![Some(pad_str.as_str()); end - start]));
            out.push(RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(Int64Array::from(keys)),
                    Arc::new(Int64Array::from(vals)),
                    p_arr,
                ],
            )?);
        }
        Ok(out)
    }

    fn sorted_rows(batches: &[RecordBatch]) -> Result<Vec<String>> {
        if batches.iter().all(|b| b.num_rows() == 0) {
            return Ok(Vec::new());
        }
        let non_empty: Vec<RecordBatch> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .cloned()
            .collect();
        let formatted = pretty_format_batches(&non_empty)?.to_string();
        let mut lines: Vec<String> = formatted
            .lines()
            .skip(3) // skip header border, header, separator
            .filter(|l| !l.starts_with('+'))
            .map(ToString::to_string)
            .collect();
        lines.sort();
        Ok(lines)
    }

    fn metric_sum(plan: &dyn ExecutionPlan, name: &str) -> usize {
        plan.metrics()
            .and_then(|m| m.sum_by_name(name).map(|v| v.as_usize()))
            .unwrap_or(0)
    }

    const ALL_JOIN_TYPES: [JoinType; 10] = [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
        JoinType::LeftMark,
        JoinType::RightMark,
    ];

    fn val_gt_join_filter() -> JoinFilter {
        let filter_schema = Arc::new(Schema::new(vec![
            Field::new("l_val", DataType::Int64, true),
            Field::new("r_val", DataType::Int64, true),
        ]));
        JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l_val", 0)),
                Operator::Gt,
                Arc::new(Column::new("r_val", 1)),
            )),
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Right,
                },
            ],
            filter_schema,
        )
    }

    fn filter_and_projection_for(
        join_type: JoinType,
        join_filter: &JoinFilter,
    ) -> (Option<JoinFilter>, Option<Vec<usize>>) {
        let filter = match join_type {
            JoinType::LeftMark | JoinType::RightMark => None,
            _ => Some(join_filter.clone()),
        };
        let proj = match join_type {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                Some(vec![4, 0, 1, 3])
            }
            _ => None,
        };
        (filter, proj)
    }

    #[derive(Clone)]
    struct JoinOpts {
        join_type: JoinType,
        filter: Option<JoinFilter>,
        projection: Option<Vec<usize>>,
        null_equality: NullEquality,
        fetch: Option<usize>,
    }

    impl Default for JoinOpts {
        fn default() -> Self {
            Self {
                join_type: JoinType::Inner,
                filter: None,
                projection: None,
                null_equality: NullEquality::NullEqualsNothing,
                fetch: None,
            }
        }
    }

    fn build_hash_join(
        left_parts: &[Vec<RecordBatch>],
        right_parts: &[Vec<RecordBatch>],
        opts: &JoinOpts,
    ) -> Result<HashJoinExec> {
        let (ls, rs) = test_schemas();
        let left = MemorySourceConfig::try_new_exec(left_parts, Arc::clone(&ls), None)?;
        let right = MemorySourceConfig::try_new_exec(right_parts, Arc::clone(&rs), None)?;
        let mut hj = HashJoinExec::try_new(
            left,
            right,
            vec![(col("l_key", &ls)?, col("r_key", &rs)?)],
            opts.filter.clone(),
            &opts.join_type,
            opts.projection.clone(),
            PartitionMode::Partitioned,
            opts.null_equality,
            false,
        )?;
        if opts.fetch.is_some() {
            hj = hj.builder().with_fetch(opts.fetch).build()?;
        }
        Ok(hj)
    }

    async fn assert_spillable_matches(
        lb: &[RecordBatch],
        rb: &[RecordBatch],
        opts: &JoinOpts,
        pool_bytes: usize,
    ) -> Result<Arc<SpillableHashJoinExec>> {
        let expected = collect(
            Arc::new(build_hash_join(&[lb.to_vec()], &[rb.to_vec()], opts)?),
            make_context(64 * 1024 * 1024)?,
        )
        .await?;
        let spill_hj = Arc::new(SpillableHashJoinExec::try_new(Arc::new(build_hash_join(
            &[lb.to_vec()],
            &[rb.to_vec()],
            opts,
        )?))?);
        let actual = collect(
            Arc::clone(&spill_hj) as Arc<dyn ExecutionPlan>,
            make_context(pool_bytes)?,
        )
        .await?;
        assert_eq!(
            sorted_rows(&actual)?,
            sorted_rows(&expected)?,
            "mismatch for join_type={:?}, null_eq={:?}",
            opts.join_type,
            opts.null_equality
        );
        Ok(spill_hj)
    }

    #[tokio::test]
    async fn fast_path_in_memory_matches_hash_join_zero_spills() -> Result<()> {
        let (ls, rs) = test_schemas();
        let lb = gen_batches(&ls, 500, 32, 100, |i| {
            (Some((i % 100) as i64), Some(i as i64))
        })?;
        let rb = gen_batches(&rs, 100, 32, 50, |i| {
            (Some((50 + i) as i64), Some(i as i64))
        })?;

        let spill_hj =
            assert_spillable_matches(&lb, &rb, &JoinOpts::default(), 64 * 1024 * 1024).await?;
        assert_eq!(metric_sum(spill_hj.as_ref(), "spill_count"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn tight_memory_pool_triggers_spill_where_hash_join_ooms() -> Result<()> {
        let (ls, rs) = test_schemas();
        // ~4,000 rows × 256 B payload ≈ 1.1 MiB build side -> OOMs in a 512 KiB FairSpillPool.
        let lb = gen_batches(&ls, 4000, 256, 200, |i| {
            (Some((i % 2000) as i64), Some(i as i64))
        })?;
        let rb = gen_batches(&rs, 2000, 256, 200, |i| {
            (Some((1000 + i) as i64), Some(i as i64))
        })?;
        let opts = JoinOpts::default();

        // 1. Reproduce OOM with native HashJoinExec under tight 512 KiB pool.
        let oom_hj = Arc::new(build_hash_join(
            std::slice::from_ref(&lb),
            std::slice::from_ref(&rb),
            &opts,
        )?);
        let oom_res = collect(oom_hj, make_context(512 * 1024)?).await;
        assert!(
            matches!(oom_res, Err(ref e) if super::is_resources_exhausted(e)),
            "native HashJoinExec must fail with ResourcesExhausted under tight pool, got {oom_res:?}"
        );

        // 2. SpillableHashJoinExec succeeds under the exact same 512 KiB pool with identical rows!
        let spill_hj = assert_spillable_matches(&lb, &rb, &opts, 512 * 1024).await?;
        assert!(
            metric_sum(spill_hj.as_ref(), "spill_count") > 0,
            "SpillableHashJoinExec must record spill_count > 0"
        );
        Ok(())
    }

    #[tokio::test]
    async fn differential_all_join_types_under_forced_spill_with_nulls_and_filter() -> Result<()> {
        let (ls, rs) = test_schemas();
        let lb = gen_batches(&ls, 2500, 256, 200, |i| {
            (
                (i % 17 != 0).then_some((i % 600) as i64),
                Some((i % 50) as i64),
            )
        })?;
        let rb = gen_batches(&rs, 1500, 256, 200, |i| {
            (
                (i % 19 != 0).then_some(((i + 200) % 700) as i64),
                Some((i % 40) as i64),
            )
        })?;
        let join_filter = val_gt_join_filter();

        for join_type in ALL_JOIN_TYPES {
            let (filter, projection) = filter_and_projection_for(join_type, &join_filter);
            for null_equality in [
                NullEquality::NullEqualsNothing,
                NullEquality::NullEqualsNull,
            ] {
                let opts = JoinOpts {
                    join_type,
                    filter: filter.clone(),
                    projection: projection.clone(),
                    null_equality,
                    fetch: None,
                };
                let spill_hj = assert_spillable_matches(&lb, &rb, &opts, 384 * 1024).await?;
                assert!(
                    metric_sum(spill_hj.as_ref(), "spill_count") > 0,
                    "expected spill for join_type={join_type:?}, null_eq={null_equality:?}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn extreme_single_key_skew_triggers_smj_fallback() -> Result<()> {
        let (ls, rs) = test_schemas();
        // 98% of build rows (~1.7 MiB) share the exact same key `7` -> exceeds 1 MiB pool ->
        // triggers skew detection -> external SMJ fallback.
        let lb = gen_batches(&ls, 6000, 256, 200, |i| {
            (Some(if i % 50 == 0 { i as i64 } else { 7 }), Some(i as i64))
        })?;
        let r_rows = [
            (Some(7), Some(1)),
            (Some(7), Some(2)),
            (Some(50), Some(3)),
            (Some(9999), Some(4)),
        ];
        let rb = gen_batches(&rs, r_rows.len(), 32, 4, |i| r_rows[i])?;

        let opts = JoinOpts {
            join_type: JoinType::Left,
            projection: Some(vec![0, 1, 3, 4]),
            ..Default::default()
        };
        let spill_hj = assert_spillable_matches(&lb, &rb, &opts, 1024 * 1024).await?;
        assert!(
            metric_sum(spill_hj.as_ref(), "fallback_smj_buckets") > 0,
            "extreme single-key skew must trigger SMJ fallback"
        );
        Ok(())
    }

    #[tokio::test]
    async fn fetch_limit_stops_early_under_spill() -> Result<()> {
        let (ls, rs) = test_schemas();
        let lb = gen_batches(&ls, 3000, 256, 200, |i| {
            (Some((i % 1000) as i64), Some(i as i64))
        })?;
        let rb = gen_batches(&rs, 1000, 256, 200, |i| (Some(i as i64), Some(i as i64)))?;

        let opts = JoinOpts {
            fetch: Some(15),
            ..Default::default()
        };
        let spill_hj = Arc::new(SpillableHashJoinExec::try_new(Arc::new(build_hash_join(
            &[lb],
            &[rb],
            &opts,
        )?))?);
        let actual = collect(
            Arc::clone(&spill_hj) as Arc<dyn ExecutionPlan>,
            make_context(384 * 1024)?,
        )
        .await?;

        let total_rows: usize = actual.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 15);
        assert!(metric_sum(spill_hj.as_ref(), "spill_count") > 0);
        Ok(())
    }

    #[tokio::test]
    async fn multi_partition_dynamic_filter_does_not_overwrite_or_drop_rows() -> Result<()> {
        use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, lit};

        let (ls, rs) = test_schemas();
        let l0 = gen_batches(&ls, 1, 8, 1, |_| (Some(1), Some(10)))?;
        let l1 = gen_batches(&ls, 1, 8, 1, |_| (Some(2), Some(20)))?;
        let r0 = gen_batches(&rs, 1, 8, 1, |_| (Some(1), Some(100)))?;
        let r1 = gen_batches(&rs, 1, 8, 1, |_| (Some(2), Some(200)))?;

        let df = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("r_key", &rs)?],
            lit(true),
        ));
        #[expect(deprecated)]
        let hj = Arc::new(
            build_hash_join(&[l0, l1], &[r0, r1], &JoinOpts::default())?
                .with_dynamic_filter_expr(Arc::clone(&df))?,
        );
        let spill_hj = Arc::new(SpillableHashJoinExec::try_new(hj)?);
        let ctx = make_context(64 * 1024 * 1024)?;
        let batches = collect(Arc::clone(&spill_hj) as Arc<dyn ExecutionPlan>, ctx).await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
        // The shared dynamic filter must remain `true` (not narrowed to a single partition's key).
        assert_eq!(df.current()?.to_string(), "true");
        assert!(df.is_complete());
        // Baseline output_rows metric must also be recorded.
        assert_eq!(spill_hj.metrics().and_then(|m| m.output_rows()), Some(2));
        Ok(())
    }

    #[test]
    fn properties_strip_probe_output_ordering() -> Result<()> {
        use datafusion::arrow::compute::SortOptions;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::sorts::sort::SortExec;

        let (ls, rs) = test_schemas();
        let left = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&ls), None)?;
        let right_raw = MemorySourceConfig::try_new_exec(&[vec![]], Arc::clone(&rs), None)?;
        let right_sorted = Arc::new(SortExec::new(
            LexOrdering::new(vec![PhysicalSortExpr::new(
                col("r_key", &rs)?,
                SortOptions::default(),
            )])
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Internal("empty ordering".into())
            })?,
            right_raw,
        ));
        let hj = Arc::new(HashJoinExec::try_new(
            left,
            right_sorted,
            vec![(col("l_key", &ls)?, col("r_key", &rs)?)],
            None,
            &JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        assert!(hj.properties().output_ordering().is_some());
        let spill_hj = SpillableHashJoinExec::try_new(Arc::clone(&hj))?;
        assert!(spill_hj.properties().output_ordering().is_none());
        // Equivalence classes (`l_key == r_key`) must still be preserved for downstream hash
        // distribution checks (`SanityCheckPlan`).
        assert_eq!(
            spill_hj.properties().eq_properties.eq_group().to_string(),
            hj.properties().eq_properties.eq_group().to_string()
        );
        Ok(())
    }

    #[tokio::test]
    async fn forced_smj_fallback_matches_hash_join_for_all_join_types() -> Result<()> {
        use datafusion::physical_plan::common::collect as collect_stream;

        let (ls, rs) = test_schemas();
        let l_rows = [
            (Some(1), Some(10)),
            (Some(2), Some(20)),
            (Some(2), Some(30)),
            (None, Some(40)),
            (Some(5), Some(50)),
        ];
        let r_rows = [
            (Some(2), Some(15)),
            (Some(3), Some(25)),
            (None, Some(35)),
            (Some(5), Some(45)),
            (Some(5), Some(55)),
        ];
        let lb = gen_batches(&ls, l_rows.len(), 8, 5, |i| l_rows[i])?;
        let rb = gen_batches(&rs, r_rows.len(), 8, 5, |i| r_rows[i])?;
        let join_filter = val_gt_join_filter();

        for join_type in ALL_JOIN_TYPES {
            let (filter, projection) = filter_and_projection_for(join_type, &join_filter);
            let opts = JoinOpts {
                join_type,
                filter,
                projection,
                ..Default::default()
            };
            let ref_hj = Arc::new(build_hash_join(
                std::slice::from_ref(&lb),
                std::slice::from_ref(&rb),
                &opts,
            )?);
            let ctx = make_context(64 * 1024 * 1024)?;
            let expected = collect(
                Arc::clone(&ref_hj) as Arc<dyn ExecutionPlan>,
                Arc::clone(&ctx),
            )
            .await?;

            let left_stream = ref_hj.left().execute(0, Arc::clone(&ctx))?;
            let right_stream = ref_hj.right().execute(0, Arc::clone(&ctx))?;
            let smj_stream = super::execute_fallback_smj(&ref_hj, left_stream, right_stream, ctx)?;
            let actual = collect_stream(smj_stream).await?;

            assert_eq!(
                sorted_rows(&actual)?,
                sorted_rows(&expected)?,
                "forced SMJ fallback mismatch for join_type={join_type:?}"
            );
        }
        Ok(())
    }
}
