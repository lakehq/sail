// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/sort.rs
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/sort.rs

//! Sort that deals with an arbitrary size of the input.
//! It will do in-memory sorting if it has enough memory budget
//! but spills to disk if needed.

use std::fmt;
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::sync::{Arc, OnceLock};

use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::compute::{concat_batches, lexsort_to_indices, take_arrays};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::runtime as datafusion_common_runtime;
use datafusion::physical_plan::execution_plan::{
    Boundedness, CardinalityEffect, EmissionType, has_same_children_properties,
    replace_children_if_necessary,
};
use datafusion::physical_plan::expressions::PhysicalSortExpr;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase,
    FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ElapsedComputeFutureExt, ExecutionPlanMetricsSet, MetricsSet, SpillMetrics,
};
use datafusion::physical_plan::projection::{ProjectionExec, make_with_child, update_ordering};
use datafusion::physical_plan::sorts::sort::SortExec as DfSortExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, EmptyRecordBatchStream,
    ExecutionPlan, ExecutionPlanProperties, InputDistributionRequirements, Partitioning,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, Statistics,
    apply_expression_roots,
};
use datafusion::{
    arrow, execution as datafusion_execution, physical_expr as datafusion_physical_expr,
};
use datafusion_common::config::SpillCompression;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::utils::get_available_parallelism;
use datafusion_common::utils::memory::{RecordBatchMemoryCounter, get_record_batch_memory_size};
use datafusion_common::{
    DataFusionError, Result, assert_eq_or_internal_err, assert_or_internal_err,
    internal_datafusion_err,
};
use datafusion_common_runtime::SpawnedTask;
use datafusion_execution::TaskContext;
use datafusion_execution::memory_pool::{
    MemoryConsumer, MemoryPool, MemoryReservation, MergeMemoryPool,
};
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion_physical_expr::{LexOrdering, PhysicalExpr};
use futures::{Stream, StreamExt, TryStreamExt};
use log::{debug, trace};
use sail_common_datafusion::data_type::run_end_batch_size;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Semaphore;

use crate::sorts::IncrementalSortIterator;
use crate::sorts::streaming_merge::{SortedSpillFile, StreamingMergeBuilder};
use crate::sorts::support::{
    GetSlicedSize, ObservedStream, ReservationStream, SpillManager, with_per_partition_fetch,
};

fn has_narrow_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(k, v) => {
            matches!(
                k.as_ref(),
                DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16
            ) || matches!(
                v.as_ref(),
                DataType::Boolean
                    | DataType::Null
                    | DataType::Utf8View
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
                    | DataType::Dictionary(..)
            ) || v.is_nested()
                || has_narrow_dictionary(v)
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => has_narrow_dictionary(f.data_type()),
        DataType::RunEndEncoded(_, v) => has_narrow_dictionary(v.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| has_narrow_dictionary(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| has_narrow_dictionary(f.data_type())),
        _ => false,
    }
}

pub(crate) fn has_narrow_sort_type(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|f| has_narrow_dictionary(f.data_type()))
        || run_end_batch_size(schema, usize::MAX) != Some(usize::MAX)
}

fn can_concat_batches_safely(schema: &Schema, total_rows: usize) -> bool {
    if schema
        .fields()
        .iter()
        .any(|f| has_narrow_dictionary(f.data_type()))
    {
        return false;
    }
    match run_end_batch_size(schema, total_rows.max(1)) {
        Some(limit) => total_rows <= limit,
        None => false,
    }
}

struct ExternalSorterMetrics {
    /// metrics
    baseline: BaselineMetrics,

    spill_metrics: SpillMetrics,
}

impl ExternalSorterMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
            spill_metrics: SpillMetrics::new(metrics, partition),
        }
    }
}

/// Limits concurrent batch sorting across the partitions of one [`SortExec`].
#[derive(Debug, Clone)]
struct SortConcurrency {
    /// Each partition can use the full concurrency budget, but queues at most this
    /// many jobs so it cannot put all its runs ahead of other partitions.
    per_partition_limit: usize,
    /// Shared budget: a job holds a permit until its run has been sorted.
    permits: Arc<Semaphore>,
}

impl SortConcurrency {
    /// Returns the shared limit on multithreaded Tokio runtimes, initialized
    /// on first use.
    fn for_current_runtime(cell: &OnceLock<Self>) -> Option<Self> {
        let handle = Handle::try_current().ok()?;
        if handle.runtime_flavor() != RuntimeFlavor::MultiThread {
            return None;
        }
        Some(
            cell.get_or_init(|| {
                // These jobs are CPU-bound. Cap concurrency by the worker count
                // to avoid queuing jobs that cannot run, and by estimated CPU
                // parallelism to avoid oversubscribing CPUs on larger runtimes.
                let limit = handle
                    .metrics()
                    .num_workers()
                    .min(get_available_parallelism());
                Self {
                    per_partition_limit: limit,
                    permits: Arc::new(Semaphore::new(limit)),
                }
            })
            .clone(),
        )
    }
}

/// Sorts an arbitrary sized, unsorted, stream of [`RecordBatch`]es to
/// a total order. Depending on the input size and memory manager
/// configuration, writes intermediate results to disk ("spills")
/// using Arrow IPC format.
///
/// # Algorithm
///
/// 1. get a non-empty new batch from input
///
/// 2. check with the memory manager there is sufficient space to
///    buffer the batch in memory.
///
/// 2.1 if memory is sufficient, buffer batch in memory, go to 1.
///
/// 2.2 if no more memory is available, sort all buffered batches and
///     spill to file.  buffer the next batch in memory, go to 1.
///
/// 3. when input is exhausted, merge all in memory batches and spills
///    to get a total order.
///
/// # When data fits in available memory
///
/// If there is sufficient memory, data is sorted in memory to produce the output
///
/// ```text
///    ┌─────┐
///    │  2  │
///    │  3  │
///    │  1  │─ ─ ─ ─ ─ ─ ─ ─ ─ ┐
///    │  4  │
///    │  2  │                  │
///    └─────┘                  ▼
///    ┌─────┐
///    │  1  │              In memory
///    │  4  │─ ─ ─ ─ ─ ─▶ sort/merge  ─ ─ ─ ─ ─▶  total sorted output
///    │  1  │
///    └─────┘                  ▲
///      ...                    │
///
///    ┌─────┐                  │
///    │  4  │
///    │  3  │─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
///    └─────┘
///
/// in_mem_batches
/// ```
///
/// # When data does not fit in available memory
///
///  When memory is exhausted, data is first sorted and written to one
///  or more spill files on disk:
///
/// ```text
///    ┌─────┐                               .─────────────────.
///    │  2  │                              (                   )
///    │  3  │                              │`─────────────────'│
///    │  1  │─ ─ ─ ─ ─ ─ ─                 │  ┌────┐           │
///    │  4  │             │                │  │ 1  │░          │
///    │  2  │                              │  │... │░          │
///    └─────┘             ▼                │  │ 4  │░  ┌ ─ ─   │
///    ┌─────┐                              │  └────┘░    1  │░ │
///    │  1  │         In memory            │   ░░░░░░  │    ░░ │
///    │  4  │─ ─ ▶   sort/merge    ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─▶ ... │░ │
///    │  1  │     and write to file        │           │    ░░ │
///    └─────┘                              │             4  │░ │
///      ...               ▲                │           └░─░─░░ │
///                        │                │            ░░░░░░ │
///    ┌─────┐                              │.─────────────────.│
///    │  4  │             │                (                   )
///    │  3  │─ ─ ─ ─ ─ ─ ─                  `─────────────────'
///    └─────┘
///
/// in_mem_batches                                  spills
///                                         (file on disk in Arrow
///                                               IPC format)
/// ```
///
/// Once the input is completely read, the spill files are read and
/// merged with any in memory batches to produce a single total sorted
/// output:
///
/// ```text
///   .─────────────────.
///  (                   )
///  │`─────────────────'│
///  │  ┌────┐           │
///  │  │ 1  │░          │
///  │  │... │─ ─ ─ ─ ─ ─│─ ─ ─ ─ ─ ─
///  │  │ 4  │░ ┌────┐   │           │
///  │  └────┘░ │ 1  │░  │           ▼
///  │   ░░░░░░ │    │░  │
///  │          │... │─ ─│─ ─ ─ ▶ merge  ─ ─ ─▶  total sorted output
///  │          │    │░  │
///  │          │ 4  │░  │           ▲
///  │          └────┘░  │           │
///  │           ░░░░░░  │
///  │.─────────────────.│           │
///  (                   )
///   `─────────────────'            │
///         spills
///                                  │
///
///                                  │
///
///     ┌─────┐                      │
///     │  1  │
///     │  4  │─ ─ ─ ─               │
///     └─────┘       │
///       ...                   In memory
///                   └ ─ ─ ─▶  sort/merge
///     ┌─────┐
///     │  4  │                      ▲
///     │  3  │─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┘
///     └─────┘
///
///  in_mem_batches
/// ```
struct ExternalSorter {
    // ========================================================================
    // PROPERTIES:
    // Fields that define the sorter's configuration and remain constant
    // ========================================================================
    /// Schema of the output (and the input)
    schema: SchemaRef,
    /// Sort expressions
    expr: LexOrdering,
    /// The target number of rows for output batches
    batch_size: usize,
    /// Optional row limit used when falling back from TopK on narrow schemas
    fetch: Option<usize>,
    /// If the in size of buffered memory batches is below this size,
    /// the data will be concatenated and sorted in place rather than
    /// sort/merged.
    sort_in_place_threshold_bytes: usize,

    // ========================================================================
    // STATE BUFFERS:
    // Fields that hold intermediate data during sorting
    // ========================================================================
    /// Unsorted input batches stored in the memory buffer
    in_mem_batches: Vec<RecordBatch>,
    /// Counts the buffers retained by `in_mem_batches`. The batches can share
    /// buffers, for example zero-copy slices of one larger batch, and each
    /// buffer is reserved only once. `None` if the sorted runs keep referencing
    /// input buffers (see [`sorted_copy_keeps_buffers`]), in which case each
    /// batch is reserved on its own.
    in_mem_batches_counter: Option<RecordBatchMemoryCounter>,

    /// If data has previously been spilled, the locations of the spill files (in
    /// Arrow IPC format)
    /// Within the same spill file, the data might be chunked into multiple batches,
    /// and ordered by sort keys.
    finished_spill_files: Vec<SortedSpillFile>,

    // ========================================================================
    // EXECUTION RESOURCES:
    // Fields related to managing execution resources and monitoring performance.
    // ========================================================================
    /// Runtime metrics
    metrics: ExternalSorterMetrics,
    /// A handle to the runtime to get spill files
    runtime: Arc<RuntimeEnv>,
    /// Reservation for in_mem_batches
    reservation: MemoryReservation,
    spill_manager: SpillManager,

    /// Reservation for the merging of in-memory batches. If the sort
    /// might spill, `sort_spill_reservation_bytes` will be
    /// pre-reserved to ensure there is some space for this sort/merge.
    merge_reservation: MemoryReservation,
    /// Keeps that workspace available to the merge's cursor, row, and batch
    /// reservations even when the execution pool cannot grant more memory.
    merge_pool: Arc<MergeMemoryPool>,
    /// How much memory to reserve for performing in-memory sort/merges
    /// prior to spilling.
    sort_spill_reservation_bytes: usize,
    /// Shared by the owning SortExec's partitions. Initialized on the runtime
    /// that polls the sort, which may differ from the one calling `execute`.
    sort_concurrency: Arc<OnceLock<SortConcurrency>>,
}

impl ExternalSorter {
    // TODO: make a builder or some other nicer API to avoid the
    // clippy warning
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        partition_id: usize,
        schema: SchemaRef,
        expr: LexOrdering,
        batch_size: usize,
        sort_spill_reservation_bytes: usize,
        sort_in_place_threshold_bytes: usize,
        // Configured via `datafusion.execution.spill_compression`.
        spill_compression: SpillCompression,
        metrics: &ExecutionPlanMetricsSet,
        runtime: Arc<RuntimeEnv>,
    ) -> Result<Self> {
        let batch_size = run_end_batch_size(&schema, batch_size).unwrap_or(1);
        let metrics = ExternalSorterMetrics::new(metrics, partition_id);
        let reservation = MemoryConsumer::new(format!("ExternalSorter[{partition_id}]"))
            .with_can_spill(true)
            .register(&runtime.memory_pool);

        let merge_name = format!("ExternalSorterMerge[{partition_id}]");
        let merge_pool = Arc::new(MergeMemoryPool::new(
            Arc::clone(&runtime.memory_pool),
            MemoryConsumer::new(&merge_name),
        ));
        let merge_reservation = MemoryConsumer::new(merge_name)
            .register(&(Arc::clone(&merge_pool) as Arc<dyn MemoryPool>));

        let spill_manager = SpillManager::new(
            Arc::clone(&runtime),
            metrics.spill_metrics.clone(),
            Arc::clone(&schema),
        )
        .with_compression_type(spill_compression);

        let in_mem_batches_counter = (!schema
            .fields()
            .iter()
            .any(|field| sorted_copy_keeps_buffers(field.data_type())))
        .then(RecordBatchMemoryCounter::new);

        Ok(Self {
            schema,
            in_mem_batches: vec![],
            in_mem_batches_counter,
            finished_spill_files: vec![],
            expr,
            metrics,
            reservation,
            spill_manager,
            merge_reservation,
            merge_pool,
            runtime,
            batch_size,
            fetch: None,
            sort_spill_reservation_bytes,
            sort_in_place_threshold_bytes,
            sort_concurrency: Arc::new(OnceLock::new()),
        })
    }

    /// Appends an unsorted [`RecordBatch`] to `in_mem_batches`
    ///
    /// Updates memory usage metrics, and possibly triggers spilling to disk
    async fn insert_batch(&mut self, input: RecordBatch) -> Result<()> {
        if input.num_rows() == 0 {
            return Ok(());
        }

        self.reserve_memory_for_merge()?;
        self.reserve_memory_for_batch_and_maybe_spill(&input)
            .await?;

        self.in_mem_batches.push(input);
        Ok(())
    }

    fn spilled_before(&self) -> bool {
        !self.finished_spill_files.is_empty()
    }

    /// Returns the final sorted output of all batches inserted via
    /// [`Self::insert_batch`] as a stream of [`RecordBatch`]es.
    ///
    /// This process could either be:
    ///
    /// 1. An in-memory sort/merge (if the input fit in memory)
    ///
    /// 2. A combined streaming merge incorporating both in-memory
    ///    batches and data from spill files on disk.
    async fn sort(&mut self) -> Result<SendableRecordBatchStream> {
        if self.spilled_before() {
            // Sort `in_mem_batches` and spill it first. If there are many
            // `in_mem_batches` and the memory limit is almost reached, merging
            // them with the spilled files at the same time might cause OOM.
            if !self.in_mem_batches.is_empty() {
                self.sort_and_spill_in_mem_batches().await?;
            }

            // Transfer the pre-reserved merge memory to the streaming merge
            // using `take()` instead of `new_empty()`. This ensures the merge
            // stream starts with `sort_spill_reservation_bytes` already
            // allocated, preventing starvation when concurrent sort partitions
            // compete for pool memory. `take()` moves the bytes atomically
            // without releasing them back to the pool, so other partitions
            // cannot race to consume the freed memory.
            StreamingMergeBuilder::new()
                .with_sorted_spill_files(std::mem::take(&mut self.finished_spill_files))
                .with_spill_manager(self.spill_manager.clone())
                .with_schema(Arc::clone(&self.schema))
                .with_expressions(&self.expr.clone())
                .with_metrics(self.metrics.baseline.clone())
                .with_batch_size(self.batch_size)
                .with_fetch(self.fetch)
                .with_reservation(self.merge_reservation.take())
                .with_merge_pool(Arc::clone(&self.merge_pool))
                .build()
        } else {
            // Final output needs no reserve for future spills. Return unused
            // workspace so another sorter can start while this stream is alive.
            self.merge_pool.release_unused();
            self.merge_reservation.free();
            self.in_mem_sort_stream(true, true).await
        }
    }

    /// How much memory is buffered in this `ExternalSorter`?
    fn used(&self) -> usize {
        self.reservation.size()
    }

    /// How many bytes have been spilled to disk?
    fn spilled_bytes(&self) -> usize {
        self.metrics.spill_metrics.spilled_bytes.value()
    }

    /// How many rows have been spilled to disk?
    fn spilled_rows(&self) -> usize {
        self.metrics.spill_metrics.spilled_rows.value()
    }

    /// How many spill files have been created?
    fn spill_count(&self) -> usize {
        self.metrics.spill_metrics.spill_file_count.value()
    }

    /// Sorts the in-memory batches and merges them into a single sorted run, then writes
    /// the result to spill files.
    async fn sort_and_spill_in_mem_batches(&mut self) -> Result<()> {
        assert_or_internal_err!(
            !self.in_mem_batches.is_empty(),
            "in_mem_batches must not be empty when attempting to sort and spill"
        );

        // Reuse the pre-reserved workspace across cursor, encoded-row, and
        // batch reservations. Returning it to the execution pool here can
        // make spilling fail if another task consumes it or our share shrinks.
        self.merge_reservation.free();

        let mut sorted_stream = self
            .in_mem_sort_stream(
                false,
                // No coalescing on the spill path: it raises per-run peak memory.
                false,
            )
            .await?;
        // After `in_mem_sort_stream()` is constructed, all `in_mem_batches` is taken
        // to construct a globally sorted stream.
        assert_or_internal_err!(
            self.in_mem_batches.is_empty(),
            "in_mem_batches should be empty after constructing sorted stream"
        );

        let mut in_progress_file = self
            .spill_manager
            .inner()
            .create_in_progress_file("Sorting")?;
        let mut has_spilled = false;
        let mut max_record_batch_size = 0usize;
        // 'global' here refers to all buffered batches when the memory limit is
        // reached. This variable will buffer the sorted batches after
        // sort-preserving merge and incrementally append to spill files.
        let mut globally_sorted_batches: Vec<RecordBatch> = vec![];

        macro_rules! flush_batches {
            ($batches:expr) => {{
                if !$batches.is_empty() {
                    debug!("Spilling sort data of ExternalSorter to disk whilst inserting");
                    let batches_to_spill = std::mem::take($batches);
                    // Keep the reservation alive while the batches remain in memory across
                    // asynchronous writes. It is released on success or error via RAII.
                    let _spill_reservation = self.reservation.take();
                    for batch in batches_to_spill {
                        let orig_mem = if self.spill_manager.collapses_nested_dict() {
                            batch.get_sliced_size()?
                        } else {
                            0
                        };
                        let prepared = self.spill_manager.prepare_batch_for_spill(&batch)?;
                        let gc_sliced_size = in_progress_file.append_batch_async(&prepared).await?;
                        has_spilled = true;
                        max_record_batch_size =
                            max_record_batch_size.max(gc_sliced_size).max(orig_mem);
                    }
                }
            }};
        }

        let spill_result: Result<()> = async {
            while let Some(batch) = sorted_stream.next().await {
                let batch = batch?;
                // The output is already sorted, so no sorted-copy budget is needed.
                let sorted_size = get_record_batch_memory_size(&batch);
                let spill_workspace = match self.reservation.try_grow(sorted_size) {
                    Ok(()) => None,
                    Err(_) => {
                        let workspace = self.merge_pool.borrow(sorted_size);
                        // The batch is already materialized, so account for it while
                        // spilling, reusing available workspace before growing the
                        // reservation even if this exceeds the pool limit.
                        self.reservation.grow(sorted_size - workspace.size());
                        Some(workspace)
                    }
                };
                // Even if the reservation is not enough, the batch is already in
                // memory, so it's okay to combine it with previously sorted
                // batches, and spill together.
                globally_sorted_batches.push(batch);
                if let Some(_spill_workspace) = spill_workspace {
                    flush_batches!(&mut globally_sorted_batches);
                }
            }

            // Drop early to free up memory reserved by the sorted stream, otherwise the
            // upcoming `self.reserve_memory_for_merge()` may fail due to insufficient memory.
            drop(sorted_stream);

            flush_batches!(&mut globally_sorted_batches);
            if has_spilled && let Some(spill_file) = in_progress_file.finish_async().await? {
                self.finished_spill_files.push(SortedSpillFile {
                    file: spill_file,
                    max_record_batch_memory: max_record_batch_size,
                });
            }
            Ok(())
        }
        .await;

        if let Err(err) = spill_result {
            if let Err(abort_err) = in_progress_file.abort_async().await {
                debug!("Failed to abort in-progress sort spill: {abort_err}");
            }
            return Err(err);
        }

        // Sanity check after spilling
        let buffers_cleared_property =
            self.in_mem_batches.is_empty() && globally_sorted_batches.is_empty();
        assert_or_internal_err!(
            buffers_cleared_property,
            "in_mem_batches and globally_sorted_batches should be cleared before"
        );

        // Reserve headroom for next sort/merge
        self.reserve_memory_for_merge()?;

        Ok(())
    }

    /// Consumes in_mem_batches returning a sorted stream of
    /// batches. This proceeds in one of two ways:
    ///
    /// # Small Datasets
    ///
    /// For "smaller" datasets, the data is first concatenated into a
    /// single batch and then sorted. This is often faster than
    /// sorting and then merging.
    ///
    /// ```text
    ///        ┌─────┐
    ///        │  2  │
    ///        │  3  │
    ///        │  1  │─ ─ ─ ─ ┐            ┌─────┐
    ///        │  4  │                     │  2  │
    ///        │  2  │        │            │  3  │
    ///        └─────┘                     │  1  │             sorted output
    ///        ┌─────┐        ▼            │  4  │                stream
    ///        │  1  │                     │  2  │
    ///        │  4  │─ ─▶ concat ─ ─ ─ ─ ▶│  1  │─ ─ ▶  sort  ─ ─ ─ ─ ─▶
    ///        │  1  │                     │  4  │
    ///        └─────┘        ▲            │  1  │
    ///          ...          │            │ ... │
    ///                                    │  4  │
    ///        ┌─────┐        │            │  3  │
    ///        │  4  │                     └─────┘
    ///        │  3  │─ ─ ─ ─ ┘
    ///        └─────┘
    ///     in_mem_batches
    /// ```
    ///
    /// # Larger datasets
    ///
    /// For larger datasets, the batches are first sorted individually
    /// and then merged together.
    ///
    /// ```text
    ///      ┌─────┐                ┌─────┐
    ///      │  2  │                │  1  │
    ///      │  3  │                │  2  │
    ///      │  1  │─ ─▶  sort  ─ ─▶│  2  │─ ─ ─ ─ ─ ┐
    ///      │  4  │                │  3  │
    ///      │  2  │                │  4  │          │
    ///      └─────┘                └─────┘               sorted output
    ///      ┌─────┐                ┌─────┐          ▼       stream
    ///      │  1  │                │  1  │
    ///      │  4  │─ ▶  sort  ─ ─ ▶│  1  ├ ─ ─ ▶ merge  ─ ─ ─ ─▶
    ///      │  1  │                │  4  │
    ///      └─────┘                └─────┘          ▲
    ///        ...       ...         ...             │
    ///
    ///      ┌─────┐                ┌─────┐          │
    ///      │  4  │                │  3  │
    ///      │  3  │─ ▶  sort  ─ ─ ▶│  4  │─ ─ ─ ─ ─ ┘
    ///      └─────┘                └─────┘
    ///
    ///   in_mem_batches
    /// ```
    /// `coalesce_runs` merges buffered batches into fewer, larger sorted runs to
    /// reduce merge fan-in. Disabled on the spill path to keep peak memory low.
    async fn in_mem_sort_stream(
        &mut self,
        is_output_stream: bool,
        coalesce_runs: bool,
    ) -> Result<SendableRecordBatchStream> {
        if self.in_mem_batches.is_empty() {
            let empty_stream = Box::pin(EmptyRecordBatchStream::new(Arc::clone(&self.schema)));
            return Ok(self.observe_if_output(empty_stream, is_output_stream));
        }

        // Every path below consumes all of `in_mem_batches`
        self.in_mem_batches_counter = self.new_buffered_batches_counter();

        // The elapsed compute timer is updated when the value is dropped.
        // There is no need for an explicit call to drop.
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();
        let mut timer = elapsed_compute.timer();

        // Sorting can resize reservations and borrow spill workspace.
        // Prepared output stays reserved until each batch is read from its run stream.
        // The consumer of the merged stream reserves its final output.

        if self.in_mem_batches.len() == 1 {
            let batch = self.in_mem_batches.swap_remove(0);
            let reservation = self.reservation.take();
            let sorted_stream = self.sort_batch_stream(batch, reservation, None)?;
            return Ok(self.observe_if_output(sorted_stream, is_output_stream));
        }

        // If less than sort_in_place_threshold_bytes, concatenate and sort in place
        let total_rows: usize = self.in_mem_batches.iter().map(RecordBatch::num_rows).sum();
        if self.reservation.size() < self.sort_in_place_threshold_bytes
            && can_concat_batches_safely(&self.schema, total_rows)
        {
            // Concatenation can grow the ordinary sort reservation, which cannot
            // borrow merge workspace. Return idle workspace to the execution pool
            // so that growth can use it.
            self.merge_pool.release_unused();
            // Concatenate memory batches together and sort
            let batch = concat_batches(&self.schema, &self.in_mem_batches)?;
            self.in_mem_batches.clear();
            self.reservation
                .try_resize(get_reserved_bytes_for_record_batch(&batch)?)
                .map_err(Self::err_with_oom_context)?;
            let reservation = self.reservation.take();
            let sorted_stream = self.sort_batch_stream(batch, reservation, None)?;
            return Ok(self.observe_if_output(sorted_stream, is_output_stream));
        }

        // For single-column sorts, coalesce the buffered batches into fewer,
        // larger runs to cut the merge fan-in (where the cheap per-key compare is
        // dominated by per-stream cursor/merge overhead). Multi-column sorts are
        // left as one run per batch: the row-format merge of many small runs
        // beats sorting a few large runs with the lexicographic comparator.
        let batches = std::mem::take(&mut self.in_mem_batches);
        let can_coalesce = coalesce_runs
            && self.expr.len() == 1
            && !self
                .schema
                .fields()
                .iter()
                .any(|f| has_narrow_dictionary(f.data_type()))
            && run_end_batch_size(&self.schema, usize::MAX).is_some_and(|limit| limit > 1);
        let runs = if can_coalesce {
            self.coalesce_in_mem_batches_into_runs(batches)?
        } else {
            batches
        };

        let concurrency = SortConcurrency::for_current_runtime(&self.sort_concurrency);
        let streams = if let Some(concurrency) = concurrency {
            // Time this task's setup and collection work, excluding waits for jobs.
            timer.stop();
            let streams = self
                .prepare_sort_runs(runs, &concurrency)
                .with_elapsed_compute(elapsed_compute.clone())
                .await?;
            timer.restart();
            streams
        } else {
            // Outside a multithreaded runtime, sort each run when the merge polls it.
            self.sort_run_streams(runs)?
        };

        StreamingMergeBuilder::new()
            .with_streams(streams)
            .with_schema(Arc::clone(&self.schema))
            .with_expressions(&self.expr.clone())
            .with_metrics(if is_output_stream {
                self.metrics.baseline.clone()
            } else {
                self.metrics.baseline.intermediate()
            })
            .with_batch_size(self.batch_size)
            .with_fetch(self.fetch)
            .with_reservation(self.merge_reservation.new_empty())
            .build()
    }

    /// Sort runs concurrently, returning their streams in input order.
    async fn prepare_sort_runs(
        &mut self,
        runs: Vec<RecordBatch>,
        concurrency: &SortConcurrency,
    ) -> Result<Vec<SendableRecordBatchStream>> {
        let run_count = runs.len();
        let (sizes, shared_input_size) = self.sort_run_sizes(&runs)?;
        let shared_input = shared_input_size.map(|size| Arc::new(self.reservation.split(size)));
        let jobs = runs
            .into_iter()
            .zip(sizes)
            .enumerate()
            .map(move |(index, (batch, size))| {
                let reservation = self.reservation.split(size);
                let sort = self.sort_run(batch, reservation, shared_input.clone())?;
                let permits = Arc::clone(&concurrency.permits);
                Ok::<_, DataFusionError>(async move {
                    let stream = Self::prepare_sort_run(sort, permits).await?;
                    Ok((index, stream))
                })
            });
        // Ordered buffering would keep completed runs behind a slow earlier run,
        // filling the window and preventing new jobs from starting.
        let jobs =
            futures::stream::iter(jobs).try_buffer_unordered(concurrency.per_partition_limit);
        Self::collect_prepared_runs(run_count, jobs).await
    }

    /// Restore input order so job completion order does not affect the merge's output.
    async fn collect_prepared_runs(
        run_count: usize,
        mut jobs: impl Stream<Item = Result<(usize, SendableRecordBatchStream)>> + Unpin,
    ) -> Result<Vec<SendableRecordBatchStream>> {
        let mut streams: Vec<_> = (0..run_count).map(|_| None).collect();
        while let Some((index, stream)) = jobs.try_next().await? {
            streams[index] = Some(stream);
        }
        streams
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| internal_datafusion_err!("Missing prepared sort run"))
    }

    /// Sort one run under a shared permit, retaining its output reservations.
    ///
    /// The sort must finish independently of other runs and partitions so its
    /// permit can be returned before the merge starts consuming output.
    async fn prepare_sort_run(
        sort: impl Future<Output = Result<SendableRecordBatchStream>> + Send + 'static,
        permits: Arc<Semaphore>,
    ) -> Result<SendableRecordBatchStream> {
        // Acquire before spawning so queued runs do not become Tokio tasks.
        let permit = permits
            .acquire_owned()
            .await
            .map_err(|e| internal_datafusion_err!("Sort concurrency closed: {e}"))?;
        let stream = SpawnedTask::spawn(async move {
            // Keep the permit until this job exits, even if its caller is cancelled.
            let _permit = permit;
            sort.await
        })
        .join_unwind()
        .await
        .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        Ok(Self::with_lookahead(stream))
    }

    /// [`Self::sort_run`] materializes all output and releases each batch's
    /// reservation when that batch is pulled. Reading one batch ahead returns
    /// extra spill workspace for the merge's current batch and cursor.
    /// Each run can hold one prefetched batch whose reservation is already released.
    fn with_lookahead(stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        let schema = stream.schema();
        // Buffer the current batch and one ahead to return borrowed spill workspace
        // before the merge processes the current batch.
        let batches = stream.map(std::future::ready).buffered(2);
        Box::pin(RecordBatchStreamAdapter::new(schema, batches))
    }

    /// Concatenates `batches` into fewer, larger runs, each bounded by
    /// `sort_in_place_threshold_bytes`, to reduce merge fan-in. `self.reservation`
    /// is resized to the coalesced footprint so the caller's per-run splits stay
    /// exact.
    fn coalesce_in_mem_batches_into_runs(
        &mut self,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>> {
        let target = self.sort_in_place_threshold_bytes.max(1);
        let row_limit = run_end_batch_size(&self.schema, usize::MAX).unwrap_or(1);
        let mut runs: Vec<RecordBatch> = Vec::new();
        let mut group: Vec<RecordBatch> = Vec::new();
        let mut group_bytes = 0usize;
        let mut group_rows = 0usize;
        // Count the buffers the batches share as when they were buffered
        let mut counter = self.new_buffered_batches_counter();

        // Flush a group into a run, skipping the copy for a single-batch group.
        let flush = |group: &mut Vec<RecordBatch>,
                     runs: &mut Vec<RecordBatch>,
                     schema: &SchemaRef|
         -> Result<()> {
            match group.len() {
                0 => {}
                1 => {
                    if let Some(single) = group.pop() {
                        runs.push(single);
                    }
                }
                _ => {
                    runs.push(concat_batches(schema, group.iter())?);
                    group.clear();
                }
            }
            Ok(())
        };

        for batch in batches {
            let bytes = get_reserved_bytes_for_next_record_batch(&batch, counter.as_mut())?;
            let rows = batch.num_rows();
            if !group.is_empty()
                && (group_bytes.saturating_add(bytes) > target
                    || group_rows.saturating_add(rows) > row_limit)
            {
                flush(&mut group, &mut runs, &self.schema)?;
                group_bytes = 0;
                group_rows = 0;
            }
            group_bytes += bytes;
            group_rows += rows;
            group.push(batch);
        }
        flush(&mut group, &mut runs, &self.schema)?;

        // Realign the reservation: concatenation may shift the footprint slightly.
        let mut counter = self.new_buffered_batches_counter();
        let total: usize = runs
            .iter()
            .map(|run| get_reserved_bytes_for_next_record_batch(run, counter.as_mut()))
            .sum::<Result<usize>>()?;
        self.reservation
            .try_resize(total)
            .map_err(Self::err_with_oom_context)?;

        Ok(runs)
    }

    /// Returns a counter for sizing batches that are buffered together, or
    /// `None` if each batch is sized on its own (see
    /// [`Self::in_mem_batches_counter`]).
    fn new_buffered_batches_counter(&self) -> Option<RecordBatchMemoryCounter> {
        self.in_mem_batches_counter
            .as_ref()
            .map(|_| RecordBatchMemoryCounter::new())
    }

    /// Calculates each run's reservation size and any shared input size.
    ///
    /// - With no shared input size (`None`), each run's size covers its input
    ///   buffers and an estimated sorted copy.
    /// - With a shared input size (`Some`), that size counts all input buffers
    ///   once, including buffers private to one run. Each run's size covers only
    ///   its estimated sorted copy.
    ///
    /// Deduplication is local to these runs. Other operators can retain and reserve
    /// the same buffers independently, so their reservations can overlap.
    ///
    /// Runs can share buffers, for example zero-copy slices of one larger batch.
    /// Callers hold the shared input reservation until all runs are sorted.
    /// Otherwise each run holds its input charge until its own sort finishes.
    fn sort_run_sizes(&self, runs: &[RecordBatch]) -> Result<(Vec<usize>, Option<usize>)> {
        let mut counter = self.new_buffered_batches_counter();
        let mut shares_buffers = false;
        let mut sizes = Vec::with_capacity(runs.len());
        for run in runs {
            let memory_size = get_record_batch_memory_size(run);
            let retained = counter
                .as_mut()
                .map_or(memory_size, |counter| counter.count_batch(run));
            shares_buffers |= retained < memory_size;
            sizes.push((retained, run.get_sliced_size()?));
        }

        let shared_input_size =
            shares_buffers.then(|| sizes.iter().map(|(retained, _)| retained).sum());

        let sizes = sizes
            .into_iter()
            .map(|(retained, sliced)| match shared_input_size {
                Some(_) => sliced,
                None => get_reserved_bytes_for_record_batch_size(retained, sliced),
            })
            .collect();
        Ok((sizes, shared_input_size))
    }

    /// Sorts each run into its own stream, splitting `self.reservation` between
    /// them.
    fn sort_run_streams(&self, runs: Vec<RecordBatch>) -> Result<Vec<SendableRecordBatchStream>> {
        let (sizes, shared_input_size) = self.sort_run_sizes(&runs)?;
        let shared_input = shared_input_size.map(|size| Arc::new(self.reservation.split(size)));
        runs.into_iter()
            .zip(sizes)
            .map(|(run, size)| {
                let reservation = self.reservation.split(size);
                self.sort_batch_stream(run, reservation, shared_input.clone())
            })
            .collect()
    }

    /// Sorts a single `RecordBatch` into a single stream.
    ///
    /// This may output multiple batches depending on the size of the
    /// sorted data and the target batch size.
    /// If given, `shared_input` covers the input buffers of every run, which can
    /// share buffers, and `reservation` only covers sorting `batch`. This stream
    /// drops its handle to `shared_input` once `batch` is sorted.
    /// For single-batch output cases, `reservation` is freed when the batch is output,
    /// and the consumer of the stream is expected to reserve the batch.
    /// For multi-batch output cases, `reservation` and any borrowed spill workspace
    /// cover the sorted output, releasing its memory as each batch is output.
    /// (This leads to the same behaviour, as futures are only evaluated when polled by the consumer.)
    /// The whole batch is sorted on the first poll.
    fn sort_batch_stream(
        &self,
        batch: RecordBatch,
        reservation: MemoryReservation,
        shared_input: Option<Arc<MemoryReservation>>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = batch.schema();
        let stream =
            futures::stream::once(self.sort_run(batch, reservation, shared_input)?).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    /// Sorts a batch and reserves its complete output before returning a stream.
    /// The stream releases reservations as its consumer takes each output batch.
    /// If present, `shared_input` covers the runs' shared buffers and is held
    /// until sorting finishes; `reservation` covers this run's sorting and output.
    fn sort_run(
        &self,
        batch: RecordBatch,
        reservation: MemoryReservation,
        shared_input: Option<Arc<MemoryReservation>>,
    ) -> Result<impl Future<Output = Result<SendableRecordBatchStream>> + Send + use<>> {
        let reserved_bytes = get_reserved_bytes_for_record_batch(&batch)?;
        match &shared_input {
            None => assert_eq_or_internal_err!(reserved_bytes, reservation.size()),
            // `shared_input` covers every buffer of every run's input
            Some(shared) => {
                assert_or_internal_err!(reservation.size() + shared.size() >= reserved_bytes)
            }
        }

        let expressions = self.expr.clone();
        let batch_size = self.batch_size;
        let fetch = self.fetch;
        let merge_pool = Arc::clone(&self.merge_pool);
        let elapsed_compute = self.metrics.baseline.elapsed_compute().clone();

        Ok(async move {
            // Held until `batch` is sorted, when this block ends. The last run to
            // drop it releases the reservation for the runs' input.
            let _shared_input = shared_input;
            // Measure sorting where it runs, including on spawned tasks.
            let _timer = elapsed_compute.timer();
            let schema = batch.schema();

            // Sort the batch immediately and get all output batches
            let sorted_batches =
                sort_batch_chunked_with_fetch(&batch, &expressions, batch_size, fetch)?;

            // Chunked output can retain shared buffers in every batch and
            // exceed the input estimate. Borrow only already-reserved spill
            // workspace; any remainder still uses the original sort consumer.
            let total_sorted_size: usize = sorted_batches
                .iter()
                .map(get_record_batch_memory_size)
                .sum();
            let mut workspace =
                merge_pool.borrow(total_sorted_size.saturating_sub(reservation.size()));
            reservation
                .try_resize(total_sorted_size - workspace.size())
                .map_err(Self::err_with_oom_context)?;

            if workspace.size() == 0 {
                return Ok(Box::pin(ReservationStream::new(
                    Arc::clone(&schema),
                    Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&schema),
                        futures::stream::iter(sorted_batches.into_iter().map(Ok)),
                    )),
                    reservation,
                )) as SendableRecordBatchStream);
            }

            // Return borrowed workspace first so the merge's cursors can reuse
            // it immediately. Both reservations also release on stream drop.
            let batches = sorted_batches.into_iter().map(move |batch| {
                let size = get_record_batch_memory_size(&batch);
                let borrowed = size.min(workspace.size());
                workspace.shrink(borrowed);
                reservation.shrink(size - borrowed);
                Ok(batch)
            });
            Result::<_, DataFusionError>::Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter(batches),
            )) as SendableRecordBatchStream)
        })
    }

    /// If this sort may spill, pre-allocates
    /// `sort_spill_reservation_bytes` of memory to guarantee memory
    /// left for the in memory sort/merge.
    fn reserve_memory_for_merge(&mut self) -> Result<()> {
        // Reserve headroom for next merge sort
        if self.runtime.disk_manager.tmp_files_enabled() {
            let size = self.sort_spill_reservation_bytes;
            if self.merge_reservation.size() != size {
                self.merge_reservation
                    .try_resize(size)
                    .map_err(Self::err_with_oom_context)?;
            }
            self.merge_pool.retain(size);
        }

        Ok(())
    }

    /// Reserves memory to be able to accommodate the given batch.
    /// If memory is scarce, tries to spill current in-memory batches to disk first.
    async fn reserve_memory_for_batch_and_maybe_spill(
        &mut self,
        input: &RecordBatch,
    ) -> Result<()> {
        let size =
            get_reserved_bytes_for_next_record_batch(input, self.in_mem_batches_counter.as_mut())?;

        match self.reservation.try_grow(size) {
            Ok(_) => Ok(()),
            Err(e) => {
                if self.in_mem_batches.is_empty() {
                    return Err(Self::err_with_oom_context(e));
                }

                // Spill and try again. Nothing is buffered after the spill, so
                // `input` shares no buffers with a buffered batch.
                self.sort_and_spill_in_mem_batches().await?;
                let size = get_reserved_bytes_for_next_record_batch(
                    input,
                    self.in_mem_batches_counter.as_mut(),
                )?;
                self.reservation
                    .try_grow(size)
                    .map_err(Self::err_with_oom_context)
            }
        }
    }

    /// Wraps the error with a context message suggesting settings to tweak.
    /// This is meant to be used with DataFusionError::ResourcesExhausted only.
    fn err_with_oom_context(e: DataFusionError) -> DataFusionError {
        match e {
            DataFusionError::ResourcesExhausted(_) => e.context(
                "Not enough memory to continue external sort. \
                    Consider increasing the memory limit config: 'datafusion.runtime.memory_limit', \
                    or decreasing the config: 'datafusion.execution.sort_spill_reservation_bytes'."
            ),
            // This is not an OOM error, so just return it as is.
            _ => e,
        }
    }

    fn observe_if_output(
        &self,
        mut stream: SendableRecordBatchStream,
        wrap: bool,
    ) -> SendableRecordBatchStream {
        if wrap {
            stream = Box::pin(ObservedStream::new(
                stream,
                self.metrics.baseline.clone(),
                None,
            ))
        }

        stream
    }
}

/// Estimate how much memory is needed to sort a `RecordBatch`.
///
/// This is used to pre-reserve memory for the sort/merge. The sort/merge process involves
/// creating sorted copies of sorted columns in record batches for speeding up comparison
/// in sorting and merging. The sorted copies are in either row format or array format.
/// Please refer to cursor.rs and stream.rs for more details. No matter what format the
/// sorted copies are, they will use more memory than the original record batch.
///
/// This can basically be calculated as the sum of the actual space it takes in
/// memory (which would be larger for a sliced batch), and the size of the actual data.
pub(crate) fn get_reserved_bytes_for_record_batch_size(
    record_batch_size: usize,
    sliced_size: usize,
) -> usize {
    // Even 2x may not be enough for some cases, but it's a good enough estimation as a baseline.
    // If 2x is not enough, user can set a larger value for `sort_spill_reservation_bytes`
    // to compensate for the extra memory needed.
    record_batch_size + sliced_size
}

/// Estimate how much memory is needed to sort a `RecordBatch`.
/// This will just call `get_reserved_bytes_for_record_batch_size` with the
/// memory size of the record batch and its sliced size.
pub(crate) fn get_reserved_bytes_for_record_batch(batch: &RecordBatch) -> Result<usize> {
    batch.get_sliced_size().map(|sliced_size| {
        get_reserved_bytes_for_record_batch_size(get_record_batch_memory_size(batch), sliced_size)
    })
}

/// Estimate how much memory is needed to sort `batch` when it is buffered with
/// the batches `counter` has already counted.
///
/// Like [`get_reserved_bytes_for_record_batch`], but only counts the buffers of
/// `batch` that `counter` has not seen. Buffered batches can share buffers, for
/// example zero-copy slices of one larger batch, and a shared buffer only needs
/// to be reserved once. Without a `counter`, every buffer of `batch` is counted.
fn get_reserved_bytes_for_next_record_batch(
    batch: &RecordBatch,
    counter: Option<&mut RecordBatchMemoryCounter>,
) -> Result<usize> {
    let Some(counter) = counter else {
        return get_reserved_bytes_for_record_batch(batch);
    };
    let sliced_size = batch.get_sliced_size()?;
    Ok(get_reserved_bytes_for_record_batch_size(
        counter.count_batch(batch),
        sliced_size,
    ))
}

/// Returns whether the sorted copy of an array of `data_type` keeps
/// referencing some of the array's buffers.
///
/// Sorting takes the selected rows into new buffers, except that `take` keeps
/// the data buffers of view arrays and the values of dictionaries and list
/// views. Every sorted run is charged for those buffers in full, so buffered
/// batches that share them must be charged for them each, too. Otherwise the
/// sorter buffers more batches than the merge of their sorted runs can hold.
fn sorted_copy_keeps_buffers(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::Dictionary(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => sorted_copy_keeps_buffers(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| sorted_copy_keeps_buffers(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| sorted_copy_keeps_buffers(field.data_type())),
        DataType::RunEndEncoded(_, values) => sorted_copy_keeps_buffers(values.data_type()),
        _ => false,
    }
}

impl Debug for ExternalSorter {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("ExternalSorter")
            .field("memory_used", &self.used())
            .field("spilled_bytes", &self.spilled_bytes())
            .field("spilled_rows", &self.spilled_rows())
            .field("spill_count", &self.spill_count())
            .finish()
    }
}

pub fn sort_batch(
    batch: &RecordBatch,
    expressions: &LexOrdering,
    fetch: Option<usize>,
) -> Result<RecordBatch> {
    let sort_columns = expressions
        .iter()
        .map(|expr| expr.evaluate_to_sort_column(batch))
        .collect::<Result<Vec<_>>>()?;

    let indices = lexsort_to_indices(&sort_columns, fetch)?;
    let columns = take_arrays(batch.columns(), &indices, None)?;

    let options = RecordBatchOptions::new().with_row_count(Some(indices.len()));
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &options,
    )?)
}

/// Sort a batch and return the result as multiple batches of size `batch_size`.
/// This is useful when you want to avoid creating one large sorted batch in memory,
/// and instead want to process the sorted data in smaller chunks.
pub fn sort_batch_chunked(
    batch: &RecordBatch,
    expressions: &LexOrdering,
    batch_size: usize,
) -> Result<Vec<RecordBatch>> {
    sort_batch_chunked_with_fetch(batch, expressions, batch_size, None)
}

fn sort_batch_chunked_with_fetch(
    batch: &RecordBatch,
    expressions: &LexOrdering,
    batch_size: usize,
    fetch: Option<usize>,
) -> Result<Vec<RecordBatch>> {
    IncrementalSortIterator::new(batch.clone(), expressions.clone(), batch_size)
        .with_fetch(fetch)
        .collect()
}

/// Sort execution plan.
///
/// Support sorting datasets that are larger than the memory allotted
/// by the memory manager, by spilling to disk.
///
/// On multithreaded Tokio runtimes, large inputs are sorted in batches on
/// separate tasks before merging. All partitions share a task limit capped by
/// both the worker count of the runtime that first performs this sorting and
/// the estimated available CPU parallelism. Clones and concurrent executions
/// of the same plan share this limit. The plan returned by
/// [`ExecutionPlan::reset_state`] starts with a fresh limit.
/// Inputs sorted in a single pass, current-thread runtimes, execution outside
/// Tokio, and TopK sorting continue sorting inline.
#[derive(Debug, Clone)]
pub struct SortExec {
    /// Input schema
    pub(crate) input: Arc<dyn ExecutionPlan>,
    /// Sort expressions
    expr: LexOrdering,
    /// Containing all metrics set created during sort
    metrics_set: ExecutionPlanMetricsSet,
    /// Preserve partitions of input plan. If false, the input partitions
    /// will be sorted and merged into a single output partition.
    preserve_partitioning: bool,
    /// Fetch highest/lowest n results
    fetch: Option<usize>,
    /// Normalized common sort prefix between the input and the sort expressions (only used with fetch)
    common_sort_prefix: Vec<PhysicalSortExpr>,
    /// Cache holding plan properties like equivalences, output partitioning etc.
    cache: Arc<PlanProperties>,
    /// Delegate DataFusion `SortExec` carrying shared `TopKDynamicFilters` when
    /// `fetch` is `Some`. Standard schemas delegate directly to `TopK`; narrow
    /// dictionary / run-end schemas mark dynamic filters complete and execute
    /// via `ExternalSorter` with `fetch`.
    topk_delegate: Option<Arc<DfSortExec>>,
    /// Batch-sort limit shared by partitions and clones.
    /// `reset_state` returns a new plan with a fresh limit.
    sort_concurrency: Arc<OnceLock<SortConcurrency>>,
}

impl SortExec {
    /// Create a new sort execution plan that produces a single,
    /// sorted output partition.
    pub fn new(expr: LexOrdering, input: Arc<dyn ExecutionPlan>) -> Self {
        let preserve_partitioning = false;
        let (cache, sort_prefix) =
            Self::compute_properties(&input, expr.clone(), preserve_partitioning).unwrap_or_else(
                |_| {
                    (
                        PlanProperties::new(
                            input.equivalence_properties().clone(),
                            Self::output_partitioning_helper(&input, preserve_partitioning),
                            EmissionType::Final,
                            input.boundedness(),
                        ),
                        vec![],
                    )
                },
            );
        Self {
            expr,
            input,
            metrics_set: ExecutionPlanMetricsSet::new(),
            preserve_partitioning,
            fetch: None,
            common_sort_prefix: sort_prefix,
            cache: Arc::new(cache),
            topk_delegate: None,
            sort_concurrency: Arc::new(OnceLock::new()),
        }
    }

    /// Wraps an existing DataFusion [`DfSortExec`], preserving its exact
    /// `TopKDynamicFilters` handle when `fetch` is `Some`.
    pub fn from_datafusion(df_sort: Arc<DfSortExec>) -> Self {
        let expr = df_sort.expr().clone();
        let input = Arc::clone(df_sort.input());
        let preserve_partitioning = df_sort.preserve_partitioning();
        let fetch = df_sort.fetch();
        let cache = Arc::clone(df_sort.properties());
        let common_sort_prefix = input
            .equivalence_properties()
            .extract_common_sort_prefix(expr.clone())
            .map(|(prefix, _)| prefix)
            .unwrap_or_default();
        let topk_delegate = fetch.map(|_| df_sort);
        Self {
            input,
            expr,
            metrics_set: ExecutionPlanMetricsSet::new(),
            preserve_partitioning,
            fetch,
            common_sort_prefix,
            cache,
            topk_delegate,
            sort_concurrency: Arc::new(OnceLock::new()),
        }
    }

    pub fn topk_delegate(&self) -> Option<&Arc<DfSortExec>> {
        self.topk_delegate.as_ref()
    }

    /// Whether this `SortExec` preserves partitioning of the children
    pub fn preserve_partitioning(&self) -> bool {
        self.preserve_partitioning
    }

    /// Specify the partitioning behavior of this sort exec
    ///
    /// If `preserve_partitioning` is true, sorts each partition
    /// individually, producing one sorted stream for each input partition.
    ///
    /// If `preserve_partitioning` is false, sorts and merges all
    /// input partitions producing a single, sorted partition.
    pub fn with_preserve_partitioning(mut self, preserve_partitioning: bool) -> Self {
        self.preserve_partitioning = preserve_partitioning;
        Arc::make_mut(&mut self.cache).partitioning =
            Self::output_partitioning_helper(&self.input, self.preserve_partitioning);
        if let Some(delegate) = self.topk_delegate.take() {
            self.topk_delegate = Some(Arc::new(
                DfSortExec::clone(&delegate).with_preserve_partitioning(preserve_partitioning),
            ));
        }
        self
    }

    fn cloned(&self) -> Self {
        SortExec {
            input: Arc::clone(&self.input),
            expr: self.expr.clone(),
            metrics_set: self.metrics_set.clone(),
            preserve_partitioning: self.preserve_partitioning,
            common_sort_prefix: self.common_sort_prefix.clone(),
            fetch: self.fetch,
            cache: Arc::clone(&self.cache),
            topk_delegate: self.topk_delegate.clone(),
            sort_concurrency: Arc::clone(&self.sort_concurrency),
        }
    }

    /// Modify how many rows to include in the result
    ///
    /// If None, then all rows will be returned, in sorted order.
    /// If Some, then only the top `fetch` rows will be returned.
    /// This can reduce the memory pressure required by the sort
    /// operation since rows that are not going to be included
    /// can be dropped.
    pub fn with_fetch(&self, fetch: Option<usize>) -> Self {
        let mut cache = PlanProperties::clone(&self.cache);
        // If the SortExec can emit incrementally (that means the sort requirements
        // and properties of the input match), the SortExec can generate its result
        // without scanning the entire input when a fetch value exists.
        let is_pipeline_friendly = matches!(
            cache.emission_type,
            EmissionType::Incremental | EmissionType::Both
        );
        if fetch.is_some() && is_pipeline_friendly {
            cache = cache.with_boundedness(Boundedness::Bounded);
        }
        let mut new_sort = self.cloned();
        new_sort.fetch = fetch;
        new_sort.cache = cache.into();
        if fetch.is_some() {
            let rebuilt = match &new_sort.topk_delegate {
                Some(delegate) => delegate.with_fetch(fetch),
                None => DfSortExec::new(new_sort.expr.clone(), Arc::clone(&new_sort.input))
                    .with_preserve_partitioning(new_sort.preserve_partitioning)
                    .with_fetch(fetch),
            };
            new_sort.topk_delegate = Some(Arc::new(rebuilt));
        } else {
            new_sort.topk_delegate = None;
        }
        new_sort
    }

    /// Input schema
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// Sort expressions
    pub fn expr(&self) -> &LexOrdering {
        &self.expr
    }

    /// If `Some(fetch)`, limits output to only the first "fetch" items
    pub fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn mark_dynamic_filters_complete(&self) {
        if let Some(delegate) = &self.topk_delegate {
            for expr in delegate.dynamic_expressions_produced() {
                if let Some(df) = expr.downcast_ref::<DynamicFilterPhysicalExpr>() {
                    df.mark_complete();
                }
            }
        }
    }

    fn output_partitioning_helper(
        input: &Arc<dyn ExecutionPlan>,
        preserve_partitioning: bool,
    ) -> Partitioning {
        // Get output partitioning:
        if preserve_partitioning {
            input.output_partitioning().clone()
        } else {
            Partitioning::UnknownPartitioning(1)
        }
    }

    /// This function creates the cache object that stores the plan properties such as schema, equivalence properties, ordering, partitioning, etc.
    /// It also returns the common sort prefix between the input and the sort expressions.
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        sort_exprs: LexOrdering,
        preserve_partitioning: bool,
    ) -> Result<(PlanProperties, Vec<PhysicalSortExpr>)> {
        let (sort_prefix, sort_satisfied) = input
            .equivalence_properties()
            .extract_common_sort_prefix(sort_exprs.clone())?;

        // The emission type depends on whether the input is already sorted:
        // - If already fully sorted, we can emit results in the same way as the input
        // - If not sorted, we must wait until all data is processed to emit results (Final)
        let emission_type = if sort_satisfied {
            input.pipeline_behavior()
        } else {
            EmissionType::Final
        };

        // The boundedness depends on whether the input is already sorted:
        // - If already sorted, we have the same property as the input
        // - If not sorted and input is unbounded, we require infinite memory and generates
        //   unbounded data (not practical).
        // - If not sorted and input is bounded, then the SortExec is bounded, too.
        let boundedness = if sort_satisfied {
            input.boundedness()
        } else {
            match input.boundedness() {
                Boundedness::Unbounded { .. } => Boundedness::Unbounded {
                    requires_infinite_memory: true,
                },
                bounded => bounded,
            }
        };

        // Calculate equivalence properties; i.e. reset the ordering equivalence
        // class with the new ordering:
        let mut eq_properties = input.equivalence_properties().clone();
        eq_properties.reorder(sort_exprs)?;

        // Get output partitioning:
        let output_partitioning = Self::output_partitioning_helper(input, preserve_partitioning);

        Ok((
            PlanProperties::new(
                eq_properties,
                output_partitioning,
                emission_type,
                boundedness,
            ),
            sort_prefix,
        ))
    }
}

impl DisplayAs for SortExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        if let Some(delegate) = &self.topk_delegate {
            return delegate.fmt_as(t, f);
        }
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                let preserve_partitioning = self.preserve_partitioning;
                match self.fetch {
                    Some(fetch) => {
                        write!(
                            f,
                            "SortExec: TopK(fetch={fetch}), expr=[{}], preserve_partitioning=[{preserve_partitioning}]",
                            self.expr
                        )?;
                        if !self.common_sort_prefix.is_empty() {
                            write!(f, ", sort_prefix=[")?;
                            let mut first = true;
                            for sort_expr in &self.common_sort_prefix {
                                if first {
                                    first = false;
                                } else {
                                    write!(f, ", ")?;
                                }
                                write!(f, "{sort_expr}")?;
                            }
                            write!(f, "]")
                        } else {
                            Ok(())
                        }
                    }
                    None => write!(
                        f,
                        "SortExec: expr=[{}], preserve_partitioning=[{preserve_partitioning}]",
                        self.expr
                    ),
                }
            }
            DisplayFormatType::TreeRender => match self.fetch {
                Some(fetch) => {
                    writeln!(f, "{}", self.expr)?;
                    writeln!(f, "limit={fetch}")
                }
                None => {
                    writeln!(f, "{}", self.expr)
                }
            },
        }
    }
}

impl ExecutionPlan for SortExec {
    fn name(&self) -> &'static str {
        match self.fetch {
            Some(_) => "SortExec(TopK)",
            None => "SortExec",
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        self.input_distribution_requirements().into_per_child()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(if self.preserve_partitioning {
            vec![Distribution::UnspecifiedDistribution]
        } else {
            // global sort
            // TODO support range partitioning and OrderedDistribution.
            // See https://github.com/apache/datafusion/issues/22395
            vec![Distribution::SinglePartition]
        })
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let dynamic_exprs = self.dynamic_expressions_produced();
        apply_expression_roots(
            self.expr
                .iter()
                .map(|sort_expr| &sort_expr.expr)
                .chain(dynamic_exprs.iter()),
            f,
        )
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.topk_delegate
            .as_ref()
            .map_or_else(Vec::new, |d| d.dynamic_expressions_produced())
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        assert_eq_or_internal_err!(children.len(), 1, "SortExec should have exactly one child");
        let mut new_sort = self.cloned();
        new_sort.input = Arc::clone(&children[0]);

        if options.children_properties == ChildrenPropertiesMode::Recompute {
            // Recompute the properties based on the new input since they may have changed.
            let (cache, sort_prefix) = Self::compute_properties(
                &new_sort.input,
                new_sort.expr.clone(),
                new_sort.preserve_partitioning,
            )?;
            new_sort.cache = Arc::new(cache);
            new_sort.common_sort_prefix = sort_prefix;
        }
        if let Some(delegate) = &new_sort.topk_delegate {
            let rebuilt = Arc::clone(delegate).replace_children(children, options)?;
            let df = rebuilt
                .downcast_ref::<DfSortExec>()
                .ok_or_else(|| internal_datafusion_err!("rebuilt DfSortExec downcast failed"))?;
            new_sort.topk_delegate = Some(Arc::new(df.clone()));
        }

        Ok(Arc::new(new_sort))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match has_same_children_properties(self.as_ref(), &children)? {
            true => self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
            ),
            false => self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            ),
        }
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let children = self.children().into_iter().cloned().collect();
        let new_sort = replace_children_if_necessary(self, children)?;
        let mut new_sort = new_sort
            .downcast_ref::<SortExec>()
            .ok_or_else(|| internal_datafusion_err!("rebuilt SortExec with new children"))?
            .clone();
        // Our dynamic filter, execution metrics and sort concurrency are the state
        // we need to reset.
        if let Some(delegate) = &new_sort.topk_delegate {
            let reset_df = Arc::clone(delegate).reset_state()?;
            let df = reset_df
                .downcast_ref::<DfSortExec>()
                .ok_or_else(|| internal_datafusion_err!("reset DfSortExec downcast failed"))?;
            new_sort.topk_delegate = Some(Arc::new(df.clone()));
        }
        new_sort.metrics_set = ExecutionPlanMetricsSet::new();
        new_sort.sort_concurrency = Arc::new(OnceLock::new());

        Ok(Arc::new(new_sort))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        trace!(
            "Start SortExec::execute for partition {} of context session_id {} and task_id {:?}",
            partition,
            context.session_id(),
            context.task_id()
        );

        if self.fetch == Some(0) {
            self.mark_dynamic_filters_complete();
            return Ok(Box::pin(EmptyRecordBatchStream::new(self.schema())));
        }

        let sort_satisfied = self
            .input
            .equivalence_properties()
            .ordering_satisfy(self.expr.clone())?;

        if !sort_satisfied
            && self.fetch.is_some()
            && !has_narrow_sort_type(&self.schema())
            && let Some(delegate) = &self.topk_delegate
        {
            return delegate.execute(partition, context);
        }

        if self.fetch.is_some() {
            self.mark_dynamic_filters_complete();
        }

        let mut input = self.input.execute(partition, Arc::clone(&context))?;

        let execution_options = &context.session_config().options().execution;

        trace!("End SortExec's input.execute for partition: {partition}");

        match (sort_satisfied, self.fetch) {
            (true, Some(fetch)) => Ok(Box::pin(LimitStream::new(
                input,
                0,
                Some(fetch),
                BaselineMetrics::new(&self.metrics_set, partition),
            ))),
            (true, None) => Ok(input),
            (false, fetch) => {
                let mut sorter = ExternalSorter::new(
                    partition,
                    input.schema(),
                    self.expr.clone(),
                    context.session_config().batch_size(),
                    execution_options.sort_spill_reservation_bytes,
                    execution_options.sort_in_place_threshold_bytes,
                    context.session_config().spill_compression(),
                    &self.metrics_set,
                    context.runtime_env(),
                )?;
                sorter.fetch = fetch;
                sorter.sort_concurrency = Arc::clone(&self.sort_concurrency);
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    futures::stream::once(async move {
                        while let Some(batch) = input.next().await {
                            let batch = batch?;
                            sorter.insert_batch(batch).await?;
                        }
                        drop(input);
                        sorter.sort().await
                    })
                    .try_flatten(),
                )))
            }
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        if self.fetch.is_some()
            && !has_narrow_sort_type(&self.schema())
            && let Some(delegate) = &self.topk_delegate
            && let Some(metrics) = delegate.metrics()
            && metrics.iter().next().is_some()
        {
            return Some(metrics);
        }
        Some(self.metrics_set.clone_inner())
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        let child_partition = if self.preserve_partitioning() {
            partition
        } else {
            None
        };
        vec![ChildStats::At(child_partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let stats = input_stats[0].as_ref().clone();
        // With `preserve_partitioning`, the fetch applies to each partition.
        Ok(Arc::new(with_per_partition_fetch(
            stats,
            self.fetch,
            self.properties().output_partitioning().partition_count(),
            args,
        )?))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(SortExec::with_fetch(self, limit)))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        if self.fetch.is_none() {
            CardinalityEffect::Equal
        } else {
            CardinalityEffect::LowerEqual
        }
    }

    /// Tries to swap the projection with its input [`SortExec`]. If it can be done,
    /// it returns the new swapped version having the [`SortExec`] as the top plan.
    /// Otherwise, it returns None.
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // If the projection does not narrow the schema, we should not try to push it down.
        if projection.expr().len() >= projection.input().schema().fields().len() {
            return Ok(None);
        }

        let Some(updated_exprs) = update_ordering(self.expr.clone(), projection.expr())? else {
            return Ok(None);
        };

        Ok(Some(Arc::new(
            SortExec::new(updated_exprs, make_with_child(projection, self.input())?)
                .with_fetch(self.fetch())
                .with_preserve_partitioning(self.preserve_partitioning()),
        )))
    }

    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &datafusion_common::config::ConfigOptions,
    ) -> Result<FilterDescription> {
        if phase != FilterPushdownPhase::Post {
            if self.fetch.is_some() {
                return Ok(FilterDescription::all_unsupported(
                    &parent_filters,
                    &self.children(),
                ));
            }
            return FilterDescription::from_children(parent_filters, &self.children());
        }

        // In Post phase: block parent filters when fetch is set,
        // but still push the TopK dynamic filter (self-filter).
        let mut child = if self.fetch.is_some() {
            ChildFilterDescription::all_unsupported(&parent_filters)
        } else {
            ChildFilterDescription::from_child(&parent_filters, self.input())?
        };

        if config.optimizer.enable_topk_dynamic_filter_pushdown
            && let Some(delegate) = &self.topk_delegate
        {
            for expr in delegate.dynamic_expressions_produced() {
                if let Ok(df) = (expr as Arc<dyn std::any::Any + Send + Sync>)
                    .downcast::<DynamicFilterPhysicalExpr>()
                {
                    child = child.with_self_filter(df);
                }
            }
        }

        Ok(FilterDescription::new().with_child(child))
    }

    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &datafusion_common::config::ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        // For a plain sort (no fetch) we intercept any unsupported filters
        // by inserting a FilterExec below this Sort. Moving the filter below
        // Sort is safe because Sort preserves all rows.
        //
        // Why not fetch (TopK)?
        // A sort with fetch limits the number of output rows.  Inserting a
        // FilterExec *below* the TopK would change semantics.  A filter *above*
        // the TopK is supposed to post-filter its output (e.g. "take the top 10
        // rows, then keep only those with a > 5").  Pushing the filter below
        // Sort changes the meaning to "filter first, then take top 10", which
        // produces a different result.
        if self.fetch.is_some() {
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        // Collect parent filters that were NOT successfully pushed to our child.
        let unsupported_filters: Vec<Arc<dyn PhysicalExpr>> = child_pushdown_result
            .parent_filters
            .iter()
            .filter(|&f| matches!(f.all(), PushedDown::No))
            .map(|f| Arc::clone(&f.filter))
            .collect();

        if unsupported_filters.is_empty() {
            // All filters were pushed — nothing extra to do.
            return Ok(FilterPushdownPropagation::if_all(child_pushdown_result));
        }

        // Build a single conjunctive predicate from the unsupported filters
        // and insert a FilterExec between this SortExec and its child.
        let predicate = datafusion_physical_expr::conjunction(unsupported_filters);
        let new_child = Arc::new(FilterExec::try_new(predicate, Arc::clone(self.input()))?)
            as Arc<dyn ExecutionPlan>;
        let new_sort = Arc::new(
            SortExec::new(self.expr.clone(), new_child)
                .with_fetch(self.fetch())
                .with_preserve_partitioning(self.preserve_partitioning()),
        ) as Arc<dyn ExecutionPlan>;

        Ok(FilterPushdownPropagation {
            filters: vec![PushedDown::Yes; child_pushdown_result.parent_filters.len()],
            updated_node: Some(new_sort),
        })
    }
}
// SPDX-SnippetEnd

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use arrow::array::{
        Array, ArrayRef, BooleanArray, DictionaryArray, Int8Array, Int16Array, Int64Array,
        RunArray, StringArray,
    };
    use arrow::compute::cast;
    use arrow::datatypes::{Field, Int8Type, Int16Type, Int64Type};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::common::collect;
    use datafusion::prelude::SessionConfig;

    use super::*;
    use crate::sorts::sort_preserving_merge::SortPreservingMergeExec;

    fn make_narrow_dict_batches(num_batches: usize, rows_per_batch: usize) -> Vec<RecordBatch> {
        let dict_str = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let dict_bool = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean));
        let stacked = DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Dictionary(
                Box::new(DataType::Int8),
                Box::new(DataType::Utf8),
            )),
        );
        let ree_i16 = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int64, true)),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ds", dict_str, true),
            Field::new("db", dict_bool, true),
            Field::new("sd", stacked, true),
            Field::new("ree", ree_i16, false),
        ]));

        (0..num_batches)
            .map(|b| {
                let ids: Vec<i64> = (0..rows_per_batch)
                    .map(|r| ((num_batches - b) * 1000 + (rows_per_batch - r)) as i64)
                    .collect();
                let strs: Vec<String> = (0..rows_per_batch)
                    .map(|r| format!("val_{b:02}_{r:03}"))
                    .collect();
                let keys = Int8Array::from_iter_values(0..rows_per_batch as i8);
                let ds = DictionaryArray::<Int8Type>::try_new(
                    keys.clone(),
                    Arc::new(StringArray::from(strs.clone())),
                )
                .unwrap();
                let bools = BooleanArray::from(
                    (0..rows_per_batch)
                        .map(|r| (b + r).is_multiple_of(2))
                        .collect::<Vec<_>>(),
                );
                let db =
                    DictionaryArray::<Int8Type>::try_new(keys.clone(), Arc::new(bools)).unwrap();
                let inner_sd = DictionaryArray::<Int8Type>::try_new(
                    keys.clone(),
                    Arc::new(StringArray::from(strs)),
                )
                .unwrap();
                let sd = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(inner_sd)).unwrap();
                let run_ends = Int16Array::from_iter_values(1..=rows_per_batch as i16);
                let ree = RunArray::<Int16Type>::try_new(&run_ends, &Int64Array::from(ids.clone()))
                    .unwrap();

                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(ids)) as ArrayRef,
                        Arc::new(ds),
                        Arc::new(db),
                        Arc::new(sd),
                        Arc::new(ree),
                    ],
                )
                .unwrap()
            })
            .collect()
    }

    #[tokio::test]
    async fn sort_and_topk_handle_narrow_and_stacked_dictionaries_without_overflow() -> Result<()> {
        // 5 batches * 100 distinct values = 500 distinct values (> 128 Int8 capacity!)
        let batches = make_narrow_dict_batches(5, 100);
        let schema = batches[0].schema();
        let mem_exec: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&schema), None)?;

        let order: LexOrdering = [PhysicalSortExpr::new_default(col("ds", &schema)?)].into();
        let sort = Arc::new(SortExec::new(order.clone(), Arc::clone(&mem_exec)));
        let ctx = Arc::new(TaskContext::default());
        let out = collect(sort.execute(0, Arc::clone(&ctx))?).await?;
        let total_rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 500);
        let mut prev = String::new();
        for batch in &out {
            let s = cast(batch.column(1), &DataType::Utf8)?;
            let s = s.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..s.len() {
                let cur = s.value(i);
                assert!(cur >= prev.as_str(), "{cur} < {prev}");
                prev = cur.to_string();
            }
        }

        // Now test TopK (`F-01`: fetch = Some(150), > 128 Int8 capacity!) + dynamic filter completion
        let id_order: LexOrdering = [PhysicalSortExpr::new_default(col("id", &schema)?)].into();
        let topk_sort = Arc::new(SortExec::new(id_order, mem_exec).with_fetch(Some(150)));
        let dyn_exprs = topk_sort.dynamic_expressions_produced();
        assert_eq!(dyn_exprs.len(), 1);
        let topk_out = collect(topk_sort.execute(0, ctx)?).await?;
        let topk_rows: usize = topk_out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(topk_rows, 150);
        let first_id = topk_out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(first_id, 1001);
        Ok(())
    }

    #[tokio::test]
    async fn external_sort_spills_stacked_and_narrow_dictionaries_to_disk() -> Result<()> {
        let batches = make_narrow_dict_batches(8, 100);
        let schema = batches[0].schema();
        let mem_exec: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&schema), None)?;

        let order: LexOrdering = [PhysicalSortExpr::new_default(col("id", &schema)?)].into();
        let sort = Arc::new(SortExec::new(order, mem_exec));

        // Tight 64 KiB FairSpillPool with 16 KiB spill reservation forces disk spilling
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(64 * 1024, 1.0)
            .build_arc()?;
        let mut cfg = SessionConfig::new().with_batch_size(64);
        cfg.options_mut().execution.sort_spill_reservation_bytes = 16 * 1024;
        cfg.options_mut().execution.sort_in_place_threshold_bytes = 0;
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(cfg)
                .with_runtime(runtime),
        );

        let out = collect(sort.execute(0, ctx)?).await?;
        let total_rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 800);
        assert!(
            sort.metrics().and_then(|m| m.spill_count()).unwrap_or(0) > 0,
            "expected external sort to spill to disk"
        );
        let mut last_id = i64::MIN;
        for batch in &out {
            assert_eq!(batch.schema(), schema);
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::PrimitiveArray<Int64Type>>()
                .unwrap();
            for &v in ids.values() {
                assert!(v >= last_id);
                last_id = v;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn sort_preserving_merge_handles_narrow_dictionaries_and_oversized_ree() -> Result<()> {
        let all_batches = make_narrow_dict_batches(4, 100);
        let schema = all_batches[0].schema();
        let partitions: Vec<Vec<RecordBatch>> = all_batches.into_iter().map(|b| vec![b]).collect();
        let mem_exec = MemorySourceConfig::try_new_exec(&partitions, Arc::clone(&schema), None)?;
        let order: LexOrdering = [PhysicalSortExpr::new_default(col("id", &schema)?)].into();
        let per_part_sort =
            Arc::new(SortExec::new(order.clone(), mem_exec).with_preserve_partitioning(true));
        let spm = Arc::new(SortPreservingMergeExec::new(order, per_part_sort));
        let cfg = SessionConfig::new().with_batch_size(65_536);
        let ctx = Arc::new(TaskContext::default().with_session_config(cfg));
        let out = collect(spm.execute(0, ctx)?).await?;
        let total_rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 400);
        Ok(())
    }
}
