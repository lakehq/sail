// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/stream.rs
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/stream.rs

use std::iter::FusedIterator;
use std::marker::PhantomData;
use std::mem;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use arrow::array::{Array, UInt32Array};
use arrow::compute::{lexsort_to_indices, take_record_batch};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};
use datafusion::physical_plan::expressions::PhysicalSortExpr;
use datafusion::physical_plan::{EmptyRecordBatchStream, PhysicalExpr, SendableRecordBatchStream};
use datafusion::{
    arrow, execution as datafusion_execution,
    physical_expr_common as datafusion_physical_expr_common,
};
use datafusion_common::{Result, internal_datafusion_err};
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_physical_expr_common::sort_expr::LexOrdering;
use datafusion_physical_expr_common::utils::evaluate_expressions_to_arrays;
use futures::stream::{Fuse, StreamExt};

use crate::sorts::cursor::{ArrayValues, CursorArray, RowValues};
use crate::sorts::support::{SpilledRowSizes, gc_columns};

/// A [`Stream`](futures::Stream) that has multiple partitions that can
/// be polled separately but not concurrently
///
/// Used by sort preserving merge to decouple the cursor merging logic from
/// the source of the cursors, the intention being to allow preserving
/// any row encoding performed for intermediate sorts
pub trait PartitionedStream: std::fmt::Debug + Send {
    type Output;

    /// Returns the number of partitions
    fn partitions(&self) -> usize;

    fn poll_next(&mut self, cx: &mut Context<'_>, stream_idx: usize) -> Poll<Option<Self::Output>>;
}

/// A new type wrapper around a set of fused [`SendableRecordBatchStream`]
/// that implements debug, and skips over empty [`RecordBatch`]
struct FusedStreams(Vec<Fuse<SendableRecordBatchStream>>);

impl std::fmt::Debug for FusedStreams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FusedStreams")
            .field("num_streams", &self.0.len())
            .finish()
    }
}

impl FusedStreams {
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        stream_idx: usize,
    ) -> Poll<Option<Result<RecordBatch>>> {
        loop {
            let poll_result = self.0[stream_idx].poll_next_unpin(cx);
            match &poll_result {
                Poll::Pending => return Poll::Pending,
                // Skip empty batches
                Poll::Ready(Some(Ok(b))) if b.num_rows() == 0 => {}
                Poll::Ready(Some(Ok(_))) => return poll_result,
                Poll::Ready(None) | Poll::Ready(Some(Err(_))) => {
                    let stream_schema = self.0[stream_idx].get_ref().schema();

                    // Replace the stream with an empty stream, so we can drop memory usage
                    let empty_stream: SendableRecordBatchStream =
                        Box::pin(EmptyRecordBatchStream::new(stream_schema));
                    self.0[stream_idx] = empty_stream.fuse();

                    return poll_result;
                }
            }
        }
    }
}

/// An `Arc<Rows>` that can be reused.
///
/// Owns the reservation covering every retained buffer for as long as it is
/// retained, so the cache is visible to the pool rather than held off-book.
/// A retained buffer keeps its capacity, so the cost is the high-water mark of
/// each stream, not the size of the batch currently in flight.
#[derive(Debug)]
struct ReusableRows {
    inner: Vec<Option<Arc<Rows>>>,
    /// Each stream's charge stays reserved while its buffer is taken for reuse.
    /// The sum of these sizes equals `reservation.size()`.
    reserved_sizes: Vec<usize>,
    reservation: MemoryReservation,
}

impl ReusableRows {
    // return a Rows for writing,
    // does not clone if the existing rows can be reused
    fn take_next(&mut self, stream_idx: usize, converter: &RowConverter) -> Result<Rows> {
        match self.inner[stream_idx].take() {
            Some(rows) => Arc::try_unwrap(rows).map_err(|_| {
                internal_datafusion_err!("Rows from RowCursorStream is still in use by consumer")
            }),
            // Nothing retained yet, or already released, so start over.
            None => Ok(converter.empty_rows(0, 0)),
        }
    }

    /// Account for a freshly built buffer, and retain it for reuse.
    ///
    /// The reservation is mandatory rather than best-effort. The buffer is live in the
    /// cursor whether or not this slot keeps a handle to it, so declining to reserve
    /// would hide it from the pool instead of avoiding it, and it frees nothing at this
    /// point either, since the cursor holds the same `Arc`. Retention on top of the
    /// reservation is free for the same reason. A pool that cannot cover the buffer
    /// fails the query here, as it did before the buffer was cached at all.
    fn save(&mut self, stream_idx: usize, rows: &Arc<Rows>) -> Result<()> {
        let size = rows.size();
        let retained = self.reservation.size() - self.reserved_sizes[stream_idx] + size;
        debug_assert!(retained >= self.reservation.size());
        if let Err(e) = self.reservation.try_resize(retained) {
            self.release(stream_idx);
            return Err(e);
        }
        self.inner[stream_idx] = Some(Arc::clone(rows));
        self.reserved_sizes[stream_idx] = size;
        Ok(())
    }

    // drop whatever a finished stream was holding
    fn release(&mut self, stream_idx: usize) {
        debug_assert!(self.reservation.size() >= self.retained_size());
        self.inner[stream_idx] = None;
        let reserved = mem::take(&mut self.reserved_sizes[stream_idx]);
        self.reservation.resize(self.reservation.size() - reserved);
        // Verify the incremental accounting against a full recomputation, avoiding
        // the cost of scanning all buffers in release builds.
        debug_assert_eq!(self.reservation.size(), self.retained_size());
    }

    fn retained_size(&self) -> usize {
        self.inner.iter().flatten().map(|rows| rows.size()).sum()
    }
}

/// A [`PartitionedStream`] that wraps a set of [`SendableRecordBatchStream`]
/// and computes [`RowValues`] based on the provided [`PhysicalSortExpr`]
/// Note: the stream returns an error if the consumer buffers even one RowValues (i.e. holds on to one RowValues
/// from the same partition at the same time).
#[derive(Debug)]
pub struct RowCursorStream {
    /// Converter to convert output of physical expressions
    converter: RowConverter,
    /// The physical expressions to sort by
    column_expressions: Vec<Arc<dyn PhysicalExpr>>,
    /// Input streams
    streams: FusedStreams,
    /// Tracks the memory used by `converter`
    reservation: MemoryReservation,
    /// Reused `Rows` allocation for each partition. The consumer must not
    /// buffer the `RowValues` returned for a partition, since the old
    /// `Arc<Rows>` must be dropped before that partition can be polled again.
    rows: ReusableRows,
}

impl RowCursorStream {
    pub fn try_new(
        schema: &Schema,
        expressions: &LexOrdering,
        streams: Vec<SendableRecordBatchStream>,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let sort_fields = expressions
            .iter()
            .map(|expr| {
                let data_type = expr.expr.data_type(schema)?;
                Ok(SortField::new_with_options(data_type, expr.options))
            })
            .collect::<Result<Vec<_>>>()?;

        let streams: Vec<_> = streams.into_iter().map(|s| s.fuse()).collect();
        let stream_count = streams.len();
        let converter = RowConverter::new(sort_fields)?;
        let rows_reservation = reservation.new_empty();
        Ok(Self {
            converter,
            reservation,
            column_expressions: expressions.iter().map(|x| Arc::clone(&x.expr)).collect(),
            streams: FusedStreams(streams),
            rows: ReusableRows {
                inner: vec![None; stream_count],
                reserved_sizes: vec![0; stream_count],
                reservation: rows_reservation,
            },
        })
    }

    fn convert_batch(&mut self, batch: &RecordBatch, stream_idx: usize) -> Result<RowValues> {
        let cols = evaluate_expressions_to_arrays(&self.column_expressions, batch)?;

        // At this point, ownership should of this Rows should be unique
        let mut rows = self.rows.take_next(stream_idx, &self.converter)?;

        rows.clear();

        self.converter.append(&mut rows, &cols)?;
        self.reservation.try_resize(self.converter.size())?;

        let rows = Arc::new(rows);

        self.rows.save(stream_idx, &rows)?;

        // `self.rows` now holds the reservation for this buffer unconditionally, and
        // holds it for at least as long as the cursor does. `take_next` cannot reclaim
        // the slot while the consumer still owns the `Arc`, so the cursor is handed an
        // empty reservation rather than accounting for the same bytes a second time.
        Ok(RowValues::new(rows, self.reservation.new_empty()))
    }
}

impl PartitionedStream for RowCursorStream {
    type Output = Result<(RowValues, RecordBatch)>;

    fn partitions(&self) -> usize {
        self.streams.0.len()
    }

    fn poll_next(&mut self, cx: &mut Context<'_>, stream_idx: usize) -> Poll<Option<Self::Output>> {
        let polled = ready!(self.streams.poll_next(cx, stream_idx));
        if polled.is_none() {
            // The stream is finished, so its retained buffer will never be reused.
            self.rows.release(stream_idx);
        }
        Poll::Ready(polled.map(|r| {
            r.and_then(|batch| {
                let cursor = self.convert_batch(&batch, stream_idx)?;
                Ok((cursor, batch))
            })
        }))
    }
}

/// Specialized stream for sorts on single primitive columns
pub struct FieldCursorStream<T: CursorArray> {
    /// The physical expressions to sort by
    sort: PhysicalSortExpr,
    /// Input streams
    streams: FusedStreams,
    /// Create new reservations for each array
    reservation: MemoryReservation,
    phantom: PhantomData<fn(T) -> T>,
}

impl<T: CursorArray> std::fmt::Debug for FieldCursorStream<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrimitiveCursorStream")
            .field("num_streams", &self.streams)
            .finish()
    }
}

impl<T: CursorArray> FieldCursorStream<T> {
    pub fn new(
        sort: PhysicalSortExpr,
        streams: Vec<SendableRecordBatchStream>,
        reservation: MemoryReservation,
    ) -> Self {
        let streams = streams.into_iter().map(|s| s.fuse()).collect();
        Self {
            sort,
            streams: FusedStreams(streams),
            reservation,
            phantom: Default::default(),
        }
    }

    fn convert_batch(&mut self, batch: &RecordBatch) -> Result<ArrayValues<T::Values>> {
        let value = self.sort.expr.evaluate(batch)?;
        let array = value.into_array(batch.num_rows())?;
        let size_in_mem = array.get_buffer_memory_size();
        let array = array
            .as_any()
            .downcast_ref::<T>()
            .ok_or_else(|| internal_datafusion_err!("field values"))?;
        let array_reservation = self.reservation.new_empty();
        array_reservation.try_grow(size_in_mem)?;
        Ok(ArrayValues::new(
            self.sort.options,
            array,
            array_reservation,
        ))
    }
}

impl<T: CursorArray> PartitionedStream for FieldCursorStream<T> {
    type Output = Result<(ArrayValues<T::Values>, RecordBatch)>;

    fn partitions(&self) -> usize {
        self.streams.0.len()
    }

    fn poll_next(&mut self, cx: &mut Context<'_>, stream_idx: usize) -> Poll<Option<Self::Output>> {
        Poll::Ready(ready!(self.streams.poll_next(cx, stream_idx)).map(|r| {
            r.and_then(|batch| {
                let cursor = self.convert_batch(&batch)?;
                Ok((cursor, batch))
            })
        }))
    }
}

/// A lazy, memory-efficient sort iterator used as a fallback during aggregate
/// spill when there is not enough memory for an eager sort (which requires ~2x
/// peak memory to hold both the unsorted and sorted copies simultaneously).
///
/// On the first call to `next()`, a sorted index array (`UInt32Array`) is
/// computed via `lexsort_to_indices`. Subsequent calls yield chunks of up to
/// `batch_size` rows, fewer if `max_batch_bytes` is set, by
/// `take`-ing from the original batch using slices of this index array. Each
/// `take` copies data for the chunk (not zero-copy), but only one chunk is
/// live at a time since the caller consumes it before requesting the next.
/// Once all rows have been yielded, the original batch and index array are
/// dropped to free memory.
///
/// The caller must reserve `sizeof(batch) + sizeof(one chunk)` for this iterator,
/// and free the reservation once the iterator is depleted.
pub(crate) struct IncrementalSortIterator {
    batch: RecordBatch,
    expressions: LexOrdering,
    batch_size: usize,
    fetch: Option<usize>,
    /// Optional byte budget per emitted chunk.
    max_batch_bytes: Option<usize>,
    indices: Option<UInt32Array>,
    /// Row sizes of `batch`, measured with `indices` when `max_batch_bytes` is set
    row_sizes: Option<SpilledRowSizes>,
    cursor: usize,
}

impl IncrementalSortIterator {
    pub(crate) fn new(batch: RecordBatch, expressions: LexOrdering, batch_size: usize) -> Self {
        Self {
            batch,
            expressions,
            batch_size,
            fetch: None,
            max_batch_bytes: None,
            cursor: 0,
            indices: None,
            row_sizes: None,
        }
    }

    /// Limits output to at most `fetch` sorted rows when set.
    pub(crate) fn with_fetch(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    /// Returns how many of the rows at `indices` fit in `max_batch_bytes`.
    fn rows_within(&self, indices: &[u32]) -> usize {
        let (Some(max_batch_bytes), Some(row_sizes)) = (self.max_batch_bytes, &self.row_sizes)
        else {
            return indices.len();
        };
        if let Some(row_bytes) = row_sizes.fixed() {
            return (max_batch_bytes / row_bytes.max(1))
                .max(1)
                .min(indices.len());
        }
        if row_sizes.max_row().saturating_mul(indices.len()) <= max_batch_bytes {
            return indices.len();
        }
        let mut bytes = 0;
        for (rows, &row) in indices.iter().enumerate() {
            bytes += row_sizes.row(row as usize);
            if rows > 0 && bytes > max_batch_bytes {
                return rows;
            }
        }
        indices.len()
    }
}

impl Iterator for IncrementalSortIterator {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.cursor >= self.batch.num_rows() || self.fetch == Some(0) {
            return None;
        }

        match self.indices.as_ref() {
            None => {
                let sort_columns = match self
                    .expressions
                    .iter()
                    .map(|expr| expr.evaluate_to_sort_column(&self.batch))
                    .collect::<Result<Vec<_>>>()
                {
                    Ok(cols) => cols,
                    Err(e) => return Some(Err(e)),
                };

                let indices = match lexsort_to_indices(&sort_columns, self.fetch) {
                    Ok(indices) => indices,
                    Err(e) => return Some(Err(e.into())),
                };
                self.indices = Some(indices);
                if self.max_batch_bytes.is_some() {
                    self.row_sizes = Some(SpilledRowSizes::new(&self.batch));
                }

                // Call again, this time it will hit the Some(indices) branch and return the first batch
                self.next()
            }
            Some(indices) => {
                let total_to_emit = indices.len();
                if self.cursor >= total_to_emit {
                    let schema = self.batch.schema();
                    let _ = mem::replace(&mut self.batch, RecordBatch::new_empty(schema));
                    self.indices = None;
                    self.row_sizes = None;
                    return None;
                }
                let batch_size = self.batch_size.min(total_to_emit - self.cursor);
                let batch_size =
                    self.rows_within(&indices.values()[self.cursor..self.cursor + batch_size]);

                // Perform the take to produce the next batch
                let new_batch_indices = indices.slice(self.cursor, batch_size);
                let new_batch = match take_record_batch(&self.batch, &new_batch_indices) {
                    Ok(batch) => batch,
                    Err(e) => return Some(Err(e.into())),
                };
                // `take` keeps every dictionary value, while the row sizes
                // count only the values of the rows of `compacted_columns`
                let new_batch = match &self.row_sizes {
                    Some(row_sizes) if !row_sizes.compacted_columns().is_empty() => {
                        match gc_columns(&new_batch, row_sizes.compacted_columns()) {
                            Ok(batch) => batch,
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    _ => new_batch,
                };

                self.cursor += batch_size;

                // If this is the last batch, we can release the memory
                if self.cursor >= total_to_emit {
                    let schema = self.batch.schema();
                    let _ = mem::replace(&mut self.batch, RecordBatch::new_empty(schema));
                    self.indices = None;
                    self.row_sizes = None;
                }

                // Return the new batch
                Some(Ok(new_batch))
            }
        }
    }

    // Not implementing ExactSizeIterator since in case of an error we stop and don't emit any more
    // so the length would be wrong
    fn size_hint(&self) -> (usize, Option<usize>) {
        let target_rows = match (&self.indices, self.fetch) {
            (Some(indices), _) => indices.len(),
            (None, Some(fetch)) => self.batch.num_rows().min(fetch),
            (None, None) => self.batch.num_rows(),
        };
        let num_rows = target_rows.saturating_sub(self.cursor);
        let batch_size = self.batch_size.max(1);
        let num_batches = num_rows.div_ceil(batch_size);
        // Limiting bytes can leave as few as one row per batch
        let max_batches = if self.max_batch_bytes.is_some() {
            num_rows
        } else {
            num_batches
        };
        (num_batches, Some(max_batches))
    }
}

impl FusedIterator for IncrementalSortIterator {}

// SPDX-SnippetEnd
