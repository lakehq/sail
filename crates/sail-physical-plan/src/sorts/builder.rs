// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/builder.rs
// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/builder.rs

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, UInt32Array, UInt64Array};
use arrow::compute::{interleave, take_record_batch};
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::{arrow, execution as datafusion_execution};
use datafusion_common::utils::memory::get_record_batch_memory_size;
use datafusion_common::{DataFusionError, Result};
use datafusion_execution::memory_pool::MemoryReservation;
use log::warn;
use sail_common_datafusion::data_type::run_end_batch_size;

#[derive(Debug, Copy, Clone)]
struct BatchCursor {
    /// The index into BatchBuilder::batches
    batch_idx: usize,
    /// The row index within the given batch
    row_idx: usize,
}

impl BatchCursor {
    /// A cursor whose batch has been released. `push_row` must not be called
    /// for the stream until `push_batch` installs a new cursor.
    const RELEASED: Self = Self {
        batch_idx: usize::MAX,
        row_idx: 0,
    };
}

/// Provides an API to incrementally build a [`RecordBatch`] from partitioned [`RecordBatch`]
#[derive(Debug)]
pub struct BatchBuilder {
    /// The schema of the RecordBatches yielded by this stream
    schema: SchemaRef,

    /// Maintain a list of [`RecordBatch`] and their corresponding stream
    batches: Vec<(usize, RecordBatch)>,

    /// Accounts for memory used by buffered batches.
    ///
    /// May include pre-reserved bytes (from `sort_spill_reservation_bytes`)
    /// that were transferred via [`MemoryReservation::take()`] to prevent
    /// starvation when concurrent sort partitions compete for pool memory.
    reservation: MemoryReservation,

    /// Tracks the actual memory used by buffered batches (not including
    /// pre-reserved bytes). This allows [`Self::push_batch`] to skip pool
    /// allocation requests when the pre-reserved bytes cover the batch.
    batches_mem_used: usize,

    /// The initial reservation size at construction time. When the reservation
    /// is pre-loaded with `sort_spill_reservation_bytes` (via `take()`), this
    /// records that amount so we never shrink below it, maintaining the
    /// anti-starvation guarantee throughout the merge.
    initial_reservation: usize,

    /// The current [`BatchCursor`] for each stream
    cursors: Vec<BatchCursor>,

    /// The accumulated stream indexes from which to pull rows
    /// Consists of a tuple of `(batch_idx, row_idx)`
    indices: Vec<(usize, usize)>,
}

impl BatchBuilder {
    /// Create a new [`BatchBuilder`] with the provided `stream_count` and `batch_size`
    pub fn new(
        schema: SchemaRef,
        stream_count: usize,
        batch_size: usize,
        reservation: MemoryReservation,
    ) -> Self {
        let initial_reservation = reservation.size();
        Self {
            schema,
            batches: Vec::with_capacity(stream_count * 2),
            cursors: vec![BatchCursor::RELEASED; stream_count],
            indices: Vec::with_capacity(batch_size),
            reservation,
            batches_mem_used: 0,
            initial_reservation,
        }
    }

    /// Append a new batch in `stream_idx`, returning its memory size
    pub fn push_batch(&mut self, stream_idx: usize, batch: RecordBatch) -> Result<usize> {
        let size = get_record_batch_memory_size(&batch);
        self.batches_mem_used += size;
        // Only request additional memory from the pool when actual batch
        // usage exceeds the current reservation (which may include
        // pre-reserved bytes from sort_spill_reservation_bytes).
        try_grow_reservation_to_at_least(&mut self.reservation, self.batches_mem_used)?;
        let batch_idx = self.batches.len();
        self.batches.push((stream_idx, batch));
        self.cursors[stream_idx] = BatchCursor {
            batch_idx,
            row_idx: 0,
        };
        Ok(size)
    }

    /// Append the next row from `stream_idx`
    pub fn push_row(&mut self, stream_idx: usize) {
        debug_assert!(
            self.batches
                .get(self.cursors[stream_idx].batch_idx)
                .is_some_and(|(_, batch)| { self.cursors[stream_idx].row_idx < batch.num_rows() }),
            "push_row on stream {stream_idx} with no live batch"
        );
        let cursor = &mut self.cursors[stream_idx];
        let row_idx = cursor.row_idx;
        cursor.row_idx += 1;
        self.indices.push((cursor.batch_idx, row_idx));
    }

    /// Returns the number of in-progress rows in this [`BatchBuilder`]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    /// Returns `true` if this [`BatchBuilder`] contains no in-progress rows
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    /// Returns the schema of this [`BatchBuilder`]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Try to interleave all columns using only the batches referenced by `indices`.
    fn try_interleave_columns(&self, indices: &[(usize, usize)]) -> Result<Vec<ArrayRef>> {
        let mut remap = vec![usize::MAX; self.batches.len()];
        let mut ref_batches: Vec<&RecordBatch> = Vec::new();
        let mut compact_indices = Vec::with_capacity(indices.len());
        for &(batch_idx, row_idx) in indices {
            let mapped = if remap[batch_idx] == usize::MAX {
                let next = ref_batches.len();
                remap[batch_idx] = next;
                ref_batches.push(&self.batches[batch_idx].1);
                next
            } else {
                remap[batch_idx]
            };
            compact_indices.push((mapped, row_idx));
        }

        let mut arrays: Vec<&dyn Array> = Vec::with_capacity(ref_batches.len());
        (0..self.schema.fields.len())
            .map(|column_idx| {
                arrays.clear();
                arrays.extend(
                    ref_batches
                        .iter()
                        .map(|batch| batch.column(column_idx).as_ref()),
                );
                interleave(&arrays, &compact_indices).map_err(Into::into)
            })
            .collect::<Result<Vec<_>>>()
    }

    /// Builds columns for `indices`, avoiding multi-batch `interleave` whenever
    /// all rows come from a single source batch (guaranteed when `indices.len() == 1`).
    fn try_build_columns(&self, indices: &[(usize, usize)]) -> Result<Vec<ArrayRef>> {
        let (b0, r0) = indices[0];
        if indices.iter().all(|&(b, _)| b == b0) {
            let src = &self.batches[b0].1;
            let len = indices.len();
            let contiguous = indices
                .iter()
                .enumerate()
                .all(|(i, &(_, r))| r == r0.saturating_add(i));
            if contiguous
                && ((r0 == 0 && len == src.num_rows()) || len.saturating_mul(2) >= src.num_rows())
            {
                return Ok(src.slice(r0, len).columns().to_vec());
            }
            let taken = if src.num_rows() <= u32::MAX as usize {
                let row_indices =
                    UInt32Array::from_iter_values(indices.iter().map(|&(_, r)| r as u32));
                take_record_batch(src, &row_indices)
            } else {
                let row_indices =
                    UInt64Array::from_iter_values(indices.iter().map(|&(_, r)| r as u64));
                take_record_batch(src, &row_indices)
            };
            return match taken {
                Ok(batch) => Ok(batch.columns().to_vec()),
                Err(_) if len == 1 => Ok(src.slice(r0, 1).columns().to_vec()),
                Err(e) => Err(e.into()),
            };
        }
        self.try_interleave_columns(indices)
    }

    /// Builds a record batch from the first `rows_to_emit` buffered rows.
    fn finish_record_batch(
        &mut self,
        rows_to_emit: usize,
        columns: Vec<ArrayRef>,
    ) -> Result<RecordBatch> {
        self.indices.drain(..rows_to_emit);

        if self.indices.is_empty() {
            self.retain_cursor_batches();
        } else {
            self.retain_live_batches();
        }

        let target = self.batches_mem_used.max(self.initial_reservation);
        if self.reservation.size() > target {
            self.reservation.shrink(self.reservation.size() - target);
        }

        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows_to_emit)),
        )
        .map_err(Into::into)
    }

    fn retain_cursor_batches(&mut self) {
        let mut batch_idx = 0;
        let mut retained = 0;
        self.batches.retain(|(stream_idx, batch)| {
            let stream_cursor = &mut self.cursors[*stream_idx];
            let is_cursor_batch = stream_cursor.batch_idx == batch_idx;
            let retain = is_cursor_batch && stream_cursor.row_idx < batch.num_rows();
            batch_idx += 1;

            if retain {
                stream_cursor.batch_idx = retained;
                retained += 1;
            } else {
                if is_cursor_batch {
                    *stream_cursor = BatchCursor::RELEASED;
                }
                self.batches_mem_used -= get_record_batch_memory_size(batch);
            }
            retain
        });
    }

    fn retain_live_batches(&mut self) {
        let mut retain_batch = vec![false; self.batches.len()];
        for (batch_idx, _) in &self.indices {
            retain_batch[*batch_idx] = true;
        }

        for cursor in &self.cursors {
            if self
                .batches
                .get(cursor.batch_idx)
                .is_some_and(|(_, batch)| cursor.row_idx < batch.num_rows())
            {
                retain_batch[cursor.batch_idx] = true;
            }
        }

        let mut batch_idx = 0;
        let mut retained = 0;
        let mut remap = vec![usize::MAX; self.batches.len()];
        self.batches.retain(|(_, batch)| {
            let retain = retain_batch[batch_idx];
            if retain {
                remap[batch_idx] = retained;
                retained += 1;
            } else {
                self.batches_mem_used -= get_record_batch_memory_size(batch);
            }
            batch_idx += 1;
            retain
        });

        for (batch_idx, _) in &mut self.indices {
            *batch_idx = remap[*batch_idx];
        }
        for cursor in &mut self.cursors {
            if let Some(new_idx) = remap.get(cursor.batch_idx) {
                cursor.batch_idx = *new_idx;
            }
        }
    }

    /// Drains the in_progress row indexes, and builds a new RecordBatch from them.
    ///
    /// Retries with progressively fewer rows when an offset overflow, narrow
    /// dictionary key overflow, or narrow run-end overflow occurs, converging
    /// unconditionally at `rows_to_emit == 1` via single-batch extraction.
    pub fn build_record_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.is_empty() {
            return Ok(None);
        }

        let total_rows = self.indices.len();
        let initial_rows = run_end_batch_size(&self.schema, total_rows)
            .unwrap_or(1)
            .min(total_rows);

        let (rows_to_emit, columns) = retry_interleave(initial_rows, total_rows, |rows_to_emit| {
            self.try_build_columns(&self.indices[..rows_to_emit])
        })?;

        Ok(Some(self.finish_record_batch(rows_to_emit, columns)?))
    }
}

pub(crate) fn try_grow_reservation_to_at_least(
    reservation: &mut MemoryReservation,
    needed: usize,
) -> Result<()> {
    if needed > reservation.size() {
        reservation.try_grow(needed - reservation.size())?;
    }
    Ok(())
}

/// Returns true if the error is recoverable by emitting fewer rows.
fn is_recoverable_interleave_overflow(e: &DataFusionError) -> bool {
    match e {
        DataFusionError::ArrowError(boxed, _) => match boxed.as_ref() {
            ArrowError::OffsetOverflowError(_) | ArrowError::DictionaryKeyOverflowError => true,
            ArrowError::ComputeError(msg) => msg.contains("does not fit run-end type"),
            _ => false,
        },
        _ => false,
    }
}

fn retry_interleave<T, F>(
    mut rows_to_emit: usize,
    total_rows: usize,
    mut interleave: F,
) -> Result<(usize, T)>
where
    F: FnMut(usize) -> Result<T>,
{
    loop {
        match interleave(rows_to_emit) {
            Ok(value) => return Ok((rows_to_emit, value)),
            Err(e) if rows_to_emit > 1 && is_recoverable_interleave_overflow(&e) => {
                rows_to_emit /= 2;
                warn!("Interleave overflow with {total_rows} rows, retrying with {rows_to_emit}");
            }
            Err(e) => return Err(e),
        }
    }
}
// SPDX-SnippetEnd

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use arrow::array::{
        ArrayDataBuilder, BooleanArray, DictionaryArray, Int8Array, Int16Array, Int32Array,
        ListArray, RunArray, StringArray,
    };
    use arrow::buffer::Buffer;
    use arrow::compute::cast;
    use arrow::datatypes::{DataType, Field, Int8Type, Int16Type, Schema};
    use datafusion_execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

    use super::*;

    fn reservation() -> MemoryReservation {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        MemoryConsumer::new("test").register(&pool)
    }

    #[test]
    fn narrow_dictionary_and_boolean_dictionary_converge_without_overflow() {
        // Two streams each have 100 distinct values in Dictionary(Int8, Boolean) (MutableArrayData path!)
        // and Dictionary(Int8, Utf8): interleaving both streams overflows Int8 (200 > 128), so
        // BatchBuilder must halve and emit valid partial batches until all rows are drained!
        let dict_bool = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean));
        let dict_utf8 = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let schema = Arc::new(Schema::new(vec![
            Field::new("db", dict_bool, true),
            Field::new("ds", dict_utf8, true),
        ]));

        let mk_batch = |tag: usize| -> RecordBatch {
            let bools = BooleanArray::from(
                (0..100)
                    .map(|i| (i + tag).is_multiple_of(2))
                    .collect::<Vec<_>>(),
            );
            let db = DictionaryArray::<Int8Type>::try_new(
                Int8Array::from_iter_values(0..100i8),
                Arc::new(bools),
            )
            .unwrap();
            let strs =
                StringArray::from((0..100).map(|i| format!("s_{tag}_{i}")).collect::<Vec<_>>());
            let ds = DictionaryArray::<Int8Type>::try_new(
                Int8Array::from_iter_values(0..100i8),
                Arc::new(strs),
            )
            .unwrap();
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(db), Arc::new(ds)]).unwrap()
        };

        let mut builder = BatchBuilder::new(Arc::clone(&schema), 2, 200, reservation());
        builder.push_batch(0, mk_batch(0)).unwrap();
        builder.push_batch(1, mk_batch(1)).unwrap();
        for _ in 0..100 {
            builder.push_row(0);
            builder.push_row(1);
        }

        let mut emitted_rows = 0;
        let mut got_strings = Vec::new();
        while let Some(batch) = builder.build_record_batch().unwrap() {
            emitted_rows += batch.num_rows();
            let s_arr = cast(batch.column(1), &DataType::Utf8).unwrap();
            let s_arr = s_arr.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..s_arr.len() {
                got_strings.push(s_arr.value(i).to_string());
            }
        }
        assert_eq!(emitted_rows, 200);
        assert_eq!(got_strings[0], "s_0_0");
        assert_eq!(got_strings[1], "s_1_0");
        assert_eq!(got_strings[199], "s_1_99");
    }

    #[test]
    fn narrow_run_end_encoded_caps_initial_rows_without_panic() {
        let ree_ty = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        let schema = Arc::new(Schema::new(vec![Field::new("r", ree_ty, true)]));
        let mk_ree = |val: i32| -> RecordBatch {
            let r = RunArray::<Int16Type>::try_new(
                &Int16Array::from(vec![20_000i16]),
                &Int32Array::from(vec![val]),
            )
            .unwrap();
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(r)]).unwrap()
        };
        let mut builder = BatchBuilder::new(Arc::clone(&schema), 2, 40_000, reservation());
        builder.push_batch(0, mk_ree(1)).unwrap();
        builder.push_batch(1, mk_ree(2)).unwrap();
        for _ in 0..20_000 {
            builder.push_row(0);
            builder.push_row(1);
        }
        let mut total = 0;
        while let Some(batch) = builder.build_record_batch().unwrap() {
            assert!(batch.num_rows() <= i16::MAX as usize);
            total += batch.num_rows();
        }
        assert_eq!(total, 40_000);
    }

    #[test]
    fn try_interleave_columns_surfaces_arrow_offset_overflow() {
        let values_field = Arc::new(Field::new_list_field(DataType::Int32, true));
        let list = ListArray::from(unsafe {
            ArrayDataBuilder::new(DataType::List(Arc::clone(&values_field)))
                .len(1)
                .add_buffer(Buffer::from_slice_ref([0_i32, i32::MAX]))
                .add_child_data(Int32Array::from(Vec::<i32>::new()).to_data())
                .build_unchecked()
        });
        let schema = Arc::new(Schema::new(vec![Field::new(
            "list_col",
            DataType::List(values_field),
            true,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(list)]).unwrap();
        let mut builder = BatchBuilder::new(schema, 1, 2, reservation());
        builder.push_batch(0, batch).unwrap();
        let error = builder
            .try_interleave_columns(&[(0, 0), (0, 0)])
            .unwrap_err();
        assert!(is_recoverable_interleave_overflow(&error));
    }
}
