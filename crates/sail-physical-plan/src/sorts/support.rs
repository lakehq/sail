// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/stream.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/statistics.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/spill/mod.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/spill/spill_manager.rs
// [CREDIT]: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/spill/spilled_row_sizes.rs

use std::borrow::Cow;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{
    AnyDictionaryArray, Array, ArrayDataBuilder, ArrayRef, AsArray, BinaryViewArray, ByteView,
    GenericByteViewArray, RecordBatch, StringViewArray, downcast_integer_array, make_array,
};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{ArrowNativeType, ByteViewType, DataType, SchemaRef};
use datafusion::physical_plan::EmptyRecordBatchStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, SpillMetrics};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::{arrow, execution as datafusion_execution};
use datafusion_common::config::SpillCompression;
use datafusion_common::stats::Precision;
use datafusion_common::utils::memory::get_record_batch_memory_size;
use datafusion_common::{Result, Statistics, internal_datafusion_err};
use datafusion_execution::memory_pool::MemoryReservation;
use datafusion_execution::runtime_env::RuntimeEnv;
use datafusion_execution::spill_file::SpillFile;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream};
use futures::{Stream, StreamExt};
use log::debug;
use sail_common_datafusion::array::compact::garbage_collect_any_dictionary;
use sail_common_datafusion::array::record_batch::{
    cast_record_batch_positionally, collapse_direct_nested_dictionaries,
    collapse_direct_nested_dictionary_schema, has_direct_nested_dictionary,
};

const MAX_INLINE_VIEW_LEN: u32 = 12;
const VIEW_SIZE_BYTES: usize = 16;

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/stream.rs
/// Stream wrapper that records `BaselineMetrics` for a particular
/// `[SendableRecordBatchStream]` (likely a partition)
pub(crate) struct ObservedStream {
    inner: SendableRecordBatchStream,
    baseline_metrics: BaselineMetrics,
    fetch: Option<usize>,
    produced: usize,
}

impl ObservedStream {
    pub(crate) fn new(
        inner: SendableRecordBatchStream,
        baseline_metrics: BaselineMetrics,
        fetch: Option<usize>,
    ) -> Self {
        Self {
            inner,
            baseline_metrics,
            fetch,
            produced: 0,
        }
    }

    fn limit_reached(
        &mut self,
        poll: Poll<Option<Result<RecordBatch>>>,
    ) -> Poll<Option<Result<RecordBatch>>> {
        let Some(fetch) = self.fetch else { return poll };

        if self.produced >= fetch {
            self.release_inner();
            return Poll::Ready(None);
        }

        if let Poll::Ready(Some(Ok(batch))) = &poll {
            if self.produced + batch.num_rows() > fetch {
                let batch = batch.slice(0, fetch.saturating_sub(self.produced));
                self.produced += batch.num_rows();
                if self.produced >= fetch {
                    self.release_inner();
                }
                return Poll::Ready(Some(Ok(batch)));
            }
            self.produced += batch.num_rows()
        }
        poll
    }

    fn release_inner(&mut self) {
        let schema = self.inner.schema();
        self.inner = Box::pin(EmptyRecordBatchStream::new(schema));
    }
}

impl RecordBatchStream for ObservedStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

impl Stream for ObservedStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut poll = self.inner.poll_next_unpin(cx);
        if self.fetch.is_some() {
            poll = self.limit_reached(poll);
        }
        self.baseline_metrics.record_poll(poll)
    }
}

/// A stream that holds a memory reservation for its lifetime,
/// shrinking the reservation as batches are consumed.
pub(crate) struct ReservationStream {
    schema: SchemaRef,
    inner: SendableRecordBatchStream,
    reservation: MemoryReservation,
}

impl ReservationStream {
    pub(crate) fn new(
        schema: SchemaRef,
        inner: SendableRecordBatchStream,
        reservation: MemoryReservation,
    ) -> Self {
        Self {
            schema,
            inner,
            reservation,
        }
    }
}

impl Stream for ReservationStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let res = self.inner.poll_next_unpin(cx);

        match res {
            Poll::Ready(res) => match res {
                Some(Ok(batch)) => {
                    self.reservation
                        .shrink(get_record_batch_memory_size(&batch));
                    Poll::Ready(Some(Ok(batch)))
                }
                Some(Err(err)) => Poll::Ready(Some(Err(err))),
                None => {
                    self.reservation.free();
                    let inner_schema = self.inner.schema();
                    self.inner = Box::pin(EmptyRecordBatchStream::new(inner_schema));
                    Poll::Ready(None)
                }
            },
            Poll::Pending => Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for ReservationStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/statistics.rs
/// Applies `fetch` to the `input` statistics of an operator that stops *each*
/// of its `n_partitions` output partitions after `fetch` rows.
pub(crate) fn with_per_partition_fetch(
    input: Statistics,
    fetch: Option<usize>,
    n_partitions: usize,
    args: &StatisticsArgs,
) -> Result<Statistics> {
    let Some(fetch) = fetch else {
        return Ok(input);
    };
    if args.partition().is_some() || n_partitions <= 1 {
        return input.with_fetch(Some(fetch), 0, 1);
    }
    if matches!(input.num_rows, Precision::Exact(num_rows) if num_rows <= fetch) {
        return Ok(input);
    }
    Ok(input
        .with_fetch(Some(fetch.saturating_mul(n_partitions)), 0, 1)?
        .to_inexact())
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/spill/spill_manager.rs
pub(crate) trait GetSlicedSize {
    fn get_sliced_size(&self) -> Result<usize>;
}

impl GetSlicedSize for RecordBatch {
    fn get_sliced_size(&self) -> Result<usize> {
        let mut total = 0;
        for array in self.columns() {
            let data = array.to_data();
            total += data.get_slice_memory_size()?;
        }
        Ok(total)
    }
}
// SPDX-SnippetEnd

/// Wrapper around [`datafusion::physical_plan::SpillManager`] that exposes `env()`
/// and `spill_record_batch_stream_and_return_max_batch_stats`, and transparently
/// collapses/restores direct stacked `Dictionary(K1, Dictionary(K2, V))` columns
/// across Arrow IPC spill files.
#[derive(Debug, Clone)]
pub struct SpillManager {
    env: Arc<RuntimeEnv>,
    orig_schema: SchemaRef,
    collapse_nested_dict: bool,
    inner: datafusion::physical_plan::SpillManager,
}

impl SpillManager {
    pub fn new(env: Arc<RuntimeEnv>, metrics: SpillMetrics, schema: SchemaRef) -> Self {
        let collapse_nested_dict = has_direct_nested_dictionary(&schema);
        let wire_schema = if collapse_nested_dict {
            collapse_direct_nested_dictionary_schema(&schema)
        } else {
            Arc::clone(&schema)
        };
        let inner =
            datafusion::physical_plan::SpillManager::new(Arc::clone(&env), metrics, wire_schema);
        Self {
            env,
            orig_schema: schema,
            collapse_nested_dict,
            inner,
        }
    }

    pub fn with_batch_read_buffer_capacity(mut self, batch_read_buffer_capacity: usize) -> Self {
        self.inner = self
            .inner
            .with_batch_read_buffer_capacity(batch_read_buffer_capacity);
        self
    }

    pub fn with_compression_type(mut self, spill_compression: SpillCompression) -> Self {
        self.inner = self.inner.with_compression_type(spill_compression);
        self
    }

    pub(crate) fn env(&self) -> &RuntimeEnv {
        &self.env
    }

    pub(crate) fn inner(&self) -> &datafusion::physical_plan::SpillManager {
        &self.inner
    }

    pub(crate) fn collapses_nested_dict(&self) -> bool {
        self.collapse_nested_dict
    }

    pub(crate) fn prepare_batch_for_spill<'a>(
        &self,
        batch: &'a RecordBatch,
    ) -> Result<Cow<'a, RecordBatch>> {
        if self.collapse_nested_dict {
            Ok(Cow::Owned(collapse_direct_nested_dictionaries(batch)?))
        } else {
            Ok(Cow::Borrowed(batch))
        }
    }

    pub(crate) async fn spill_record_batch_stream_and_return_max_batch_stats(
        &self,
        stream: &mut SendableRecordBatchStream,
        request_description: &str,
    ) -> Result<Option<(Arc<dyn SpillFile>, usize, usize)>> {
        let mut in_progress_file = self.inner.create_in_progress_file(request_description)?;

        let result = async {
            let mut max_record_batch_size = 0;
            let mut max_batch_rows = 0;

            while let Some(batch) = stream.next().await {
                let batch = batch?;
                let orig_mem = if self.collapse_nested_dict {
                    batch.get_sliced_size()?
                } else {
                    0
                };
                let prepared = self.prepare_batch_for_spill(&batch)?;
                let gc_sliced_size = in_progress_file.append_batch_async(&prepared).await?;

                max_record_batch_size = max_record_batch_size.max(gc_sliced_size).max(orig_mem);
                max_batch_rows = max_batch_rows.max(batch.num_rows());
            }

            let file = in_progress_file.finish_async().await?;

            Ok(file.map(|f| (f, max_record_batch_size, max_batch_rows)))
        }
        .await;

        if result.is_err()
            && let Err(error) = in_progress_file.abort_async().await
        {
            debug!("Failed to abort in-progress stream spill: {error}");
        }

        result
    }

    pub fn read_spill_as_stream(
        &self,
        spill_file_path: Arc<dyn SpillFile>,
        max_record_batch_memory: Option<usize>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self
            .inner
            .read_spill_as_stream(spill_file_path, max_record_batch_memory)?;
        Ok(self.restore_stream_if_needed(stream))
    }

    pub fn read_spill_as_stream_unbuffered(
        &self,
        spill_file_path: Arc<dyn SpillFile>,
        max_record_batch_memory: Option<usize>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self
            .inner
            .read_spill_as_stream_unbuffered(spill_file_path, max_record_batch_memory)?;
        Ok(self.restore_stream_if_needed(stream))
    }

    fn restore_stream_if_needed(
        &self,
        stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        if !self.collapse_nested_dict {
            return stream;
        }
        let orig_schema = Arc::clone(&self.orig_schema);
        let adapter_schema = Arc::clone(&orig_schema);
        let mapped = stream.map(move |item| {
            item.and_then(|batch| cast_record_batch_positionally(batch, Arc::clone(&orig_schema)))
        });
        Box::pin(RecordBatchStreamAdapter::new(adapter_schema, mapped))
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/spill/mod.rs
pub(crate) fn gc_view_arrays(batch: &RecordBatch) -> Result<RecordBatch> {
    gc_arrays_of_columns(batch, |_, _| true, false)
}

pub(crate) fn gc_columns(batch: &RecordBatch, columns: &[usize]) -> Result<RecordBatch> {
    gc_arrays_of_columns(batch, |index, _| columns.contains(&index), true)
}

fn gc_arrays_of_columns(
    batch: &RecordBatch,
    include: impl Fn(usize, &ArrayRef) -> bool,
    dictionaries: bool,
) -> Result<RecordBatch> {
    let mut mutated = false;
    let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(batch.num_columns());

    for (index, array) in batch.columns().iter().enumerate() {
        let (gc_array, array_mutated) = if include(index, array) {
            gc_array(array, dictionaries)?
        } else {
            (Arc::clone(array), false)
        };
        mutated |= array_mutated;
        new_columns.push(gc_array);
    }

    if mutated {
        Ok(RecordBatch::try_new(batch.schema(), new_columns)?)
    } else {
        Ok(batch.clone())
    }
}

fn gc_array(array: &ArrayRef, dictionaries: bool) -> Result<(ArrayRef, bool)> {
    match array.data_type() {
        DataType::Utf8View => {
            let string_view = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| {
                    internal_datafusion_err!("Utf8View array should downcast to StringViewArray")
                })?;
            Ok(match compact_view_array(string_view) {
                Some(compacted) => (Arc::new(compacted) as ArrayRef, true),
                None => (Arc::clone(array), false),
            })
        }
        DataType::BinaryView => {
            let binary_view = array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| {
                    internal_datafusion_err!("BinaryView array should downcast to BinaryViewArray")
                })?;
            Ok(match compact_view_array(binary_view) {
                Some(compacted) => (Arc::new(compacted) as ArrayRef, true),
                None => (Arc::clone(array), false),
            })
        }
        DataType::Dictionary(_, _) if dictionaries => {
            let dictionary = array.as_any_dictionary();
            let gc = garbage_collect_any_dictionary(dictionary)?;
            let gc = gc.as_any_dictionary();
            let shrunk = gc.values().len() < dictionary.values().len();
            let (values, values_mutated) = gc_array(gc.values(), dictionaries)?;
            if !shrunk && !values_mutated {
                return Ok((Arc::clone(array), false));
            }
            Ok((gc.with_values(values), true))
        }
        DataType::Dictionary(_, _) if array.as_any_dictionary().values().len() > array.len() => {
            let compacted = garbage_collect_any_dictionary(array.as_any_dictionary())?;
            let (compacted, _) = gc_array_children(&compacted, dictionaries)?;
            Ok((compacted, true))
        }
        _ => gc_array_children(array, dictionaries),
    }
}

fn compact_view_array<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
) -> Option<GenericByteViewArray<T>> {
    let buffers = array.data_buffers();
    if buffers.is_empty() {
        return None;
    }

    let (remap, unique) = dedup_buffer_entries(buffers);
    let unique_size: usize = unique.iter().map(|b| b.len()).sum();
    if should_gc_view_array(array, unique_size) {
        return Some(array.gc());
    }
    if unique.len() == buffers.len() {
        return None;
    }

    let views: Vec<u128> = array
        .views()
        .iter()
        .enumerate()
        .map(|(i, &raw)| {
            if array.is_null(i) {
                0
            } else if (raw as u32) <= MAX_INLINE_VIEW_LEN {
                raw
            } else {
                let view = ByteView::from(raw);
                ByteView {
                    buffer_index: remap[view.buffer_index as usize],
                    ..view
                }
                .as_u128()
            }
        })
        .collect();

    // SAFETY: every non-null, non-inline view points at the same bytes as
    // before, in an entry of `unique` that holds the same buffer, and inline
    // views are unchanged.
    Some(unsafe {
        GenericByteViewArray::new_unchecked(
            ScalarBuffer::from(views),
            unique.into(),
            array.nulls().cloned(),
        )
    })
}

fn dedup_buffer_entries(buffers: &[Buffer]) -> (Vec<u32>, Vec<Buffer>) {
    let mut first_index: HashMap<(*const u8, usize), u32> = HashMap::with_capacity(buffers.len());
    let mut unique: Vec<Buffer> = Vec::with_capacity(buffers.len());
    let remap = buffers
        .iter()
        .map(|buffer| {
            *first_index
                .entry((buffer.as_ptr(), buffer.len()))
                .or_insert_with(|| {
                    unique.push(buffer.clone());
                    (unique.len() - 1) as u32
                })
        })
        .collect();
    (remap, unique)
}

fn gc_array_children(array: &ArrayRef, dictionaries: bool) -> Result<(ArrayRef, bool)> {
    let data = array.to_data();
    if data.child_data().is_empty() {
        return Ok((Arc::clone(array), false));
    }

    let mut mutated = false;
    let mut child_data = Vec::with_capacity(data.child_data().len());
    for child in data.child_data() {
        let child_array = make_array(child.clone());
        let (gc_child, child_mutated) = gc_array(&child_array, dictionaries)?;
        mutated |= child_mutated;
        child_data.push(gc_child.to_data());
    }

    if !mutated {
        return Ok((Arc::clone(array), false));
    }

    let rebuilt = ArrayDataBuilder::new(data.data_type().clone())
        .len(data.len())
        .offset(data.offset())
        .nulls(data.nulls().cloned())
        .buffers(data.buffers().to_vec())
        .child_data(child_data)
        .build()?;

    Ok((make_array(rebuilt), true))
}

fn should_gc_view_array<T: ByteViewType>(
    array: &GenericByteViewArray<T>,
    data_size: usize,
) -> bool {
    const MIN_BUFFER_SIZE_FOR_GC: usize = 10 * 1024;
    data_size > MIN_BUFFER_SIZE_FOR_GC && array.total_buffer_bytes_used() < data_size
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/spill/spilled_row_sizes.rs
pub(crate) struct SpilledRowSizes {
    fixed: usize,
    variable: Vec<ColumnSize>,
    max_row: usize,
    compacted_columns: Vec<usize>,
}

impl SpilledRowSizes {
    pub(crate) fn new(batch: &RecordBatch) -> Self {
        let mut fixed = 0;
        let mut variable = vec![];
        let mut compacted_columns = vec![];
        for (index, column) in batch.columns().iter().enumerate() {
            let column = ColumnSize::new(column.as_ref());
            if column.compacted() {
                compacted_columns.push(index);
            }
            match column.fixed() {
                Some(width) => fixed += width,
                None => variable.push(column),
            }
        }
        let max_row = variable.iter().fold(fixed, |bytes, column| {
            bytes.saturating_add(column.max_row())
        });
        Self {
            fixed,
            variable,
            max_row,
            compacted_columns,
        }
    }

    pub(crate) fn row(&self, row: usize) -> usize {
        self.variable.iter().fold(self.fixed, |bytes, column| {
            bytes + column.rows(row, row + 1)
        })
    }

    pub(crate) fn fixed(&self) -> Option<usize> {
        self.variable.is_empty().then_some(self.fixed)
    }

    pub(crate) fn max_row(&self) -> usize {
        self.max_row
    }

    pub(crate) fn compacted_columns(&self) -> &[usize] {
        &self.compacted_columns
    }
}

enum ColumnSize {
    Fixed(usize),
    Bytes(Offsets),
    Views(ScalarBuffer<u128>),
    List(Offsets, Box<ColumnSize>),
    FixedSizeList(usize, Box<ColumnSize>),
    Struct(Vec<ColumnSize>),
    Dictionary(usize, ArrayRef, Box<ColumnSize>),
}

impl ColumnSize {
    fn new(array: &dyn Array) -> Self {
        match array.data_type() {
            DataType::Utf8 => Self::Bytes(array.as_string::<i32>().offsets().into()),
            DataType::LargeUtf8 => Self::Bytes(array.as_string::<i64>().offsets().into()),
            DataType::Binary => Self::Bytes(array.as_binary::<i32>().offsets().into()),
            DataType::LargeBinary => Self::Bytes(array.as_binary::<i64>().offsets().into()),
            DataType::Utf8View => Self::Views(array.as_string_view().views().clone()),
            DataType::BinaryView => Self::Views(array.as_binary_view().views().clone()),
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                Self::List(list.offsets().into(), Box::new(Self::new(list.values())))
            }
            DataType::LargeList(_) => {
                let list = array.as_list::<i64>();
                Self::List(list.offsets().into(), Box::new(Self::new(list.values())))
            }
            DataType::Map(_, _) => {
                let map = array.as_map();
                Self::List(map.offsets().into(), Box::new(Self::new(map.entries())))
            }
            DataType::FixedSizeList(_, size) => Self::FixedSizeList(
                *size as usize,
                Box::new(Self::new(array.as_fixed_size_list().values())),
            ),
            DataType::Struct(_) => Self::Struct(
                array
                    .as_struct()
                    .columns()
                    .iter()
                    .map(|field| Self::new(field.as_ref()))
                    .collect(),
            ),
            DataType::Dictionary(key, _) => {
                let width = key.primitive_width().unwrap_or_default();
                let dictionary = array.as_any_dictionary();
                if should_compact(dictionary) {
                    Self::Dictionary(
                        width,
                        make_array(dictionary.keys().to_data()),
                        Box::new(Self::new(dictionary.values().as_ref())),
                    )
                } else {
                    Self::Fixed(width)
                }
            }
            DataType::FixedSizeBinary(size) => Self::Fixed(*size as usize),
            DataType::Null | DataType::Boolean => Self::Fixed(0),
            data_type => Self::Fixed(data_type.primitive_width().unwrap_or_else(|| {
                let bytes = array.to_data().get_slice_memory_size().unwrap_or_default();
                bytes / array.len().max(1)
            })),
        }
    }

    fn compacted(&self) -> bool {
        match self {
            Self::Dictionary(_, _, _) => true,
            Self::List(_, values) | Self::FixedSizeList(_, values) => values.compacted(),
            Self::Struct(fields) => fields.iter().any(Self::compacted),
            Self::Fixed(_) | Self::Bytes(_) | Self::Views(_) => false,
        }
    }

    fn fixed(&self) -> Option<usize> {
        match self {
            Self::Fixed(width) => Some(*width),
            Self::FixedSizeList(size, values) => values.fixed().map(|width| size * width),
            Self::Struct(fields) => fields.iter().map(Self::fixed).sum(),
            Self::Bytes(_) | Self::Views(_) | Self::List(_, _) | Self::Dictionary(_, _, _) => None,
        }
    }

    fn max_row(&self) -> usize {
        match self {
            Self::Fixed(width) => *width,
            Self::Bytes(offsets) => offsets.width() + offsets.max_len(),
            Self::Views(views) => views
                .iter()
                .copied()
                .map(view_bytes)
                .max()
                .unwrap_or_default(),
            Self::List(offsets, values) => offsets
                .width()
                .saturating_add(offsets.max_len().saturating_mul(values.max_row())),
            Self::FixedSizeList(size, values) => size.saturating_mul(values.max_row()),
            Self::Struct(fields) => fields
                .iter()
                .fold(0, |bytes, field| bytes.saturating_add(field.max_row())),
            Self::Dictionary(width, _, values) => width.saturating_add(values.max_row()),
        }
    }

    fn rows(&self, start: usize, end: usize) -> usize {
        let num_rows = end - start;
        match self {
            Self::Fixed(width) => num_rows * width,
            Self::Bytes(offsets) => {
                num_rows * offsets.width() + offsets.get(end) - offsets.get(start)
            }
            Self::Views(views) => views[start..end].iter().copied().map(view_bytes).sum(),
            Self::List(offsets, values) => {
                num_rows * offsets.width() + values.rows(offsets.get(start), offsets.get(end))
            }
            Self::FixedSizeList(size, values) => values.rows(start * size, end * size),
            Self::Struct(fields) => fields.iter().map(|field| field.rows(start, end)).sum(),
            Self::Dictionary(width, keys, values) => {
                let value_bytes = downcast_integer_array!(
                    keys => (start..end)
                        .filter(|&row| keys.is_valid(row))
                        .map(|row| {
                            let key = keys.value(row).as_usize();
                            values.rows(key, key + 1)
                        })
                        .sum::<usize>(),
                    _ => 0
                );
                num_rows * width + value_bytes
            }
        }
    }
}

fn should_compact(dictionary: &dyn AnyDictionaryArray) -> bool {
    let keys = dictionary.keys();
    keys.len() - keys.null_count() < 2 * dictionary.values().len()
}

fn view_bytes(view: u128) -> usize {
    let len = view as u32;
    if len > MAX_INLINE_VIEW_LEN {
        VIEW_SIZE_BYTES + len as usize
    } else {
        VIEW_SIZE_BYTES
    }
}

enum Offsets {
    Small(ScalarBuffer<i32>),
    Large(ScalarBuffer<i64>),
}

impl Offsets {
    fn width(&self) -> usize {
        match self {
            Self::Small(_) => size_of::<i32>(),
            Self::Large(_) => size_of::<i64>(),
        }
    }

    fn get(&self, index: usize) -> usize {
        match self {
            Self::Small(offsets) => offsets[index] as usize,
            Self::Large(offsets) => offsets[index] as usize,
        }
    }

    fn max_len(&self) -> usize {
        match self {
            Self::Small(offsets) => offsets
                .windows(2)
                .map(|pair| (pair[1] - pair[0]) as usize)
                .max(),
            Self::Large(offsets) => offsets
                .windows(2)
                .map(|pair| (pair[1] - pair[0]) as usize)
                .max(),
        }
        .unwrap_or_default()
    }
}

impl From<&OffsetBuffer<i32>> for Offsets {
    fn from(offsets: &OffsetBuffer<i32>) -> Self {
        Self::Small(offsets.inner().clone())
    }
}

impl From<&OffsetBuffer<i64>> for Offsets {
    fn from(offsets: &OffsetBuffer<i64>) -> Self {
        Self::Large(offsets.inner().clone())
    }
}
// SPDX-SnippetEnd
